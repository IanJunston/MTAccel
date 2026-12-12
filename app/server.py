"""本地 Web 面板服务：aiohttp + SSE。

为什么用 SSE 而不是 WebSocket：
    进度是单向推送（服务端 → 浏览器）。SSE 协议简单、浏览器自带 EventSource、
    断线自动重连，不需要任何前端库或打包工具。WebSocket 的双向能力这里用不上。

单任务模型（v0.1）：
    同一时刻只跑一个下载。任务状态保存在 AppState，页面刷新后通过事件历史回放
    重建界面，不会丢进度。
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import os
import sys
import time
import webbrowser
from pathlib import Path
from urllib.parse import unquote, urlparse

from aiohttp import web

# 两种运行方式都要能找到资源：
#   1) `python app/server.py` —— sys.path[0] 是 app/，得把项目根塞进 sys.path
#   2) 打包成 exe —— core 已在包内，静态资源在 PyInstaller 的解压目录 _MEIPASS
_FROZEN = getattr(sys, "frozen", False)
_ROOT = (
    Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parent))
    if _FROZEN
    else Path(__file__).resolve().parent.parent
)
if not _FROZEN and str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from core import __version__ as APP_VERSION  # noqa: E402
from core.engine import Downloader, Options  # noqa: E402

WEB_DIR = _ROOT / "app" / "web"
# exe 的默认下载目录放在 exe 旁边，免得落到系统临时目录
_DEFAULT_DL = str(Path(sys.executable).parent / "downloads") if _FROZEN else "./downloads"
HISTORY_LIMIT = 30000


def guess_name(url: str) -> str:
    path = urlparse(url).path
    name = unquote(os.path.basename(path)) or "download.bin"
    # 去掉可能的查询串残留
    return name.split("?")[0] or "download.bin"


_HASH_PREFIXES = {"md5", "sha1", "sha256", "sha512", "blake2b", "blake2s"}


def parse_verify(raw, algo: str) -> tuple[str | None, str]:
    """解析面板/CLI 传入的校验值。

    支持三种写法：
        sha256:abc…      → algo=sha256, 校验值 abc…
        abc…（32/40/64/128 位）→ 按长度推断 md5/sha1/sha256/sha512
        abc…（其它长度）  → 沿用调用方给的 algo
    """
    raw = str(raw or "").strip()
    algo = str(algo or "sha256").strip().lower() or "sha256"
    if not raw:
        return None, algo
    if ":" in raw:
        prefix, _, rest = raw.partition(":")
        prefix = prefix.strip().lower()
        if prefix in _HASH_PREFIXES:
            algo, raw = prefix, rest.strip()
    else:
        inferred = _HEX_ALGO_BY_LEN.get(len(raw.replace(" ", "")))
        if inferred:
            algo = inferred
    raw = raw.replace(" ", "")
    try:
        hashlib.new(algo)
    except ValueError:
        algo = "sha256"
    return raw or None, algo


_HEX_ALGO_BY_LEN = {32: "md5", 40: "sha1", 64: "sha256", 128: "sha512"}


def _safe_output_path(download_dir: Path, out: str) -> str:
    """相对路径一律限制在下载目录内；绝对路径保持原样（用户显式指定）。"""
    if os.path.isabs(out):
        p = Path(out)
    else:
        p = (download_dir / out).resolve()
        try:
            p.relative_to(download_dir.resolve())
        except (ValueError, OSError):
            # 形如 ../../x 的相对路径：只保留最后一段，防止跳出下载目录
            p = download_dir / Path(out).name
    with contextlib.suppress(OSError):
        p.parent.mkdir(parents=True, exist_ok=True)
    return str(p)


class Broadcaster:
    """事件广播：多订阅者 + 历史回放。

    每个事件带一个全局递增的 id（SSE 的 ``id:``）。浏览器断线重连时会带上
    ``Last-Event-ID``，这里只回放比它新的事件，避免整段历史被重新消费
    （否则速度曲线会突然跳变、策略列表会重复出现旧行）。
    """

    def __init__(self):
        self._queues: set[asyncio.Queue] = set()
        # history 里存 (seq, event)，seq 跨任务单调递增
        self.history: list[tuple[int, dict]] = []
        self._seq = 0

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=4000)
        self._queues.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._queues.discard(q)

    def publish(self, ev: dict) -> None:
        self._seq += 1
        seq = self._seq
        self.history.append((seq, ev))
        if len(self.history) > HISTORY_LIMIT:
            del self.history[: len(self.history) - HISTORY_LIMIT]
        for q in list(self._queues):
            with contextlib.suppress(asyncio.QueueFull):
                q.put_nowait((seq, ev))

    def reset(self) -> None:
        self.history.clear()
        # seq 不归零：这样同一个页面跨任务重连时，Last-Event-ID 仍然有效


class AppState:
    def __init__(self, download_dir: Path):
        self.download_dir = download_dir
        self.downloader: Downloader | None = None
        self.task: asyncio.Task | None = None
        self.broadcaster = Broadcaster()
        self.status = "idle"
        self.last_progress: dict = {}
        self.last_done_path: str | None = None
        self.last_error: str = ""
        # 面板刷新后仍能显示任务信息（链接、保存位置、分块方案、探测结果）
        self.task_info: dict = {}
        self.probe: dict = {}

    @property
    def busy(self) -> bool:
        return self.task is not None and not self.task.done()


# ---------------- handlers ----------------


async def handle_index(request: web.Request) -> web.StreamResponse:
    p = WEB_DIR / "index.html"
    if not p.exists():
        return web.Response(text="index.html 缺失", status=500)
    return web.FileResponse(p, headers={"Cache-Control": "no-store"})


async def _sse(resp: web.StreamResponse, ev: dict, seq: int | None = None) -> None:
    payload = json.dumps(ev, ensure_ascii=False, separators=(",", ":"))
    prefix = f"id: {seq}\n" if seq is not None else ""
    await resp.write(f"{prefix}data: {payload}\n\n".encode("utf-8"))


async def handle_events(request: web.Request) -> web.StreamResponse:
    st: AppState = request.app["state"]
    resp = web.StreamResponse(
        status=200,
        headers={
            "Content-Type": "text/event-stream; charset=utf-8",
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
    await resp.prepare(request)
    q = st.broadcaster.subscribe()
    # 先订阅再读历史，避免这中间发布的事件丢失；
    # 回放时用 Last-Event-ID 去重，避免重复消费。
    try:
        last_id = 0
        with contextlib.suppress(TypeError, ValueError):
            last_id = int(request.headers.get("Last-Event-ID") or 0)
        for seq, ev in list(st.broadcaster.history):
            if seq > last_id:
                # 回放的事件带上 _replay，前端只重建界面，不再重复弹「下载完成」等提示
                await _sse(resp, {**ev, "_replay": True}, seq)
        await resp.write(b": connected\n\n")
        while True:
            try:
                seq, ev = await asyncio.wait_for(q.get(), timeout=15)
                await _sse(resp, ev, seq)
            except asyncio.TimeoutError:
                await resp.write(b": ping\n\n")
    except (asyncio.CancelledError, ConnectionResetError, RuntimeError):
        pass
    finally:
        st.broadcaster.unsubscribe(q)
    return resp


async def handle_start(request: web.Request) -> web.Response:
    st: AppState = request.app["state"]
    try:
        data = await request.json()
    except Exception:  # noqa: BLE001
        raise web.HTTPBadRequest(text="请求体必须是 JSON")
    if not isinstance(data, dict):
        raise web.HTTPBadRequest(text="请求体必须是 JSON 对象")

    url = str(data.get("url") or "").strip()
    if not url.startswith(("http://", "https://")):
        raise web.HTTPBadRequest(text="只支持 http/https 直链")
    if st.busy:
        raise web.HTTPConflict(text="已有下载任务在进行，请先停止")

    out_given = bool(str(data.get("output") or "").strip())
    out = str(data.get("output") or "").strip() or guess_name(url)
    st.download_dir.mkdir(parents=True, exist_ok=True)
    out = _safe_output_path(st.download_dir, out)

    headers = data.get("headers") or {}
    if isinstance(headers, list):
        headers = {str(k): str(v) for k, v in headers}
    if not isinstance(headers, dict):
        headers = {}

    try:
        max_c = int(data.get("max_concurrency") or 32)
    except (TypeError, ValueError):
        max_c = 32
    max_c = max(1, min(64, max_c))

    speed_limit = data.get("speed_limit")
    try:
        speed_limit = float(speed_limit) if speed_limit else None
    except (TypeError, ValueError):
        speed_limit = None

    verify_hash, algo = parse_verify(data.get("verify_hash"), data.get("verify_algo") or "sha256")

    # 跳过 HTTPS 证书校验：给被本地代理 / 杀软拦截的站点留条路，默认关
    insecure = bool(data.get("insecure"))

    opts = Options(
        max_concurrency=max_c,
        speed_limit=speed_limit,
        verify_hash=verify_hash,
        verify_algo=algo,
        insecure=insecure,
        auto_name=not out_given,
    )

    st.broadcaster.reset()
    st.status = "running"
    st.last_progress = {}
    st.last_done_path = None
    st.last_error = ""
    st.probe = {}
    st.task_info = {
        "url": url,
        "output": out,
        "max_concurrency": max_c,
        "speed_limit": speed_limit,
        "verify_algo": algo if verify_hash else None,
        "verify_hash": (verify_hash[:10] + "…") if verify_hash and len(verify_hash) > 10 else verify_hash,
        "started_at": time.time(),
        "mode": None,
        "chunk_size": None,
        "total_chunks": None,
        "resumed": False,
        "size": None,
        "elapsed": None,
        "avg_speed": None,
        "peak_speed": None,
        "error": None,
    }

    async def emit(ev: dict) -> None:
        if ev.get("type") == "progress":
            st.last_progress = ev
        if ev.get("type") == "state":
            st.status = str(ev.get("state") or st.status)
        if ev.get("type") == "probe":
            st.probe = ev
        if ev.get("type") == "plan":
            st.task_info.update({
                "mode": ev.get("mode"),
                "output": ev.get("path") or st.task_info.get("output"),
                "chunk_size": ev.get("chunk_size"),
                "total_chunks": ev.get("total_chunks"),
                "resumed": bool(ev.get("resumed")),
                "size": ev.get("size"),
            })
        if ev.get("type") == "error":
            st.status = "error"
            st.last_error = str(ev.get("message") or "")
            st.task_info["error"] = st.last_error
        if ev.get("type") == "done":
            st.last_done_path = str(ev.get("path") or "") or None
            st.task_info.update({
                "output": st.last_done_path or st.task_info.get("output"),
                "size": ev.get("size"),
                "elapsed": ev.get("elapsed"),
                "avg_speed": ev.get("avg_speed"),
                "peak_speed": ev.get("peak_speed"),
            })
        st.broadcaster.publish(ev)

    dl = Downloader(url, out, headers, opts, emit=emit)
    st.downloader = dl

    async def runner() -> None:
        try:
            await dl.run()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            st.status = "error"
            st.broadcaster.publish({"type": "error", "message": f"{type(e).__name__}: {e}"})
        finally:
            # probing / running 没有走到明确的终态（例如探测失败、校验失败）时
            # 回到 idle，避免 /api/state 永远停在「探测中」
            if st.status in ("probing", "running"):
                st.status = "idle"

    st.task = asyncio.create_task(runner())
    return web.json_response({"ok": True, "output": out, "max_concurrency": max_c})


async def handle_stop(request: web.Request) -> web.Response:
    st: AppState = request.app["state"]
    if not st.busy or st.downloader is None:
        return web.json_response({"ok": False, "message": "没有进行中的任务"})
    st.downloader.stop()
    # 预检阶段（DNS / 建连 / 读首字节）不会检查 _stop，可能还要等十几秒。
    # 此时直接取消任务，让界面立刻回到「已暂停」。
    if (
        st.task is not None
        and not st.task.done()
        and (st.status == "probing" or (st.status == "running" and not st.last_progress))
    ):
        st.task.cancel()
        return web.json_response({"ok": True, "message": "已取消探测"})
    return web.json_response({"ok": True, "message": "已请求停止"})


async def handle_config(request: web.Request) -> web.Response:
    """运行中动态调整并发上限 / 限速。"""
    st: AppState = request.app["state"]
    try:
        data = await request.json()
    except Exception:  # noqa: BLE001
        raise web.HTTPBadRequest(text="请求体必须是 JSON")
    if not isinstance(data, dict):
        raise web.HTTPBadRequest(text="请求体必须是 JSON 对象")

    dl = st.downloader
    applied: dict = {}
    if dl and st.busy:
        if "max_concurrency" in data:
            with contextlib.suppress(TypeError, ValueError):
                n = max(1, min(64, int(data["max_concurrency"])))
                dl.set_concurrency(n)
                applied["max_concurrency"] = n
        if "speed_limit" in data:
            v = data["speed_limit"]
            try:
                rate = float(v) if v else None
            except (TypeError, ValueError):
                rate = None
            dl.set_speed_limit(rate)
            applied["speed_limit"] = rate
    return web.json_response({"ok": True, "applied": applied, "running": bool(dl and st.busy)})


async def handle_state(request: web.Request) -> web.Response:
    st: AppState = request.app["state"]
    return web.json_response({
        "status": st.status,
        "busy": st.busy,
        "download_dir": str(st.download_dir),
        "last_done": st.last_done_path,
        "last_error": st.last_error,
        "task": st.task_info,
        "probe": st.probe,
        "version": APP_VERSION,
        "progress": st.last_progress,
    })


async def handle_reveal(request: web.Request) -> web.Response:
    """在资源管理器里打开下载目录（可选：定位到刚下载完的文件）。"""
    st: AppState = request.app["state"]
    data: dict = {}
    with contextlib.suppress(Exception):
        body = await request.json()
        if isinstance(body, dict):
            data = body

    target = st.last_done_path or str(st.download_dir)
    requested = str(data.get("path") or "").strip()
    if requested:
        rp = Path(requested).resolve()
        try:
            # 只允许打开下载目录内的路径，避免被页面当成任意文件浏览器
            rp.relative_to(st.download_dir.resolve())
            target = str(rp)
        except (ValueError, OSError):
            target = str(st.download_dir)

    p = Path(target)
    if not p.exists():
        p = st.download_dir
    # 打开文件所在目录更符合直觉；文件本身交给系统默认程序会误启动下载内容
    folder = p if p.is_dir() else p.parent

    try:
        if os.name == "nt":
            os.startfile(str(folder))  # type: ignore[attr-defined]
        else:
            import subprocess

            subprocess.Popen(["xdg-open", str(folder)])
    except Exception as e:  # noqa: BLE001
        return web.json_response({"ok": False, "message": f"无法打开目录: {e}"})
    return web.json_response({"ok": True, "path": str(folder)})


def create_app(download_dir: Path) -> web.Application:
    app = web.Application(client_max_size=1024**2)
    app["state"] = AppState(download_dir)
    app.router.add_get("/", handle_index)
    app.router.add_get("/api/events", handle_events)
    app.router.add_post("/api/start", handle_start)
    app.router.add_post("/api/stop", handle_stop)
    app.router.add_post("/api/config", handle_config)
    app.router.add_get("/api/state", handle_state)
    app.router.add_post("/api/reveal", handle_reveal)
    return app


async def serve(args) -> None:
    download_dir = Path(args.download_dir).resolve()
    download_dir.mkdir(parents=True, exist_ok=True)
    app = create_app(download_dir)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()

    port = args.port
    site = None
    for _ in range(30):
        try:
            site = web.TCPSite(runner, "127.0.0.1", port)
            await site.start()
            break
        except OSError:
            site = None
            port += 1
    if site is None:
        await runner.cleanup()
        raise SystemExit("找不到可用端口")

    # 打包成 exe 时，把黑窗口标题改得像个正经程序
    if _FROZEN:
        with contextlib.suppress(Exception):
            import ctypes

            ctypes.windll.kernel32.SetConsoleTitleW("多线程加速下载器")

    url = f"http://127.0.0.1:{port}/"
    print(f"面板已启动: {url}")
    print(f"下载目录: {download_dir}")
    print("按 Ctrl+C 退出")
    if not args.no_browser:
        with contextlib.suppress(Exception):
            webbrowser.open(url)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    # Unix 用 loop 的信号处理；Windows 不支持 add_signal_handler，
    # 退化为标准 signal 回调，避免 Ctrl+C 直接打断 finally 里的清理。
    hooked = False
    with contextlib.suppress(NotImplementedError):
        loop.add_signal_handler(2, stop.set)  # SIGINT
        hooked = True
    if not hooked:
        with contextlib.suppress(Exception):
            import signal

            signal.signal(signal.SIGINT, lambda *_: loop.call_soon_threadsafe(stop.set))

    try:
        await stop.wait()
    except (asyncio.CancelledError, KeyboardInterrupt):
        pass
    finally:
        st: AppState = app["state"]
        if st.busy and st.downloader:
            st.downloader.stop()
        await runner.cleanup()


def main() -> None:
    ap = argparse.ArgumentParser(description="多线程下载加速器 · 本地面板")
    ap.add_argument("--port", type=int, default=8765, help="起始端口（被占用自动 +1）")
    ap.add_argument("--download-dir", default=_DEFAULT_DL, help="默认下载目录")
    ap.add_argument("--no-browser", action="store_true", help="不自动打开浏览器")
    args = ap.parse_args()

    try:
        asyncio.run(serve(args))
    except KeyboardInterrupt:
        print("\n已退出")
        sys.exit(0)


if __name__ == "__main__":
    main()
