"""针对近期修复的回归测试（不依赖外网）。

覆盖：
    1. 限速低于单次读取块大小时，令牌桶不会卡死
    2. 校验值支持 "sha256:…" 前缀、按长度推断算法、摘要长度不匹配给明确提示
    3. 文件名清洗 / 输出路径不越界
    4. 单流模式下「停止」是暂停而不是报错
    5. 单流模式也受限速约束
    6. URL 里没有文件名时，使用 Content-Disposition 的真实文件名

运行：
    python tests/test_fixes.py
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import sys
import time

from aiohttp import web

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))

from app.server import parse_verify, _safe_output_path  # noqa: E402
from core.engine import Downloader, Options, TokenBucket, safe_filename  # noqa: E402
from core.verify import verify_hash  # noqa: E402
from mock_server import MockServer  # noqa: E402

PORT = 8896
BASE = f"http://127.0.0.1:{PORT}"
TMP = os.path.join(ROOT, "temp", "fixes")
ok = True


def check(cond: bool, msg: str) -> None:
    global ok
    print(("  [OK] " if cond else "  [FAIL] ") + msg)
    if not cond:
        ok = False


def cleanup(*paths: str) -> None:
    for p in paths:
        for suffix in ("", ".part", ".part.json", ".part.json.tmp"):
            fp = p + suffix
            if os.path.exists(fp):
                try:
                    os.remove(fp)
                except OSError:
                    pass


async def run_dl(url: str, out: str, opts: Options, stop_after: float | None = None):
    ev: dict = {"state": [], "error": None, "done": None}

    async def emit(e: dict) -> None:
        t = e.get("type")
        if t == "state":
            ev["state"].append(e.get("state"))
        elif t == "error":
            ev["error"] = e.get("message")
        elif t == "done":
            ev["done"] = e

    dl = Downloader(url, out, None, opts, emit=emit)
    if stop_after:
        async def stopper():
            await asyncio.sleep(stop_after)
            dl.stop()

        asyncio.create_task(stopper())
    ev["result"] = await dl.run()
    return ev


async def test_token_bucket() -> None:
    print("\n== 令牌桶：限速 100KB/s，一次消耗 300KB ==")
    b = TokenBucket(100 * 1024)
    t0 = time.perf_counter()
    await asyncio.wait_for(b.consume(300 * 1024), timeout=8)
    dt = time.perf_counter() - t0
    check(dt < 6, f"没有卡死（耗时 {dt:.2f}s）")
    check(dt >= 1.0, f"确实被限速（耗时 {dt:.2f}s）")


async def test_verify() -> None:
    print("\n== 校验：前缀 / 长度推断 / 错误提示 ==")
    p = os.path.join(TMP, "hello.bin")
    open(p, "wb").write(b"hello mtaccel")
    sha = hashlib.sha256(b"hello mtaccel").hexdigest()
    md5 = hashlib.md5(b"hello mtaccel").hexdigest()
    good, _ = verify_hash(p, "sha256:" + sha)
    check(good, "sha256: 前缀可识别")
    good, _ = verify_hash(p, sha)
    check(good, "裸 sha256 摘要可识别")
    good, _ = verify_hash(p, md5)
    check(good, "裸 md5 摘要按长度推断为 md5")
    bad, msg = verify_hash(p, "deadbeef")
    check(not bad and "长度" in msg, f"长度不符给明确提示：{msg}")


def test_names() -> None:
    print("\n== 文件名清洗 / 路径约束 ==")
    check(safe_filename(r"C:\evil\..\x.txt") == "x.txt", "去掉路径，只留文件名")
    check(safe_filename("../..") is None, "拒绝 ..")
    check(safe_filename("a<b>c.bin") == "a_b_c.bin", "替换 Windows 非法字符")
    dd = __import__("pathlib").Path(TMP) / "downloads"
    dd.mkdir(parents=True, exist_ok=True)
    p = _safe_output_path(dd, "../../escape.bin")
    check(os.path.basename(p) == "escape.bin", "相对路径不会跳出下载目录")
    check(os.path.dirname(os.path.abspath(p)) == os.path.abspath(str(dd)), "越界路径被收回到下载目录")


def test_parse_verify() -> None:
    print("\n== 服务端校验参数解析 ==")
    sha = "a" * 64
    val, algo = parse_verify("sha256:" + sha, "sha256")
    check(val == sha and algo == "sha256", "sha256: 前缀")
    val, algo = parse_verify("b" * 32, "sha256")
    check(val == "b" * 32 and algo == "md5", "32 位摘要推断为 md5")


async def test_reveal() -> None:
    print("\n== 打开目录：只允许下载目录内的路径 ==")
    import app.server as srv
    from pathlib import Path

    dd = (Path(TMP) / "downloads").resolve()
    dd.mkdir(parents=True, exist_ok=True)
    app = srv.create_app(dd)
    st = app["state"]
    st.last_done_path = str(dd / "done.bin")

    class Req:
        def __init__(self, payload):
            self.app = app
            self._payload = payload

        async def json(self):
            return self._payload

    opened = []
    original = getattr(os, "startfile", None)
    os.startfile = lambda p: opened.append(str(p))  # type: ignore[attr-defined]
    try:
        resp = await srv.handle_reveal(Req({"path": r"C:\Windows\notepad.exe"}))
        body = __import__("json").loads(resp.text)
        check(body.get("ok") is True, "请求成功")
        check(opened and os.path.abspath(opened[-1]) == str(dd), f"越界路径被收回到下载目录（{opened[-1]}）")
    finally:
        if original is not None:
            os.startfile = original  # type: ignore[attr-defined]
        else:
            del os.startfile  # type: ignore[attr-defined]


async def test_stop_probing() -> None:
    print("\n== 预检阶段点停止：立即取消 ==")
    import app.server as srv
    from pathlib import Path

    app = srv.create_app((Path(TMP) / "downloads").resolve())
    st = app["state"]

    class FakeTask:
        def __init__(self):
            self.cancelled = False

        def done(self):
            return False

        def cancel(self):
            self.cancelled = True

    class FakeDl:
        def __init__(self):
            self.stopped = False

        def stop(self):
            self.stopped = True

    fake_task, fake_dl = FakeTask(), FakeDl()
    st.task, st.downloader, st.status = fake_task, fake_dl, "probing"

    class Req:
        def __init__(self):
            self.app = app

    resp = await srv.handle_stop(Req())
    body = __import__("json").loads(resp.text)
    check(body.get("ok") is True and "取消" in body.get("message", ""), f"返回：{body}")
    check(fake_dl.stopped and fake_task.cancelled, "既设置 stop 也取消任务")


async def start_mock(size: int, **kw):
    srv = MockServer(
        size,
        kw.pop("per_conn", None),
        kw.pop("conn_limit", None),
        kw.pop("total", None),
        **kw,
    )
    app = web.Application()
    app.router.add_route("HEAD", "/file.bin", srv.handle_head)
    app.router.add_get("/file.bin", srv.handle_get, allow_head=False)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", PORT).start()
    return runner


async def test_single_stop() -> None:
    print("\n== 单流模式：下载中停止 ==")
    out = os.path.join(TMP, "single_stop.bin")
    cleanup(out)
    runner = await start_mock(50 * 1024 * 1024, no_range=True, per_conn=2 * 1024 * 1024)
    try:
        ev = await run_dl(BASE + "/file.bin", out, Options(max_concurrency=4, ramp_window=0.5), stop_after=0.8)
    finally:
        await runner.cleanup()
    check(ev["error"] is None, f"没有报错（error={ev['error']}）")
    check("paused" in ev["state"], f"状态为 paused（states={ev['state']}）")
    check(ev["result"] and ev["result"].get("stopped") is True, "run() 返回 stopped=True")
    check(os.path.exists(out + ".part"), ".part 保留以便下次重来")
    cleanup(out)


async def test_single_speed_limit() -> None:
    print("\n== 单流模式：限速 2MB/s ==")
    out = os.path.join(TMP, "single_limit.bin")
    cleanup(out)
    runner = await start_mock(6 * 1024 * 1024, no_range=True)
    try:
        ev = await run_dl(
            BASE + "/file.bin", out,
            Options(max_concurrency=4, ramp_window=0.5, speed_limit=2 * 1024 * 1024),
        )
    finally:
        await runner.cleanup()
    done = ev["done"]
    check(done is not None, f"下载完成（error={ev['error']}）")
    if done:
        avg = done["avg_speed"] / 1024 / 1024
        check(avg <= 4.0, f"平均速度 {avg:.2f}MB/s 未明显超过 2MB/s 上限")
    cleanup(out)


async def test_auto_name() -> None:
    print("\n== URL 无文件名：使用 Content-Disposition 文件名 ==")
    out = os.path.join(TMP, "download.bin")
    cleanup(out, os.path.join(TMP, "real name.bin"))
    runner = await start_mock(2 * 1024 * 1024, no_range=True, filename="real name.bin")
    try:
        ev = await run_dl(
            BASE + "/file.bin", out,
            Options(max_concurrency=4, ramp_window=0.5, auto_name=True),
        )
    finally:
        await runner.cleanup()
    done = ev["done"]
    check(done is not None, f"下载完成（error={ev['error']}）")
    if done:
        check(os.path.basename(done["path"]) == "real name.bin", f"实际保存为 {done['path']}")
        check(os.path.exists(done["path"]), "文件存在")
    cleanup(out, os.path.join(TMP, "real name.bin"))


async def main() -> int:
    os.makedirs(TMP, exist_ok=True)
    await test_token_bucket()
    await test_verify()
    test_names()
    test_parse_verify()
    await test_reveal()
    await test_stop_probing()
    await test_single_stop()
    await test_single_speed_limit()
    await test_auto_name()
    print("\n结果:", "全部通过" if ok else "存在失败项")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
