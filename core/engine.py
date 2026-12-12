"""下载引擎：worker 池 + 动态任务队列 + 断点续传 + 完整性校验。

对外只暴露两类东西：
    Downloader(...).run()      —— 跑完整个下载
    Downloader(...).stop()     —— 请求停止（保留 .part 与 sidecar，可续传）

事件协议（dict，通过 emit 回调异步推出）：
    {"type":"probe", ...}                    探测结果
    {"type":"plan", ...}                     分块方案 / 是否续传
    {"type":"chunk","i":n,"s":"active|done"} 单个分块状态变化
    {"type":"strategy", ...}                 爬坡与 AIMD 每一步
    {"type":"progress", ...}                 周期性进度
    {"type":"verify","stage":"..."}          校验阶段
    {"type":"state","state":"..."}           整体状态
    {"type":"error","message":"..."}         错误
    {"type":"done", ...}                     完成
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Awaitable, Callable

import aiohttp

from . import planner, probe as probe_mod, resume as resume_mod, verify as verify_mod
from . import writer as writer_mod
from .scheduler import AdaptiveGate, StrategyController


class StopRequested(Exception):
    """内部信号：收到停止请求，让 worker 干净退出。"""


class RateLimited(Exception):
    """服务器限流（429/503）：不算块失败，应立即降并发并退避重试。"""


_UNSAFE_NAME = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def safe_filename(name: str | None) -> str | None:
    """把服务器给的文件名清洗成单段、可落盘的名字。

    只取 basename，去掉 Windows 不允许的字符和控制符，拒绝 . / .. 与空名。
    这样即使 Content-Disposition 里带了路径分隔符，也不会跳出下载目录。
    """
    if not name:
        return None
    name = str(name).replace("\\", "/").split("/")[-1].strip()
    name = _UNSAFE_NAME.sub("_", name).strip(" .")
    if not name or name in (".", ".."):
        return None
    # 给极端长文件名留出 .part / .part.json 后缀空间
    if len(name) > 180:
        root, ext = os.path.splitext(name)
        name = root[: 180 - len(ext)] + ext
    return name


@dataclass
class Options:
    chunk_size: int | None = None        # None = 自动
    max_concurrency: int = 32
    speed_limit: float | None = None     # bytes/s，None = 不限
    retries: int = 4
    verify_hash: str | None = None
    verify_algo: str = "sha256"
    ramp_window: float = 2.0
    min_gain: float = 0.15
    progress_interval: float = 0.2
    insecure: bool = False               # 跳过 HTTPS 证书校验（仅对信任的站点）
    auto_name: bool = False              # 用户没指定文件名时，用响应头里的真实文件名


class TokenBucket:
    """令牌桶限速。"""

    def __init__(self, rate: float):
        self.rate = max(1.0, float(rate))
        # 初始只给一小口（最多 256KB），避免刚启动时一次性冲出一整秒的额度
        self.tokens = min(self.rate, 256 * 1024.0)
        self.last = time.monotonic()

    def set_rate(self, rate: float) -> None:
        self.rate = float(max(1.0, rate))
        self.tokens = min(self.tokens, self.rate)

    async def consume(self, n: int) -> None:
        """消耗 n 个字节的额度。

        注意：n 可能大于桶容量（例如限速 100KB/s，但一次读回 256KB）。
        旧实现用 ``tokens >= n`` 做循环条件，桶上限又小于 n，会永远等不到，
        表现为「限速设得比块大小还低时下载卡死」。这里改成按缺口睡眠、
        允许先欠账再慢慢还，任何 n 与 rate 的组合都能收敛。
        """
        n = max(0, int(n))
        while n > 0:
            now = time.monotonic()
            self.tokens = min(self.rate, self.tokens + (now - self.last) * self.rate)
            self.last = now
            if self.tokens > 0:
                take = min(self.tokens, n)
                self.tokens -= take
                n -= take
            if n > 0:
                await asyncio.sleep(min(n / self.rate, 0.2))


class Downloader:
    def __init__(
        self,
        url: str,
        out_path: str,
        headers: dict | None = None,
        options: Options | None = None,
        emit: Callable[[dict], Awaitable[None]] | None = None,
    ):
        self.url = url
        self.out_path = out_path
        self.headers = headers or {}
        self.opt = options or Options()
        self._emit_cb = emit

        self._stop = False
        self._t_start = 0.0

        # 运行时状态
        self.probe: probe_mod.ProbeResult | None = None
        self.total: int = 0
        self.chunk_size: int = 0
        self.chunks: list[tuple[int, int, int]] = []
        self.done: list[bool] = []
        self.done_bytes: int = 0
        self.bytes_now: int = 0
        self._base_bytes: int = 0          # 本次会话开始时已完成的字节（续传用）
        self.errors: int = 0
        self.rate_limited: int = 0
        self.failed: list[int] = []
        self.peak_speed: float = 0.0

        self.queue: asyncio.Queue | None = None
        self.gate: AdaptiveGate | None = None
        self.bucket: TokenBucket | None = None
        self.controller: StrategyController | None = None

        self._samples: deque[tuple[float, int]] = deque()
        self._speed = 0.0
        self._last_sample_t = 0.0
        self._active: set[int] = set()
        self._writer: writer_mod.PreallocatedFile | None = None
        self._resume: resume_mod.ResumeState | None = None
        self._last_save = 0.0
        self._workers_n = 0

    # ---------- 事件与度量 ----------

    async def emit(self, ev: dict) -> None:
        if self._emit_cb:
            with contextlib.suppress(Exception):
                await self._emit_cb(ev)

    def speed_now(self) -> float:
        """滑动窗口瞬时速度（bytes/s），窗口 3 秒。"""
        now = time.monotonic()
        if now - self._last_sample_t < 0.05:
            return self._speed
        self._last_sample_t = now
        self._samples.append((now, self.bytes_now))
        while len(self._samples) > 2 and now - self._samples[0][0] > 3.0:
            self._samples.popleft()
        if len(self._samples) < 2:
            return self._speed
        t0, b0 = self._samples[0]
        t1, b1 = self._samples[-1]
        dt = t1 - t0
        if dt <= 0:
            return self._speed
        self._speed = max(0.0, (b1 - b0) / dt)
        self.peak_speed = max(self.peak_speed, self._speed)
        return self._speed

    def _all_done(self) -> bool:
        if self.queue is None:
            return True
        return self.queue.empty() and not self._active

    def stop(self) -> None:
        self._stop = True

    def set_concurrency(self, n: int) -> None:
        n = max(1, min(64, int(n)))
        if self.controller:
            self.controller.max_concurrency = n
            # 爬坡阶段只更新上限，不打断正在进行的探测；稳态下立即生效
            if self.controller.phase != "ramp" and self.gate:
                asyncio.create_task(self.gate.set_limit(n))
        elif self.gate:
            asyncio.create_task(self.gate.set_limit(n))

    def set_speed_limit(self, rate: float | None) -> None:
        if rate and rate > 0:
            if self.bucket is None:
                self.bucket = TokenBucket(rate)
            else:
                self.bucket.set_rate(rate)
        else:
            self.bucket = None

    # ---------- 主流程 ----------

    async def run(self) -> dict | None:
        self._t_start = time.perf_counter()
        # 限速桶必须在选择单流 / 分块之前就建好，否则单流模式会完全绕过限速
        if self.opt.speed_limit:
            self.bucket = TokenBucket(self.opt.speed_limit)
        connector = aiohttp.TCPConnector(
            limit=0,
            force_close=False,
            # ssl=False 关掉证书校验，给被本地代理拦截的站点留条路
            ssl=(False if self.opt.insecure else None),
        )
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=60)
        try:
            async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
                await self.emit({"type": "state", "state": "probing"})
                pr = await probe_mod.probe(session, self.url, self.headers)
                self.probe = pr
                await self.emit({"type": "probe", **pr.to_dict()})

                # 证书校验失败：给的是「怎么处理」而不是一串 SSL 异常名
                if pr.ssl_error:
                    await self.emit(
                        {"type": "error", "message": pr.note or "HTTPS 证书校验失败"}
                    )
                    return None

                # 注意：HEAD 被 CDN 禁用时 status 是 404/405，但只要 Range 探到了真实大小就照下
                if pr.status >= 400 and pr.size is None:
                    await self.emit(
                        {"type": "error", "message": pr.note or f"HTTP {pr.status}，无法下载"}
                    )
                    return None

                # 被踢到登录页 / 无权限：绝不能把登录页的 HTML 当文件存下来
                if pr.needs_auth:
                    await self.emit(
                        {"type": "error", "message": pr.note or "链接需要登录或无权访问"}
                    )
                    return None

                # 返回的是网页且没有可信长度 —— 大概率不是文件直链
                if pr.size is None and (pr.content_type or "").lower().startswith("text/html"):
                    await self.emit(
                        {"type": "error", "message": pr.note or "返回的是网页而不是文件"}
                    )
                    return None

                # URL 里没有像样的文件名（比如 /download?id=123）时，
                # 用探测到的 Content-Disposition 文件名替换，避免落到 download.bin
                if self.opt.auto_name and pr.filename:
                    better = safe_filename(pr.filename)
                    if better:
                        self.out_path = os.path.join(
                            os.path.dirname(self.out_path) or ".", better
                        )

                # 探测期间用户就点了停止：不要再启动下载
                if self._stop:
                    await self.emit({"type": "state", "state": "paused"})
                    return {"stopped": True, "failed": list(self.failed)}

                await self.emit({"type": "state", "state": "running"})
                if pr.can_parallel:
                    await self._run_parallel(session, pr)
                else:
                    await self._run_single(session, pr)

                if self._stop:
                    self._save_state(force=True)
                    await self.emit({"type": "state", "state": "paused"})
                return {"stopped": self._stop, "failed": list(self.failed)}
        except StopRequested:
            # 单流模式在读取循环里直接抛异常退出，若不在这里接住，
            # 会被下面的通用分支当成错误弹「StopRequested」，体验很差。
            self._save_state(force=True)
            await self.emit({"type": "state", "state": "paused"})
            return {"stopped": True, "failed": list(self.failed)}
        except asyncio.CancelledError:
            self._save_state(force=True)
            await self.emit({"type": "state", "state": "paused"})
            raise
        except Exception as e:  # noqa: BLE001
            self._save_state(force=True)
            await self.emit({"type": "error", "message": f"{type(e).__name__}: {e}"})
            # 已经通过事件把错误告诉 UI 了，不再向上抛，避免面板再弹一次同样的错误
            return None

    # ---------- 单流模式（服务器不支持 Range） ----------

    async def _run_single(self, session: aiohttp.ClientSession, pr: probe_mod.ProbeResult) -> None:
        part = self.out_path + ".part"
        total = pr.size or 0
        self.total = total
        await self.emit({
            "type": "plan", "mode": "single", "size": total,
            "chunk_size": 0, "total_chunks": 0, "resumed": False, "done_chunks": 0,
            "path": self.out_path,
        })
        self._samples.clear()
        self._last_sample_t = 0.0
        self.bytes_now = 0
        self._base_bytes = 0
        got = 0
        h = probe_mod.build_headers(self.headers)
        last_emit = 0.0
        with open(part, "wb") as f:
            async with session.get(self.url, headers=h) as r:
                if r.status >= 400:
                    raise RuntimeError(f"HTTP {r.status}")
                if total == 0:
                    cl = r.headers.get("Content-Length")
                    if cl and cl.isdigit():
                        total = int(cl)
                        self.total = total
                async for data in r.content.iter_chunked(256 * 1024):
                    if self._stop:
                        raise StopRequested()
                    f.write(data)
                    got += len(data)
                    self.bytes_now += len(data)
                    if self.bucket:
                        await self.bucket.consume(len(data))
                    now = time.perf_counter()
                    if now - last_emit > 0.2:
                        last_emit = now
                        await self._emit_progress(got, total, 1)
        if total and got != total:
            raise RuntimeError(f"单流下载不完整: {got}/{total}")
        await self._emit_progress(got, total, 1)
        await self._finalize(pr, part)

    # ---------- 多连接分块模式 ----------

    async def _run_parallel(self, session: aiohttp.ClientSession, pr: probe_mod.ProbeResult) -> None:
        size = int(pr.size or 0)
        self.total = size
        cs = self.opt.chunk_size or planner.choose_chunk_size(size, self.opt.max_concurrency)
        self.chunk_size = cs
        chunks = planner.plan(size, cs)
        self.chunks = chunks
        total_chunks = len(chunks)
        part = self.out_path + ".part"

        rs = resume_mod.ResumeState.load(part)
        resumed = False
        if rs and rs.compatible(size, cs, total_chunks, pr.etag, pr.last_modified):
            done = rs.done_list()
            self._resume = rs
            resumed = True
        else:
            if rs:
                rs.remove()
            done = [False] * total_chunks
            self._resume = resume_mod.ResumeState(part, {}, "")
        self.done = done
        self.done_bytes = sum(
            planner.chunk_bytes(size, cs, i) for i, d in enumerate(done) if d
        )
        self._base_bytes = self.done_bytes

        self._writer = writer_mod.PreallocatedFile(part, size)
        self._writer.prepare()

        self.queue = asyncio.Queue()
        for i, s, e in chunks:
            if not done[i]:
                self.queue.put_nowait((i, s, e, 0))
        pending = self.queue.qsize()

        await self.emit({
            "type": "plan", "mode": "parallel", "size": size,
            "chunk_size": cs, "total_chunks": total_chunks,
            "resumed": resumed, "done_chunks": total_chunks - pending,
            "path": self.out_path,
        })
        if resumed and pending:
            for i, d in enumerate(done):
                if d:
                    await self.emit({"type": "chunk", "i": i, "s": "done"})

        if pending == 0:
            await self._finalize(pr, part)
            return

        if self.opt.speed_limit and self.bucket is None:
            self.bucket = TokenBucket(self.opt.speed_limit)

        self._workers_n = min(self.opt.max_concurrency, pending)
        self.gate = AdaptiveGate(1)
        self.bytes_now = self.done_bytes
        self._samples.clear()
        self._last_sample_t = 0.0

        self.controller = StrategyController(
            gate=self.gate,
            speed_provider=self.speed_now,
            error_provider=lambda: self.errors,
            max_concurrency=self._workers_n,
            ramp_window=self.opt.ramp_window,
            min_gain=self.opt.min_gain,
            emit=self.emit,
            remaining_provider=lambda: (self.queue.qsize() + len(self._active)),
        )

        workers = [
            asyncio.create_task(self._worker(i, session, pr)) for i in range(self._workers_n)
        ]
        ctrl_task = asyncio.create_task(
            self.controller.run(lambda: self._stop or self._all_done())
        )
        prog_task = asyncio.create_task(self._progress_loop())

        try:
            await asyncio.gather(*workers)
        finally:
            for t in (ctrl_task, prog_task):
                t.cancel()
            for t in (ctrl_task, prog_task):
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await t

        self._save_state(force=True)

        if self._stop:
            return
        if self.failed:
            await self.emit({
                "type": "error",
                "message": f"{len(self.failed)} 个分块重试耗尽，未完成下载",
            })
            return

        # 最后一个分块完成后进度循环可能已经退出，补一条 100% 进度，
        # 保证前端与 /api/state 都不会停在「100% 但还差一块」
        await self._emit_progress(self.done_bytes, self.total, 0)
        await self._finalize(pr, part)

    # ---------- worker ----------

    async def _worker(self, wid: int, session: aiohttp.ClientSession, pr: probe_mod.ProbeResult) -> None:
        assert self.queue is not None and self.gate is not None and self._writer is not None
        fh = self._writer.open_writer()
        try:
            while not self._stop:
                try:
                    idx, start, end, attempt = self.queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                await self.gate.acquire()
                self._active.add(idx)
                await self.emit({"type": "chunk", "i": idx, "s": "active", "w": wid})
                ok = False
                retry_delay = 0.0
                requeue_free = False
                try:
                    ok = await self._fetch(session, pr, idx, start, end, fh)
                except StopRequested:
                    requeue_free = True
                except RateLimited:  # noqa: BLE001
                    # 服务器限流：这不是块的错，是并发开太大了。
                    # 立即降档，但下限锁在已验证的安全并发 best，避免连锁降档把并发压到 1。
                    self.rate_limited += 1
                    self.errors += 1
                    floor = self.controller.best if self.controller else 1
                    with contextlib.suppress(Exception):
                        await self.gate.set_limit(max(max(1, floor), self.gate.limit - 1))
                    if self.rate_limited < 300:
                        requeue_free = True
                        retry_delay = min(0.4 + 0.12 * self.rate_limited, 4.0)
                    else:
                        self.failed.append(idx)
                        await self.emit({"type": "chunk", "i": idx, "s": "failed"})
                except Exception:  # noqa: BLE001
                    self.errors += 1
                finally:
                    self._active.discard(idx)
                    await self.gate.release()

                if ok:
                    self.done[idx] = True
                    nbytes = end - start + 1
                    self.done_bytes += nbytes
                    await self.emit({"type": "chunk", "i": idx, "s": "done"})
                    self._save_state()
                    continue

                if requeue_free:
                    if retry_delay:
                        await asyncio.sleep(retry_delay)
                    if not self._stop:
                        self.queue.put_nowait((idx, start, end, attempt))
                    continue

                if attempt + 1 < self.opt.retries:
                    await asyncio.sleep(min(2 ** attempt, 8))
                    if not self._stop:
                        self.queue.put_nowait((idx, start, end, attempt + 1))
                else:
                    self.failed.append(idx)
                    await self.emit({"type": "chunk", "i": idx, "s": "failed"})
        finally:
            fh.close()

    async def _fetch(
        self,
        session: aiohttp.ClientSession,
        pr: probe_mod.ProbeResult,
        idx: int,
        start: int,
        end: int,
        fh,
    ) -> bool:
        expected = end - start + 1
        got = 0
        h = probe_mod.build_headers(self.headers)
        h["Range"] = f"bytes={start}-{end}"
        try:
            async with session.get(self.url, headers=h) as r:
                if r.status in (429, 503):
                    raise RateLimited(f"HTTP {r.status}")
                if r.status == 200:
                    raise RuntimeError("服务器对 Range 请求返回 200，分块下载不可用")
                if r.status != 206:
                    raise RuntimeError(f"HTTP {r.status}")
                # 服务器可能无视 Range 从 0 开始回整段内容（少数 CDN 会这样）。
                # 只核对“长度够不够”会把错位数据写进文件，必须核对起始偏移。
                cr = r.headers.get("Content-Range") or ""
                m = re.match(r"\s*bytes\s+(\d+)-\d+/", cr)
                if m and int(m.group(1)) != start:
                    raise RuntimeError(f"服务器返回的区间起点不对: {cr}")
                fh.seek(start)
                async for data in r.content.iter_chunked(256 * 1024):
                    if self._stop:
                        raise StopRequested()
                    fh.write(data)
                    n = len(data)
                    got += n
                    self.bytes_now += n
                    if self.bucket:
                        await self.bucket.consume(n)
            if got != expected:
                raise RuntimeError(f"分块长度不足 {got}/{expected}")
            return True
        except StopRequested:
            self.bytes_now -= got
            raise
        except Exception:
            self.bytes_now -= got
            raise

    # ---------- 进度 ----------

    async def _progress_loop(self) -> None:
        while True:
            await asyncio.sleep(self.opt.progress_interval)
            active = self.gate.active if self.gate else 0
            await self._emit_progress(self.done_bytes, self.total, active)
            if self._all_done():
                return

    async def _emit_progress(self, confirmed: int, total: int, active: int) -> None:
        sp = self.speed_now()
        elapsed = time.perf_counter() - self._t_start
        # 平均速度只算本次会话真正下载的字节，续传时不要把上一次的进度算进来
        session_done = max(0, confirmed - self._base_bytes)
        avg = session_done / elapsed if elapsed > 0 else 0.0
        percent = (confirmed / total * 100.0) if total else 0.0
        remain = max(0, total - confirmed)
        eta = (remain / sp) if sp > 1 else None
        await self.emit({
            "type": "progress",
            "downloaded": self.bytes_now,
            "confirmed": confirmed,
            "total": total,
            "percent": round(min(100.0, percent), 2),
            "speed": round(sp, 1),
            "avg_speed": round(avg, 1),
            "peak_speed": round(self.peak_speed, 1),
            "eta": eta,
            "active": active,
            "concurrency": self.gate.limit if self.gate else 1,
            "errors": self.errors,
            "elapsed": round(elapsed, 2),
        })

    # ---------- 状态持久化 ----------

    def _save_state(self, force: bool = False) -> None:
        if not self._resume or not self.chunks or not self.probe:
            return
        now = time.monotonic()
        if not force and now - self._last_save < 2.0:
            return
        self._last_save = now
        meta = {
            "size": self.total,
            "chunk_size": self.chunk_size,
            "total_chunks": len(self.chunks),
            "etag": self.probe.etag,
            "last_modified": self.probe.last_modified,
            "final_url": self.probe.final_url,
            "saved_at": time.time(),
        }
        with contextlib.suppress(Exception):
            self._resume.save(meta, self.done)

    # ---------- 收尾 ----------

    async def _finalize(self, pr: probe_mod.ProbeResult, part: str) -> None:
        await self.emit({"type": "verify", "stage": "size"})
        ok, msg = verify_mod.verify_size(part, self.total or None)
        if not ok:
            await self.emit({"type": "error", "message": f"校验失败：{msg}"})
            return

        if self.opt.verify_hash:
            await self.emit({"type": "verify", "stage": "hash"})
            loop = asyncio.get_running_loop()
            last = [0.0]

            def _cb(done: int, total: int) -> None:
                now = time.monotonic()
                if now - last[0] < 0.5:
                    return
                last[0] = now
                fut = loop.create_task(self.emit({
                    "type": "verify", "stage": "hash",
                    "done": done, "total": total,
                    "percent": round(done / total * 100, 2) if total else 0,
                }))
                fut.add_done_callback(lambda f: f.exception())

            ok, msg = await asyncio.to_thread(
                verify_mod.verify_hash, part, self.opt.verify_hash, self.opt.verify_algo, _cb
            )
            if not ok:
                await self.emit({"type": "error", "message": f"校验失败：{msg}"})
                return

        await asyncio.to_thread(os.replace, part, self.out_path)
        if self._resume:
            self._resume.remove()

        elapsed = time.perf_counter() - self._t_start
        session_done = max(0, self.total - self._base_bytes)
        await self.emit({
            "type": "done",
            "path": self.out_path,
            "size": self.total,
            "elapsed": round(elapsed, 2),
            "avg_speed": round(session_done / elapsed, 1) if elapsed > 0 else 0,
            "peak_speed": round(self.peak_speed, 1),
            "strategy": self.controller.history if self.controller else [],
        })
        await self.emit({"type": "state", "state": "done"})
