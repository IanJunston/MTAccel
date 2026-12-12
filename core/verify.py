"""完整性校验。

诚实说明一个限制：
    整体 hash（MD5/SHA256）**无法并行**——hash 是链式的，第 N 块的摘要依赖第 N-1 块。
    所以这里只能顺序读一遍文件计算。好在顺序读能跑满磁盘带宽，瓶颈通常在 hash 的
    单核 CPU 上（约 500MB/s ~ 1.5GB/s），10GB 文件大约 10~20 秒，可接受。

    真正能"并行"的是**分块独立校验**（每块单独算 hash），但那需要服务器提供每块的
    期望值，常规 HTTP 下载没有这个信息。所以不做虚假的并行优化。

校验策略：
    1. 长度校验（必做，几乎零成本）—— 能挡住 90% 的截断类错误
    2. 整体 hash（可选，需用户提供期望值，或服务器给了 Content-MD5）
"""

from __future__ import annotations

import hashlib
import os

# 常见摘要的十六进制长度 → 算法名。用于：
#   1) 解析 "sha256:…" 前缀
#   2) 用户只贴了一串摘要时，按长度推断算法
_HEX_ALGO_BY_LEN = {32: "md5", 40: "sha1", 64: "sha256", 128: "sha512"}
_KNOWN_ALGOS = set(_HEX_ALGO_BY_LEN.values()) | {"blake2b", "blake2s"}


def guess_algo(expected: str, fallback: str = "sha256") -> str:
    """按摘要长度猜算法；猜不出来就返回 fallback。"""
    exp = (expected or "").strip().lower()
    if ":" in exp:
        prefix = exp.split(":", 1)[0]
        if prefix in _KNOWN_ALGOS:
            return prefix
    exp = exp.replace(":", "").replace(" ", "")
    return _HEX_ALGO_BY_LEN.get(len(exp), fallback)


def verify_size(path: str, expected: int | None) -> tuple[bool, str]:
    if expected is None:
        return True, ""
    try:
        actual = os.path.getsize(path)
    except OSError as e:
        return False, f"无法读取文件: {e}"
    if actual != expected:
        return False, f"大小不符: 实际 {actual} / 期望 {expected}"
    return True, ""


def hash_file(
    path: str,
    algo: str = "sha256",
    chunk: int = 8 * 1024 * 1024,
    on_progress=None,
) -> str:
    h = hashlib.new(algo)
    total = os.path.getsize(path)
    done = 0
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
            done += len(b)
            if on_progress:
                on_progress(done, total)
    return h.hexdigest()


def verify_hash(path: str, expected: str, algo: str = "sha256", on_progress=None) -> tuple[bool, str]:
    exp = (expected or "").strip().lower()
    # 兼容面板里常见的 "sha256:abc…" / "md5:…" 写法；前缀与参数冲突时以文本前缀为准
    if ":" in exp:
        prefix, _, rest = exp.partition(":")
        if prefix in _KNOWN_ALGOS:
            algo, exp = prefix, rest.strip()
    exp = exp.replace(" ", "")
    try:
        expected_len = hashlib.new(algo).digest_size * 2
    except ValueError:
        expected_len = 0
    # 没写前缀、长度又和当前算法对不上时，按长度推断（常见：把 md5 贴进了 sha256 的框）
    if len(exp) != expected_len:
        inferred = _HEX_ALGO_BY_LEN.get(len(exp))
        if inferred:
            algo = inferred
    try:
        actual = hash_file(path, algo=algo, on_progress=on_progress)
    except ValueError:
        return False, f"不支持的哈希算法: {algo}"
    if len(exp) != len(actual):
        return False, (
            f"{algo} 摘要长度不对: 期望 {len(exp)} 位，实际 {len(actual)} 位"
            f"（是不是把 md5 当成 sha256 了？）"
        )
    if actual.lower() != exp:
        return False, f"{algo} 不符: 实际 {actual}"
    return True, f"{algo} 校验通过"
