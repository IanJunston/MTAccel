"""多线程下载引擎核心包。

分层：
    probe    -> 能力探测（大小 / Range / ETag / 单连接基线速度）
    planner  -> 分块规划
    writer   -> 预分配 + 偏移写
    resume   -> 断点续传状态
    verify   -> 完整性校验
    scheduler-> 自适应并发（爬坡 + AIMD）
    engine   -> 主调度：worker 池 + 动态队列 + 事件流

引擎层只通过事件（dict）对外通信，不依赖任何 UI。
Rust 版已在 rust/ 落地：保持同一事件协议与 HTTP/SSE 接口，直接复用前端。
本包保留为参考实现与回归对照。
"""

__version__ = "0.3.0"
