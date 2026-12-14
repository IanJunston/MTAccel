# MTAccel Rust 版

当前版本：`0.3.0`。

桌面端引擎 + 本地 Web 服务 + CLI 的 Rust 实现。默认二进制只包含一个 exe：

- 引擎：`reqwest`（rustls + CookieJar）+ `tokio`
- 面板服务：`axum`，路由/事件协议与 Python 版完全一致
- 前端：直接 `include_str!` 内嵌 `../app/web/index.html`
- 体积：release 约 2.7 MB（LTO + strip）

## 构建

```bash
cargo build --release
# 产物 rust/target/release/mtaccel.exe
```

`build.rs` 会从 Windows SDK 寻找 `rc.exe`，写入 `icon.ico` 与版本信息；找不到时只跳过资源，不影响编译。

## 运行

```bash
# 面板（默认 127.0.0.1:8765，被占用自动 +1）
./target/release/mtaccel.exe

# 命令行
./target/release/mtaccel.exe "https://example.com/big.iso" -o big.iso
./target/release/mtaccel.exe "https://example.com/big.iso" --threads 32 --limit 10M
./target/release/mtaccel.exe "https://example.com/private.zip" -H "Cookie: session=xxx"
./target/release/mtaccel.exe "https://example.com/big.iso" --hash sha256:abcd...
```

面板参数：`--port`、`--download-dir`、`--no-browser`。下载目录默认在 exe 旁边 `downloads/`。

## 模块

| 文件 | 作用 |
|---|---|
| `probe.rs` | HEAD + Range 探针，大小 / Range / ETag / 文件名 / 单连接基线 / 登录页诊断 |
| `planner.rs` | 4–64 MB 自适应分块，最多 4096 块 |
| `writer.rs` | 预分配文件 |
| `resume.rs` | `.part.json` sidecar：size / chunk_size / total_chunks / etag / last_modified / 完成位串 |
| `bucket.rs` | 全局令牌桶；n 大于桶容量也不会卡死 |
| `scheduler.rs` | 动态并发闸门 + 1→2→4→… 爬坡 + AIMD 稳态 |
| `engine.rs` | worker 池、动态队列、重试退避、限速、进度、校验、收尾 |
| `verify.rs` | 长度校验 + md5/sha1/sha256/sha512；支持 `algo:` 前缀和按长度推断 |
| `server.rs` | `/`、`/api/start|stop|config|state|events|reveal`，SSE 带 id 与增量回放 |
| `cli.rs` | 终端进度与策略输出 |
| `bus.rs` | 事件历史、SSE 广播、状态/任务信息 |

## 与 Python 版的行为对齐

- 事件字段、HTTP 接口、前端 HTML 完全一致
- 支持 HTTP(S) 直链、Range 分块、单流退化为、断点续传、限速、整体 hash、登录页诊断、忽略证书校验
- CookieJar 保留匿名访客 Cookie；`--insecure` 对应 `danger_accept_invalid_certs`
- resume sidecar 版本号仍为 `1`，字段名与 Python 版一致

## 测试

```bash
cargo test
```

单元测试覆盖：分块规划、sidecar 兼容规则、令牌桶极端限速、Hash 长度推断、文件名清洗、Content-Disposition 解析。

完整联调可以使用仓库里的 Python mock 源站：

```bash
python tests/mock_server.py --size 200M --per-conn 5M --port 8899
cargo run -- --no-browser --port 8765
# 或
cargo run -- "http://127.0.0.1:8899/file.bin" -o temp/test.bin
```

## 未做

- 安卓端仍使用 Kotlin 引擎（Rust NDK / UniFFI 在 Roadmap）
- 多任务队列、策略对比实验模式尚未实现
- 没有托盘图标；关闭控制台即退出
