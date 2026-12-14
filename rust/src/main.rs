mod bucket;
mod bus;
mod cli;
mod engine;
mod options;
mod planner;
mod platform;
mod probe;
mod resume;
mod scheduler;
mod server;
mod util;
mod verify;
mod writer;

use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug, Clone)]
#[command(
    name = "MTAccel",
    version,
    about = "MTAccel · 多线程下载加速器（自适应并发 + 断点续传）"
)]
pub struct Args {
    /// 下载地址；不带地址时启动本地面板
    #[arg(value_name = "URL")]
    pub url: Option<String>,

    /// 输出文件名或路径
    #[arg(short = 'o', long = "output", value_name = "FILE")]
    pub output: Option<String>,

    /// 最大并发连接数
    #[arg(long, default_value_t = 32)]
    pub threads: usize,

    /// 分块大小，如 8M（默认自动）
    #[arg(long)]
    pub chunk: Option<String>,

    /// 限速，如 5M
    #[arg(long)]
    pub limit: Option<String>,

    /// 自定义请求头，如 -H "Referer: https://example.com"
    #[arg(short = 'H', long = "header", value_name = "NAME: VALUE")]
    pub header: Vec<String>,

    /// 校验 Hash，如 sha256:abc… 或 md5:…
    #[arg(long = "hash")]
    pub hash: Option<String>,

    /// 跳过 HTTPS 证书校验（只对信任的站点）
    #[arg(long)]
    pub insecure: bool,

    /// 面板端口（被占用自动 +1）
    #[arg(long, default_value_t = 8765)]
    pub port: u16,

    /// 面板默认下载目录
    #[arg(long = "download-dir", value_name = "DIR")]
    pub download_dir: Option<String>,

    /// 不自动打开浏览器
    #[arg(long = "no-browser")]
    pub no_browser: bool,
}

fn default_download_dir() -> PathBuf {
    if let Ok(exe) = std::env::current_exe() {
        if let Some(parent) = exe.parent() {
            return parent.join("downloads");
        }
    }
    std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join("downloads")
}

#[tokio::main]
async fn main() {
    platform::set_console_utf8();
    let args = Args::parse();

    if args.url.is_some() {
        let code = cli::run(args).await;
        std::process::exit(code);
    }

    let dir = match args.download_dir.as_deref() {
        Some(d) => {
            let p = PathBuf::from(d);
            if p.is_absolute() {
                p
            } else {
                std::env::current_dir()
                    .unwrap_or_else(|_| PathBuf::from("."))
                    .join(p)
            }
        }
        None => default_download_dir(),
    };

    if let Err(e) = server::run_server(args.port, dir, args.no_browser).await {
        eprintln!("启动失败: {e:#}");
        std::process::exit(1);
    }
}
