use crate::Args;
use crate::bus::{EventBus, Record};
use crate::engine::Downloader;
use crate::options::{Options, parse_size, parse_verify};
use crate::util::{guess_name, human_eta, human_size, human_speed, safe_filename};
use std::io::Write;
use std::path::{Path, PathBuf};

fn parse_headers(items: &[String]) -> Vec<(String, String)> {
    items
        .iter()
        .filter_map(|it| it.split_once(':'))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .filter(|(k, v)| !k.is_empty() && !v.is_empty())
        .collect()
}

fn ensure_newline(open: &mut bool) {
    if *open {
        println!();
        *open = false;
    }
}

fn output_path(output: Option<&str>, url: &str) -> PathBuf {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    match output {
        Some(o) if !o.trim().is_empty() => {
            let p = Path::new(o);
            let name = p
                .file_name()
                .and_then(|s| s.to_str())
                .and_then(|s| safe_filename(Some(s)))
                .unwrap_or_else(|| "download.bin".to_string());
            let target = match p.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => parent.join(name),
                _ => cwd.join(name),
            };
            if let Some(parent) = target.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            target
        }
        _ => {
            let name =
                safe_filename(Some(&guess_name(url))).unwrap_or_else(|| "download.bin".to_string());
            cwd.join(name)
        }
    }
}

async fn printer(mut rx: tokio::sync::broadcast::Receiver<Record>) {
    let mut open = false;
    loop {
        let rec = match rx.recv().await {
            Ok(r) => r,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
        };
        let ev = &*rec.ev;
        let typ = ev.get("type").and_then(|v| v.as_str()).unwrap_or("");
        match typ {
            "probe" => {
                ensure_newline(&mut open);
                let size = ev.get("size").and_then(|v| v.as_f64());
                let ranges = ev
                    .get("accept_ranges")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let speed = ev.get("single_speed").and_then(|v| v.as_f64());
                println!(
                    "[探测] 大小 {}  Range {}  单连接 {}",
                    human_size(size),
                    if ranges { "支持" } else { "不支持" },
                    human_speed(speed)
                );
                if let Some(note) = ev.get("note").and_then(|v| v.as_str()) {
                    if !note.is_empty() {
                        println!("        {note}");
                    }
                }
            }
            "plan" => {
                ensure_newline(&mut open);
                let mode = ev.get("mode").and_then(|v| v.as_str()).unwrap_or("");
                if mode == "single" {
                    println!("[计划] 服务器不支持 Range，单流下载");
                } else {
                    println!(
                        "[计划] {} 块 × {}  {}",
                        ev.get("total_chunks").and_then(|v| v.as_u64()).unwrap_or(0),
                        human_size(ev.get("chunk_size").and_then(|v| v.as_f64())),
                        if ev.get("resumed").and_then(|v| v.as_bool()).unwrap_or(false) {
                            "续传"
                        } else {
                            "全量"
                        }
                    );
                }
            }
            "strategy" => {
                ensure_newline(&mut open);
                let phase = ev.get("phase").and_then(|v| v.as_str()).unwrap_or("");
                let gain = ev.get("gain").and_then(|v| v.as_f64());
                println!(
                    "[策略] {} {} 并发  {}  {}",
                    if phase == "ramp" { "爬坡" } else { "稳态" },
                    ev.get("concurrency").and_then(|v| v.as_u64()).unwrap_or(0),
                    human_speed(ev.get("speed").and_then(|v| v.as_f64())),
                    gain.map(|g| format!("增益 {:.0}%", g * 100.0))
                        .unwrap_or_default()
                );
            }
            "progress" => {
                let pct = ev.get("percent").and_then(|v| v.as_f64()).unwrap_or(0.0);
                let speed = ev.get("speed").and_then(|v| v.as_f64());
                let confirmed = ev.get("confirmed").and_then(|v| v.as_u64()).unwrap_or(0);
                let total = ev.get("total").and_then(|v| v.as_u64()).unwrap_or(0);
                let active = ev.get("active").and_then(|v| v.as_u64()).unwrap_or(0);
                let conc = ev.get("concurrency").and_then(|v| v.as_u64()).unwrap_or(0);
                let errors = ev.get("errors").and_then(|v| v.as_u64()).unwrap_or(0);
                let eta = ev.get("eta").and_then(|v| v.as_f64());
                print!(
                    "\r{:6.2}%  {:>11}  {} / {}  并发 {}/{}  异常 {}  ETA {}      ",
                    pct,
                    human_speed(speed),
                    human_size(Some(confirmed as f64)),
                    human_size(Some(total as f64)),
                    conc,
                    active,
                    errors,
                    human_eta(eta)
                );
                let _ = std::io::stdout().flush();
                open = true;
            }
            "verify" => {
                ensure_newline(&mut open);
                let stage = ev.get("stage").and_then(|v| v.as_str()).unwrap_or("");
                if stage == "size" {
                    println!("[校验] 文件大小…");
                } else if stage == "hash" {
                    if let Some(p) = ev.get("percent").and_then(|v| v.as_f64()) {
                        print!("\r[校验] Hash {:.0}%      ", p);
                        let _ = std::io::stdout().flush();
                        open = true;
                    }
                }
            }
            "done" => {
                ensure_newline(&mut open);
                println!(
                    "[完成] {}\n        {} · 耗时 {}s · 平均 {} · 峰值 {}",
                    ev.get("path").and_then(|v| v.as_str()).unwrap_or(""),
                    human_size(ev.get("size").and_then(|v| v.as_f64())),
                    ev.get("elapsed").and_then(|v| v.as_f64()).unwrap_or(0.0),
                    human_speed(ev.get("avg_speed").and_then(|v| v.as_f64())),
                    human_speed(ev.get("peak_speed").and_then(|v| v.as_f64()))
                );
            }
            "error" => {
                ensure_newline(&mut open);
                eprintln!(
                    "[错误] {}",
                    ev.get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or("未知错误")
                );
            }
            _ => {}
        }
    }
    ensure_newline(&mut open);
}

pub async fn run(args: Args) -> i32 {
    let Some(url) = args.url.clone() else {
        return 2;
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        eprintln!("只支持 http/https 直链");
        return 2;
    }

    let chunk_size = match args.chunk.as_deref() {
        Some(s) => match parse_size(s) {
            Some(v) => Some(v),
            None => {
                eprintln!("无法解析分块大小: {s}");
                return 2;
            }
        },
        None => None,
    };
    let speed_limit = match args.limit.as_deref() {
        Some(s) => match parse_size(s) {
            Some(v) => Some(v),
            None => {
                eprintln!("无法解析限速: {s}");
                return 2;
            }
        },
        None => None,
    };
    let (verify_hash, verify_algo) = parse_verify(args.hash.as_deref(), None);
    let opt = Options {
        chunk_size,
        max_concurrency: args.threads.clamp(1, 64),
        speed_limit,
        verify_hash,
        verify_algo,
        insecure: args.insecure,
        auto_name: args.output.is_none(),
        ..Options::default()
    };

    let out = output_path(args.output.as_deref(), &url);
    let out = if out.is_absolute() {
        out
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(out)
    };

    let bus = EventBus::new();
    let dl = Downloader::new(
        url.clone(),
        out.to_string_lossy().to_string(),
        parse_headers(&args.header),
        opt,
        bus.clone(),
    );

    println!("MTAccel {} · {}", env!("CARGO_PKG_VERSION"), url);
    println!("保存到: {}", out.to_string_lossy());

    let rx = bus.subscribe();
    let print_task = tokio::spawn(printer(rx));

    let dl2 = dl.clone();
    let stop_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("\n正在停止，已下载分块会保留以便续传…");
            dl2.stop();
        }
    });

    dl.run().await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    print_task.abort();
    let _ = print_task.await;
    stop_task.abort();
    let _ = stop_task.await;

    match bus.status().as_str() {
        "done" => 0,
        "error" => 1,
        _ => 0, // 暂停也按正常退出，重新运行同一命令可续传
    }
}
