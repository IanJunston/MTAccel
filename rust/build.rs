fn main() {
    #[cfg(windows)]
    windows_resource();
}

#[cfg(windows)]
fn windows_resource() {
    use std::path::PathBuf;

    // 把 Windows SDK 的 rc.exe 目录临时放进 PATH，winres 在 MSVC 下需要它。
    if let Ok(kits) = std::env::var("ProgramFiles(x86)") {
        let bin = PathBuf::from(kits).join("Windows Kits/10/bin");
        if let Ok(entries) = std::fs::read_dir(&bin) {
            for entry in entries.flatten() {
                let rc = entry.path().join("x64/rc.exe");
                if rc.exists() {
                    if let Some(dir) = rc.parent() {
                        let old = std::env::var("PATH").unwrap_or_default();
                        // build.rs 在编译期单线程执行，改 PATH 只为让 winres 找到 rc.exe
                        unsafe {
                            std::env::set_var("PATH", format!("{};{}", dir.display(), old));
                        }
                        break;
                    }
                }
            }
        }
    }

    let mut res = winres::WindowsResource::new();
    res.set_icon("../icon.ico");
    res.set("ProductName", "MTAccel");
    res.set("FileDescription", "MTAccel 多线程下载加速器");
    res.set("FileVersion", "0.2.0.0");
    res.set("ProductVersion", "0.2.0.0");
    res.set("OriginalFilename", "MTAccel.exe");
    res.set("LegalCopyright", "MIT License");
    if let Err(e) = res.compile() {
        println!("cargo:warning=icon/resource compile skipped: {e}");
    }
}
