//! 作为库使用 fishdown 的示例：下载并在另一个任务里轮询进度。
//!
//! 运行：
//! `cargo run --example progress -- <URL> [输出文件] [并发数]`

use std::time::Duration;

use fishdown::{DownloadOptions, human_bytes};

#[tokio::main]
async fn main() -> fishdown::Result<()> {
    let mut args = std::env::args().skip(1);
    let url = args
        .next()
        .ok_or("用法: cargo run --example progress -- <URL> [输出文件] [并发数]")?;
    let output = args.next().unwrap_or_else(|| "download.bin".to_string());
    let connections: u64 = match args.next() {
        Some(s) => s.parse().map_err(|_| format!("无效的并发数: {s}"))?,
        None => fishdown::DEFAULT_CONNECTIONS,
    };

    let options = DownloadOptions::new(output).connections(connections);

    // download() 返回 DownloadTask：既是 Future，也能取进度句柄
    let task = fishdown::download(&url, &options);
    let progress = task.progress();

    // 在另一个任务里轮询进度（真实程序里可以接到 GUI / TUI）
    let watcher = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            tick.tick().await;
            match (progress.downloaded(), progress.total()) {
                (done, Some(total)) => println!(
                    "{:5.1}%  {} / {}",
                    progress.percent().unwrap_or(0.0),
                    human_bytes(done),
                    human_bytes(total)
                ),
                (done, None) => println!("已下载 {}", human_bytes(done)),
            }
        }
    });

    let summary = task.await?;
    watcher.abort();

    let secs = summary.elapsed.as_secs_f64();
    let avg = if secs > 0.0 {
        summary.bytes as f64 / secs
    } else {
        0.0
    };
    println!(
        "完成: {}（{}，耗时 {:.2}s，平均 {}/s，{}{}）",
        summary.output.display(),
        human_bytes(summary.bytes),
        secs,
        human_bytes(avg as u64),
        if summary.ranged {
            "分片并发"
        } else {
            "单连接"
        },
        if summary.resumed {
            "，断点续传"
        } else {
            ""
        },
    );
    Ok(())
}
