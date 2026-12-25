//! fishdown 命令行入口：参数解析与终端进度显示。
//! 下载逻辑全部在库中（见 `src/lib.rs`）。

use std::io::{self, IsTerminal, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fishdown::{DownloadOptions, DownloadSummary, Progress, Url, human_bytes};

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        // 如果进度行还停留在终端上，先换行再输出错误
        if io::stdout().is_terminal() {
            eprintln!();
        }
        eprintln!("错误: {e}");
        std::process::exit(1);
    }
}

async fn run() -> fishdown::Result<()> {
    let Some(args) = parse_args()? else {
        return Ok(());
    };
    let url = Url::parse(&args.url).map_err(|e| format!("无效的 URL: {e}"))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(format!("仅支持 http/https 链接: {}", args.url).into());
    }
    let output = match &args.output {
        Some(p) => p.clone(),
        None => fishdown::default_output_path(&url),
    };
    let options = DownloadOptions::new(&output).connections(args.connections);

    println!("下载到: {}", output.display());

    let task = fishdown::download(&args.url, &options);
    let progress = task.progress();
    let reporter = spawn_reporter(progress);

    let result = task.await;
    reporter.abort();
    clear_progress_line();
    let summary = result?;

    let kind = match (summary.resumed, summary.ranged) {
        (true, _) => "断点续传",
        (false, true) => "多连接下载",
        (false, false) => "单连接下载",
    };
    print_summary(&summary, kind);
    Ok(())
}

// ---------------------------------------------------------------------------
// 命令行参数
// ---------------------------------------------------------------------------

struct Args {
    url: String,
    output: Option<PathBuf>,
    connections: u64,
}

fn usage() -> &'static str {
    concat!(
        "用法: fishdown <URL> [选项]\n\n",
        "选项:\n",
        "  -o, --output <FILE>     输出文件路径（默认取 URL 最后一段）\n",
        "  -c, --connections <N>   并发连接数，1-64（默认 8）\n",
        "  -h, --help              显示此帮助\n\n",
        "中断后重新执行同一条命令即可断点续传。\n"
    )
}

fn parse_args() -> fishdown::Result<Option<Args>> {
    let mut url: Option<String> = None;
    let mut output: Option<PathBuf> = None;
    let mut connections = fishdown::DEFAULT_CONNECTIONS;
    let mut it = std::env::args().skip(1);

    while let Some(arg) = it.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print!("{}", usage());
                return Ok(None);
            }
            "-o" | "--output" => {
                let v = it.next().ok_or("选项 -o 需要一个文件路径")?;
                output = Some(PathBuf::from(v));
            }
            "-c" | "--connections" => {
                let v = it.next().ok_or("选项 -c 需要一个数字")?;
                let n: u64 = v.parse().map_err(|_| format!("无效的并发数: {v}"))?;
                if n == 0 || n > fishdown::MAX_CONNECTIONS {
                    return Err(format!("并发数必须在 1-{} 之间", fishdown::MAX_CONNECTIONS).into());
                }
                connections = n;
            }
            s if s.starts_with('-') && s.len() > 1 => {
                return Err(format!("未知选项: {s}\n\n{}", usage()).into());
            }
            s => {
                if url.is_none() {
                    url = Some(s.to_string());
                } else {
                    return Err(format!("多余的参数: {s}").into());
                }
            }
        }
    }

    let url = url.ok_or_else(|| format!("缺少 URL\n\n{}", usage()))?;
    Ok(Some(Args {
        url,
        output,
        connections,
    }))
}

// ---------------------------------------------------------------------------
// 终端进度显示
// ---------------------------------------------------------------------------

fn spawn_reporter(progress: Arc<Progress>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let tty = io::stdout().is_terminal();
        let period = if tty {
            Duration::from_millis(200)
        } else {
            Duration::from_secs(2)
        };
        let mut tick = tokio::time::interval(period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await; // 消耗掉 interval 的第一次立即触发

        let mut last_done = progress.downloaded();
        let mut last_time = Instant::now();

        loop {
            tick.tick().await;
            let now = Instant::now();
            let done = progress.downloaded();
            let dt = now.duration_since(last_time).as_secs_f64().max(1e-6);
            let speed = done.saturating_sub(last_done) as f64 / dt;
            last_done = done;
            last_time = now;

            let line = progress_line(done, progress.total(), progress.percent(), speed);
            if tty {
                print!("\r{:<78}", line);
            } else {
                println!("{line}");
            }
            let _ = io::stdout().flush();
        }
    })
}

fn clear_progress_line() {
    if io::stdout().is_terminal() {
        print!("\r{}\r", " ".repeat(78));
        let _ = io::stdout().flush();
    }
}

fn progress_line(done: u64, total: Option<u64>, percent: Option<f64>, speed: f64) -> String {
    let speed = human_bytes(speed as u64);
    match (total, percent) {
        (Some(t), Some(p)) => format!(
            "{} / {}  {:5.1}%  {}/s",
            human_bytes(done),
            human_bytes(t),
            p,
            speed
        ),
        _ => format!("{}  {}/s", human_bytes(done), speed),
    }
}

fn print_summary(s: &DownloadSummary, kind: &str) {
    let secs = s.elapsed.as_secs_f64();
    let avg = if secs > 0.0 {
        s.bytes as f64 / secs
    } else {
        0.0
    };
    println!(
        "完成: {}（{}，{}，耗时 {:.1}s，平均 {}/s）",
        s.output.display(),
        human_bytes(s.bytes),
        kind,
        secs,
        human_bytes(avg as u64)
    );
}
