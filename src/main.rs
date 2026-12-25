//! fishdown —— 支持多连接分片、断点续传的命令行下载器。
//!
//! 用法:
//!   fishdown <URL> [-o FILE] [-c N]
//!
//! 思路:
//!   1. 发送 `GET Range: bytes=0-0` 探测服务器是否支持 Range 以及文件总大小；
//!   2. 支持 Range 则按 2 MiB 分片，用 N 个 worker 并发拉取（每个 worker 独立
//!      HTTP Client，避免 HTTP/2 下共享连接导致请求复用同一条 TCP 连接）；
//!   3. 分片用 `write_at` 写入文件的对应偏移（多线程写不同区域无需加锁）；
//!   4. 每完成一片把片号追加到状态文件，中断后重跑同一命令即可续传；
//!   5. 不支持 Range 的服务器退化为单连接流式下载。

use std::collections::HashSet;
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reqwest::header::{ACCEPT_ENCODING, CONTENT_RANGE, RANGE};
use reqwest::{Client, StatusCode, Url};
use tokio::task::JoinSet;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const DEFAULT_CONNECTIONS: u64 = 8;
const MAX_CONNECTIONS: u64 = 64;
const PIECE_SIZE: u64 = 2 * 1024 * 1024;
const MAX_ATTEMPTS: u32 = 5;

// ---------------------------------------------------------------------------
// 入口
// ---------------------------------------------------------------------------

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

async fn run() -> Result<()> {
    let Some(args) = parse_args()? else {
        return Ok(());
    };
    let url = Url::parse(&args.url).map_err(|e| format!("无效的 URL: {e}"))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(format!("仅支持 http/https 链接: {}", args.url).into());
    }
    let output = match &args.output {
        Some(p) => p.clone(),
        None => default_output_path(&url),
    };

    let client = build_client()?;
    match probe(&client, &url).await? {
        Probe::Ranged { total } => download_ranged(&url, &output, total, args.connections).await,
        Probe::Full { response } => download_full(response, &output).await,
    }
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
    "用法: fishdown <URL> [选项]\n\
     \n\
     选项:\n\
       -o, --output <FILE>     输出文件路径（默认取 URL 最后一段）\n\
       -c, --connections <N>   并发连接数，1-64（默认 8）\n\
       -h, --help              显示此帮助\n\
     \n\
     中断后重新执行同一条命令即可断点续传。\n"
}

fn parse_args() -> Result<Option<Args>> {
    let mut url: Option<String> = None;
    let mut output: Option<PathBuf> = None;
    let mut connections = DEFAULT_CONNECTIONS;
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
                if n == 0 || n > MAX_CONNECTIONS {
                    return Err(format!("并发数必须在 1-{MAX_CONNECTIONS} 之间").into());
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
// 路径与文件名
// ---------------------------------------------------------------------------

/// 在路径后追加后缀，例如 `foo.bin` -> `foo.bin.part`。
fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

fn part_path(output: &Path) -> PathBuf {
    with_suffix(output, ".part")
}

fn state_path(output: &Path) -> PathBuf {
    with_suffix(output, ".fishdown")
}

fn default_output_path(url: &Url) -> PathBuf {
    let name = url
        .path_segments()
        .and_then(|mut segs| segs.next_back())
        .filter(|s| !s.is_empty() && *s != "." && *s != "..")
        .map(percent_decode)
        .map(|s| {
            s.chars()
                .map(|c| {
                    if c == '/' || c == '\\' || c == ':' {
                        '_'
                    } else {
                        c
                    }
                })
                .collect::<String>()
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "download".to_string());
    PathBuf::from(name)
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ---------------------------------------------------------------------------
// HTTP 探测
// ---------------------------------------------------------------------------

enum Probe {
    /// 服务器支持 Range，并且给出了文件总大小。
    Ranged { total: u64 },
    /// 服务器忽略 Range（返回 200），直接用这个响应做单连接下载。
    Full { response: reqwest::Response },
}

fn build_client() -> Result<Client> {
    let client = Client::builder()
        .user_agent(concat!("fishdown/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(60))
        .build()?;
    Ok(client)
}

/// 用 `Range: bytes=0-0` 探测：206 表示支持分段并给出总大小；200 表示不支持。
async fn probe(client: &Client, url: &Url) -> Result<Probe> {
    let resp = client
        .get(url.clone())
        .header(RANGE, "bytes=0-0")
        .header(ACCEPT_ENCODING, "identity")
        .send()
        .await?;

    match resp.status() {
        StatusCode::PARTIAL_CONTENT => {
            let total = resp
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_total_from_content_range)
                .ok_or("服务器返回 206，但 Content-Range 中缺少总大小")?;
            Ok(Probe::Ranged { total })
        }
        StatusCode::OK => Ok(Probe::Full { response: resp }),
        StatusCode::RANGE_NOT_SATISFIABLE => {
            let total = resp
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_total_from_content_range);
            if total == Some(0) {
                Ok(Probe::Ranged { total: 0 })
            } else {
                Err("服务器拒绝 Range 请求（HTTP 416）".into())
            }
        }
        status => Err(format!("请求失败: HTTP {status}").into()),
    }
}

/// 解析 `bytes 0-99/1234` 中的区间起点、终点和总大小。
fn parse_content_range(value: &str) -> Option<(u64, u64, Option<u64>)> {
    let mut parts = value.split_whitespace();
    let unit = parts.next()?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let range = parts.next()?;
    let (start, rest) = range.split_once('-')?;
    let (end, total) = rest.split_once('/')?;
    let start = start.parse().ok()?;
    let end = end.parse().ok()?;
    let total = if total == "*" {
        None
    } else {
        Some(total.parse().ok()?)
    };
    Some((start, end, total))
}

/// 只取 `Content-Range` 的总大小部分，兼容 `bytes */0` 这种 416 响应的格式。
fn parse_total_from_content_range(value: &str) -> Option<u64> {
    let (_, total) = value.split_once('/')?;
    let total = total.trim();
    if total == "*" {
        None
    } else {
        total.parse().ok()
    }
}

// ---------------------------------------------------------------------------
// 支持 Range：分片并发下载
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct PieceRange {
    start: u64,
    end: u64, // 闭区间
}

fn piece_bounds(idx: u64, total: u64) -> PieceRange {
    let start = idx * PIECE_SIZE;
    let end = ((idx + 1) * PIECE_SIZE - 1).min(total - 1);
    PieceRange { start, end }
}

/// 读取断点状态文件；与当前 URL / 总大小不匹配时返回 None。
fn load_state(path: &Path, url: &str, total: u64) -> Option<HashSet<u64>> {
    let content = fs::read_to_string(path).ok()?;
    let mut lines = content.lines();
    if lines.next()? != format!("url {url}") {
        return None;
    }
    if lines.next()? != format!("total {total}") {
        return None;
    }
    let piece_count = total.div_ceil(PIECE_SIZE);
    let mut done = HashSet::new();
    for line in lines {
        if let Some(rest) = line.strip_prefix("piece ") {
            if let Ok(idx) = rest.trim().parse::<u64>() {
                if idx < piece_count {
                    done.insert(idx);
                }
            }
        }
        // 崩溃时可能留下半行，直接忽略即可
    }
    Some(done)
}

struct Progress {
    done: AtomicU64,
    total: Option<u64>,
}

impl Progress {
    fn add(&self, n: u64) {
        self.done.fetch_add(n, Ordering::Relaxed);
    }

    fn done(&self) -> u64 {
        self.done.load(Ordering::Relaxed)
    }
}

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

        let mut last_done = progress.done();
        let mut last_time = Instant::now();

        loop {
            tick.tick().await;
            let now = Instant::now();
            let done = progress.done();
            let dt = now.duration_since(last_time).as_secs_f64().max(1e-6);
            let speed = (done.saturating_sub(last_done)) as f64 / dt;
            last_done = done;
            last_time = now;

            let line = progress_line(done, progress.total, speed);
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

fn progress_line(done: u64, total: Option<u64>, speed: f64) -> String {
    match total {
        Some(t) if t > 0 => {
            let pct = (done as f64 / t as f64 * 100.0).min(100.0);
            format!(
                "{} / {}  {:5.1}%  {}/s",
                human(done),
                human(t),
                pct,
                human(speed as u64)
            )
        }
        Some(_) => "0 B / 0 B  100.0%".to_string(),
        None => format!("{}  {}/s", human(done), human(speed as u64)),
    }
}

fn human(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{} B", bytes)
    } else {
        format!("{:.1} {}", value, UNITS[unit])
    }
}

fn print_summary(output: &Path, bytes: u64, elapsed: Duration) {
    let secs = elapsed.as_secs_f64();
    let avg = if secs > 0.0 { bytes as f64 / secs } else { 0.0 };
    println!(
        "完成: {}（{}，耗时 {:.1}s，平均 {}/s）",
        output.display(),
        human(bytes),
        secs,
        human(avg as u64)
    );
}

async fn download_ranged(url: &Url, output: &Path, total: u64, connections: u64) -> Result<()> {
    let started = Instant::now();
    let part = part_path(output);
    let state_path = state_path(output);

    if total == 0 {
        let _ = fs::remove_file(&state_path);
        let _ = fs::remove_file(&part);
        File::create(&part)?;
        fs::rename(&part, output)?;
        print_summary(output, 0, started.elapsed());
        return Ok(());
    }

    // 尝试恢复上次的进度
    let mut done_pieces = HashSet::new();
    let mut can_resume = false;
    if part.exists() && state_path.exists() {
        match load_state(&state_path, url.as_str(), total) {
            Some(done) => {
                done_pieces = done;
                can_resume = true;
            }
            None => {
                // 状态文件与当前下载不匹配（URL 或文件大小变了），重新开始
                let _ = fs::remove_file(&state_path);
            }
        }
    }

    let file = if can_resume {
        OpenOptions::new().write(true).open(&part)?
    } else {
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&part)?;
        fs::write(
            &state_path,
            format!("url {}\ntotal {}\n", url.as_str(), total),
        )?;
        f
    };
    let state_file = OpenOptions::new().append(true).open(&state_path)?;
    let state = Arc::new(Mutex::new(state_file));

    let initial_done: u64 = done_pieces
        .iter()
        .map(|&i| {
            let r = piece_bounds(i, total);
            r.end - r.start + 1
        })
        .sum();
    let progress = Arc::new(Progress {
        done: AtomicU64::new(initial_done),
        total: Some(total),
    });

    let mode = if initial_done > 0 {
        "断点续传"
    } else {
        "多连接下载"
    };
    println!(
        "保存到: {}（{}，{}，并发 {}）",
        output.display(),
        human(total),
        mode,
        connections
    );

    let reporter = spawn_reporter(progress.clone());
    let result = run_workers(
        url,
        Arc::new(file),
        total,
        connections,
        done_pieces,
        state.clone(),
        progress.clone(),
    )
    .await;
    reporter.abort();
    clear_progress_line();
    result?;

    // Windows 下删除仍被打开的文件会失败，先释放所有文件句柄
    drop(state);
    let _ = fs::remove_file(&state_path);
    fs::rename(&part, output)?;
    print_summary(output, total, started.elapsed());
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_workers(
    url: &Url,
    file: Arc<File>,
    total: u64,
    connections: u64,
    done_pieces: HashSet<u64>,
    state: Arc<Mutex<File>>,
    progress: Arc<Progress>,
) -> Result<()> {
    let piece_count = total.div_ceil(PIECE_SIZE);
    let next = Arc::new(AtomicU64::new(0));
    let done_pieces = Arc::new(done_pieces);
    let mut join_set = JoinSet::new();

    for _ in 0..connections.min(piece_count) {
        let url = url.clone();
        let file = file.clone();
        let next = next.clone();
        let done_pieces = done_pieces.clone();
        let state = state.clone();
        let progress = progress.clone();

        join_set.spawn(async move {
            // 每个 worker 用独立的 Client：否则在 HTTP/2 下 reqwest 会把并发请求
            // 多路复用到同一条 TCP 连接上，达不到“多连接”加速的效果。
            let client = build_client()?;
            loop {
                let idx = next.fetch_add(1, Ordering::Relaxed);
                if idx >= piece_count {
                    break;
                }
                if done_pieces.contains(&idx) {
                    continue;
                }
                let r = piece_bounds(idx, total);
                download_piece(&client, &url, &file, r, &progress).await?;
                {
                    let mut st = state.lock().unwrap();
                    writeln!(st, "piece {idx}")?;
                    st.flush()?;
                }
            }
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        });
    }

    let mut first_err: Option<Box<dyn Error + Send + Sync>> = None;
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
                // 有分片彻底失败就不必继续了
                join_set.abort_all();
            }
            Err(e) if e.is_cancelled() => {}
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(format!("工作线程异常退出: {e}").into());
                }
            }
        }
    }
    if let Some(e) = first_err {
        return Err(e);
    }
    Ok(())
}

/// 下载一个分片，失败时从已写入的位置继续重试。
async fn download_piece(
    client: &Client,
    url: &Url,
    file: &File,
    range: PieceRange,
    progress: &Progress,
) -> Result<()> {
    let mut pos = range.start;
    let mut attempt = 0u32;
    loop {
        match download_piece_once(client, url, file, &mut pos, range, progress).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                attempt += 1;
                if attempt >= MAX_ATTEMPTS {
                    return Err(format!(
                        "分片 {}-{} 下载失败（已重试 {} 次）: {err}",
                        range.start, range.end, attempt
                    )
                    .into());
                }
                let delay = Duration::from_millis((500u64 << (attempt - 1)).min(5000));
                tokio::time::sleep(delay).await;
            }
        }
    }
}

async fn download_piece_once(
    client: &Client,
    url: &Url,
    file: &File,
    pos: &mut u64,
    range: PieceRange,
    progress: &Progress,
) -> Result<()> {
    let resp = client
        .get(url.clone())
        .header(RANGE, format!("bytes={}-{}", *pos, range.end))
        .header(ACCEPT_ENCODING, "identity")
        .send()
        .await?;

    let status = resp.status();
    if status != StatusCode::PARTIAL_CONTENT {
        return Err(format!("分片请求期望 HTTP 206，实际为 HTTP {status}").into());
    }

    // 校验服务器返回的区间确实从请求的起点开始
    let cr = resp
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some((range_start, _, _)) = parse_content_range(cr) else {
        return Err(format!("服务器返回了无效的 Content-Range: {cr}").into());
    };
    if range_start != *pos {
        return Err(format!(
            "Content-Range 起点 {range_start} 与请求起点 {} 不一致",
            *pos
        )
        .into());
    }

    let mut resp = resp;
    while let Some(chunk) = resp.chunk().await? {
        let remaining = range.end + 1 - *pos;
        if chunk.len() as u64 > remaining {
            return Err("服务器返回的数据超出了请求区间".into());
        }
        write_at_all(file, &chunk, *pos)?;
        *pos += chunk.len() as u64;
        progress.add(chunk.len() as u64);
    }

    if *pos != range.end + 1 {
        return Err(format!("连接提前结束，还差 {} 字节", range.end + 1 - *pos).into());
    }
    Ok(())
}

/// 跨平台按偏移写入：Unix 用 `write_all_at`，Windows 用 `seek_write` 循环。
#[cfg(unix)]
fn write_at_all(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(windows)]
fn write_at_all(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_write(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "无法写入完整缓冲区",
            ));
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// 不支持 Range：单连接流式下载
// ---------------------------------------------------------------------------

async fn download_full(mut resp: reqwest::Response, output: &Path) -> Result<()> {
    let started = Instant::now();
    let part = part_path(output);
    let state_path = state_path(output);
    let _ = fs::remove_file(&state_path);

    let total = resp.content_length();
    println!(
        "保存到: {}（{}，服务器不支持 Range，使用单连接）",
        output.display(),
        total.map(human).unwrap_or_else(|| "大小未知".to_string())
    );

    let progress = Arc::new(Progress {
        done: AtomicU64::new(0),
        total,
    });
    let reporter = spawn_reporter(progress.clone());

    let result: Result<()> = async {
        let mut file = File::create(&part)?;
        while let Some(chunk) = resp.chunk().await? {
            file.write_all(&chunk)?;
            progress.add(chunk.len() as u64);
        }
        file.flush()?;
        drop(file);
        fs::rename(&part, output)?;
        Ok(())
    }
    .await;

    reporter.abort();
    clear_progress_line();
    result?;
    print_summary(output, progress.done(), started.elapsed());
    Ok(())
}

// ---------------------------------------------------------------------------
// 测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_range_parsing() {
        assert_eq!(
            parse_content_range("bytes 0-0/12345"),
            Some((0, 0, Some(12345)))
        );
        assert_eq!(
            parse_content_range("bytes 100-199/200"),
            Some((100, 199, Some(200)))
        );
        assert_eq!(parse_content_range("bytes 0-9/*"), Some((0, 9, None)));
        assert_eq!(parse_content_range("bytes */0"), None);
        assert_eq!(parse_content_range("garbage"), None);

        assert_eq!(
            parse_total_from_content_range("bytes 0-0/12345"),
            Some(12345)
        );
        assert_eq!(parse_total_from_content_range("bytes */0"), Some(0));
        assert_eq!(parse_total_from_content_range("bytes 0-0/*"), None);
    }

    #[test]
    fn piece_bounds_cover_whole_file() {
        let total = 2 * PIECE_SIZE + 123;
        let count = total.div_ceil(PIECE_SIZE);
        assert_eq!(count, 3);
        assert_eq!(piece_bounds(0, total).start, 0);
        assert_eq!(piece_bounds(0, total).end, PIECE_SIZE - 1);
        assert_eq!(piece_bounds(1, total).start, PIECE_SIZE);
        assert_eq!(piece_bounds(2, total).end, total - 1);

        // 最后一片长度为 123
        let last = piece_bounds(2, total);
        assert_eq!(last.end - last.start + 1, 123);
    }

    #[test]
    fn percent_decode_basic() {
        assert_eq!(percent_decode("my%20file.zip"), "my file.zip");
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("a%2"), "a%2");
    }

    #[test]
    fn human_sizes() {
        assert_eq!(human(0), "0 B");
        assert_eq!(human(1023), "1023 B");
        assert_eq!(human(1024), "1.0 KiB");
        assert_eq!(human(2 * 1024 * 1024), "2.0 MiB");
    }
}
