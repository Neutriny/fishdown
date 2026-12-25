//! # fishdown
//!
//! 一个轻量的异步 HTTP(S) 多连接分片下载库，支持断点续传。
//!
//! ## 快速开始
//!
//! ```no_run
//! # async fn demo() -> fishdown::Result<()> {
//! let options = fishdown::DownloadOptions::new("big.zip").connections(8);
//! let task = fishdown::download("https://example.com/big.zip", &options);
//! let _progress = task.progress(); // 可在其他任务中轮询进度
//! let summary = task.await?;
//! println!("下载了 {} 字节，用时 {:?}", summary.bytes, summary.elapsed);
//! # Ok(())
//! # }
//! ```
//!
//! 工作流程：
//!
//! 1. 发送 `GET Range: bytes=0-0` 探测服务器是否支持 Range 以及文件总大小；
//! 2. 支持 Range 时按 `piece_size` 分片，用 `connections` 个 worker 并发拉取
//!    （每个 worker 使用独立的 HTTP Client，避免 HTTP/2 下共享连接导致请求
//!    复用同一条 TCP 连接）；
//! 3. 分片用 `write_all_at` / `seek_write` 写入文件对应偏移，多线程写不同区域无需加锁；
//! 4. 每完成一片把片号追加到状态文件，中断后以相同参数重新调用即可续传；
//! 5. 不支持 Range 的服务器退化为单连接流式下载。
//!
//! 临时文件与状态文件：
//!
//! - `<output>.part`：下载中的数据文件，完成（或续传完成）后重命名为 `<output>`；
//! - `<output>.fishdown`：断点续传状态文件，完成后自动删除。

use std::collections::HashSet;
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use reqwest::header::{ACCEPT_ENCODING, CONTENT_RANGE, RANGE};
use reqwest::{Client, StatusCode};
use tokio::task::JoinSet;

/// 重新导出 [`reqwest::Url`]，方便调用方根据 URL 构造默认文件名。
pub use reqwest::Url;

/// 便捷的错误类型：所有错误都可以转换为 `Box<dyn Error + Send + Sync>`。
pub type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

/// 默认并发连接数。
pub const DEFAULT_CONNECTIONS: u64 = 8;
/// 允许的最大并发连接数。
pub const MAX_CONNECTIONS: u64 = 64;
/// 默认分片大小：2 MiB。
pub const DEFAULT_PIECE_SIZE: u64 = 2 * 1024 * 1024;
/// 默认单片最大尝试次数。
pub const DEFAULT_MAX_ATTEMPTS: u32 = 5;

const RETRY_BASE_MS: u64 = 500;
const RETRY_MAX_MS: u64 = 5000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const READ_TIMEOUT: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------------------
// 公开类型
// ---------------------------------------------------------------------------

/// 下载选项。
///
/// 用 [`DownloadOptions::new`] 创建后链式配置：
///
/// ```
/// let options = fishdown::DownloadOptions::new("out.bin")
///     .connections(4)
///     .piece_size(1024 * 1024)
///     .max_attempts(3);
/// assert_eq!(options.connections, 4);
/// ```
#[derive(Debug, Clone)]
pub struct DownloadOptions {
    /// 输出文件路径。
    pub output: PathBuf,
    /// 并发连接数，内部会被限制在 `1..=MAX_CONNECTIONS`。
    pub connections: u64,
    /// 分片大小（字节），默认 2 MiB。
    pub piece_size: u64,
    /// 每个分片失败时的最大尝试次数（含首次），默认 5。
    pub max_attempts: u32,
}

impl DownloadOptions {
    /// 创建选项，指定输出文件路径，其余字段取默认值。
    pub fn new(output: impl Into<PathBuf>) -> Self {
        Self {
            output: output.into(),
            connections: DEFAULT_CONNECTIONS,
            piece_size: DEFAULT_PIECE_SIZE,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
        }
    }

    /// 设置并发连接数（内部限制在 `1..=MAX_CONNECTIONS`）。
    pub fn connections(mut self, n: u64) -> Self {
        self.connections = n;
        self
    }

    /// 设置分片大小（字节，最小为 1）。
    pub fn piece_size(mut self, bytes: u64) -> Self {
        self.piece_size = bytes;
        self
    }

    /// 设置每个分片的最大尝试次数（至少为 1）。
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n;
        self
    }
}

/// 下载进度句柄，可跨任务共享、随时轮询。
///
/// 由 [`DownloadTask::progress`] 获得；`downloaded()` 在分片读到数据时实时增加。
#[derive(Debug, Default)]
pub struct Progress {
    done: AtomicU64,
    total: OnceLock<u64>,
}

impl Progress {
    /// 已下载的总字节数（含断点续传时已完成的字节）。
    pub fn downloaded(&self) -> u64 {
        self.done.load(Ordering::Relaxed)
    }

    /// 文件总大小；探测完成前或服务器未提供时为 `None`。
    pub fn total(&self) -> Option<u64> {
        self.total.get().copied()
    }

    /// 完成百分比（0.0–100.0）；总大小未知时为 `None`。
    pub fn percent(&self) -> Option<f64> {
        let total = self.total()?;
        if total == 0 {
            Some(100.0)
        } else {
            Some((self.downloaded() as f64 / total as f64 * 100.0).min(100.0))
        }
    }

    /// 是否所有数据都已到达。
    pub fn is_complete(&self) -> bool {
        matches!(self.total(), Some(total) if self.downloaded() >= total)
    }

    fn add(&self, n: u64) {
        self.done.fetch_add(n, Ordering::Relaxed);
    }

    fn set_total(&self, total: Option<u64>) {
        if let Some(t) = total {
            let _ = self.total.set(t);
        }
    }
}

/// 一次下载的结果摘要。
#[derive(Debug, Clone)]
pub struct DownloadSummary {
    /// 最终输出文件路径。
    pub output: PathBuf,
    /// 写入的字节总数。
    pub bytes: u64,
    /// 总耗时。
    pub elapsed: Duration,
    /// 本次是否从上次中断的进度续传（且已有完成的分片）。
    pub resumed: bool,
    /// 是否使用了分片并发下载（`false` 表示服务器不支持 Range，走了单连接）。
    pub ranged: bool,
}

/// 一次下载任务：既是 [`Future`]，又能通过 [`DownloadTask::progress`] 拿到进度句柄。
///
/// 注意：`task.progress()` 需要在 `task.await` 之前调用（await 会消耗 task）。
pub struct DownloadTask {
    progress: Arc<Progress>,
    inner: Pin<Box<dyn Future<Output = Result<DownloadSummary>> + Send>>,
}

impl DownloadTask {
    /// 获取进度句柄的共享引用，可在其他任务中轮询。
    pub fn progress(&self) -> Arc<Progress> {
        Arc::clone(&self.progress)
    }
}

impl Future for DownloadTask {
    type Output = Result<DownloadSummary>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.inner.as_mut().poll(cx)
    }
}

/// 启动一次下载（异步）。
///
/// 返回的 [`DownloadTask`] 在被 `await` 之前不会开始工作；先通过
/// [`DownloadTask::progress`] 取进度句柄，再 `await` 拿到 [`DownloadSummary`]。
///
/// `url` 必须是 `http` 或 `https` 链接。若输出路径已存在，会被覆盖。
pub fn download(url: &str, options: &DownloadOptions) -> DownloadTask {
    let progress = Arc::new(Progress::default());
    let url = url.to_string();
    let options = options.clone();
    let task_progress = Arc::clone(&progress);
    let inner = async move { run(&url, &options, &task_progress).await };
    DownloadTask {
        progress,
        inner: Box::pin(inner),
    }
}

// ---------------------------------------------------------------------------
// 路径辅助
// ---------------------------------------------------------------------------

/// 在路径后追加后缀，例如 `foo.bin` -> `foo.bin.part`。
pub fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

/// 下载中的数据文件路径：`<output>.part`。
pub fn part_path(output: &Path) -> PathBuf {
    with_suffix(output, ".part")
}

/// 断点续传状态文件路径：`<output>.fishdown`。
pub fn state_path(output: &Path) -> PathBuf {
    with_suffix(output, ".fishdown")
}

/// 根据 URL 最后一段生成默认输出文件名。
///
/// 会做百分比解码，并把 `/`、`\\`、`:` 替换为 `_`；无法得到有效名字时返回 `download`。
pub fn default_output_path(url: &Url) -> PathBuf {
    let name = url
        .path_segments()
        .and_then(|mut segs| segs.next_back())
        .filter(|s| !s.is_empty() && *s != "." && *s != "..")
        .map(percent_decode)
        .map(|s| sanitize_filename(&s))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "download".to_string());
    PathBuf::from(name)
}

fn sanitize_filename(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c == '/' || c == '\\' || c == ':' {
                '_'
            } else {
                c
            }
        })
        .collect()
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
// 主流程
// ---------------------------------------------------------------------------

async fn run(
    url_str: &str,
    options: &DownloadOptions,
    progress: &Arc<Progress>,
) -> Result<DownloadSummary> {
    let started = Instant::now();
    let url = Url::parse(url_str).map_err(|e| format!("无效的 URL: {e}"))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(format!("仅支持 http/https 链接: {url_str}").into());
    }

    let connections = options.connections.clamp(1, MAX_CONNECTIONS);
    let piece_size = options.piece_size.max(1);
    let max_attempts = options.max_attempts.max(1);
    let output = &options.output;

    let client = build_client()?;
    match probe(&client, &url).await? {
        Probe::Ranged { total } => {
            download_ranged(
                &url,
                output,
                total,
                connections,
                piece_size,
                max_attempts,
                progress,
                started,
            )
            .await
        }
        Probe::Full { response } => download_full(response, output, progress, started).await,
    }
}

enum Probe {
    /// 服务器支持 Range，并且给出了文件总大小。
    Ranged { total: u64 },
    /// 服务器忽略 Range（返回 200），直接用这个响应做单连接流式下载。
    Full { response: reqwest::Response },
}

fn build_client() -> Result<Client> {
    let client = Client::builder()
        .user_agent(concat!("fishdown/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_TIMEOUT)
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

// ---------------------------------------------------------------------------
// Content-Range 解析
// ---------------------------------------------------------------------------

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PieceRange {
    start: u64,
    end: u64, // 闭区间
}

fn piece_bounds(idx: u64, total: u64, piece_size: u64) -> PieceRange {
    let start = idx.saturating_mul(piece_size);
    let end = idx
        .saturating_add(1)
        .saturating_mul(piece_size)
        .saturating_sub(1)
        .min(total.saturating_sub(1));
    PieceRange { start, end }
}

/// 读取断点状态文件；URL、总大小或分片大小不匹配时返回 `None`。
fn load_state(path: &Path, url: &str, total: u64, piece_size: u64) -> Option<HashSet<u64>> {
    let content = fs::read_to_string(path).ok()?;
    let mut lines = content.lines();
    if lines.next()? != format!("url {url}") {
        return None;
    }
    if lines.next()? != format!("total {total}") {
        return None;
    }
    if lines.next()? != format!("piece_size {piece_size}") {
        return None;
    }
    let piece_count = total.div_ceil(piece_size);
    let mut done = HashSet::new();
    for line in lines {
        if let Some(rest) = line.strip_prefix("piece ")
            && let Ok(idx) = rest.trim().parse::<u64>()
            && idx < piece_count
        {
            done.insert(idx);
        }
        // 崩溃时可能留下残缺行，直接忽略
    }
    Some(done)
}

#[allow(clippy::too_many_arguments)]
async fn download_ranged(
    url: &Url,
    output: &Path,
    total: u64,
    connections: u64,
    piece_size: u64,
    max_attempts: u32,
    progress: &Arc<Progress>,
    started: Instant,
) -> Result<DownloadSummary> {
    let part = part_path(output);
    let state_path = state_path(output);
    progress.set_total(Some(total));

    if total == 0 {
        // 空文件：不需要分片
        let _ = fs::remove_file(&state_path);
        let _ = fs::remove_file(&part);
        File::create(&part)?;
        fs::rename(&part, output)?;
        return Ok(DownloadSummary {
            output: output.to_path_buf(),
            bytes: 0,
            elapsed: started.elapsed(),
            resumed: false,
            ranged: true,
        });
    }

    // 尝试恢复上次的进度；状态文件与当前下载不匹配时重新开始
    let mut done_pieces = HashSet::new();
    let mut can_resume = false;
    if part.exists() && state_path.exists() {
        match load_state(&state_path, url.as_str(), total, piece_size) {
            Some(done) => {
                done_pieces = done;
                can_resume = true;
            }
            None => {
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
            format!(
                "url {}\ntotal {}\npiece_size {}\n",
                url.as_str(),
                total,
                piece_size
            ),
        )?;
        f
    };
    let state_file = OpenOptions::new().append(true).open(&state_path)?;
    let state = Arc::new(Mutex::new(state_file));

    let initial_done: u64 = done_pieces
        .iter()
        .map(|&i| {
            let r = piece_bounds(i, total, piece_size);
            r.end - r.start + 1
        })
        .sum();
    progress.add(initial_done);
    let resumed = can_resume && initial_done > 0;

    // 失败时保留 .part 和状态文件，调用方重新下载时即可续传
    run_workers(
        url,
        Arc::new(file),
        total,
        connections,
        piece_size,
        max_attempts,
        done_pieces,
        Arc::clone(&state),
        progress,
    )
    .await?;

    // Windows 下删除仍被打开的文件会失败，先释放所有文件句柄
    drop(state);
    let _ = fs::remove_file(&state_path);
    fs::rename(&part, output)?;

    Ok(DownloadSummary {
        output: output.to_path_buf(),
        bytes: total,
        elapsed: started.elapsed(),
        resumed,
        ranged: true,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_workers(
    url: &Url,
    file: Arc<File>,
    total: u64,
    connections: u64,
    piece_size: u64,
    max_attempts: u32,
    done_pieces: HashSet<u64>,
    state: Arc<Mutex<File>>,
    progress: &Arc<Progress>,
) -> Result<()> {
    let piece_count = total.div_ceil(piece_size);
    let next = Arc::new(AtomicU64::new(0));
    let done_pieces = Arc::new(done_pieces);
    let mut join_set = JoinSet::new();

    for _ in 0..connections.min(piece_count) {
        let url = url.clone();
        let file = Arc::clone(&file);
        let next = Arc::clone(&next);
        let done_pieces = Arc::clone(&done_pieces);
        let state = Arc::clone(&state);
        let progress = Arc::clone(progress);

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
                let r = piece_bounds(idx, total, piece_size);
                download_piece(&client, &url, &file, r, max_attempts, &progress).await?;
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
    max_attempts: u32,
    progress: &Progress,
) -> Result<()> {
    let mut pos = range.start;
    let mut attempt = 0u32;
    loop {
        match download_piece_once(client, url, file, &mut pos, range, progress).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                attempt += 1;
                if attempt >= max_attempts {
                    return Err(format!(
                        "分片 {}-{} 下载失败（已重试 {} 次）: {err}",
                        range.start, range.end, attempt
                    )
                    .into());
                }
                let delay =
                    Duration::from_millis((RETRY_BASE_MS << (attempt - 1)).min(RETRY_MAX_MS));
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

async fn download_full(
    resp: reqwest::Response,
    output: &Path,
    progress: &Arc<Progress>,
    started: Instant,
) -> Result<DownloadSummary> {
    let part = part_path(output);
    let state_path = state_path(output);
    let _ = fs::remove_file(&state_path); // 旧的断点状态不再适用
    progress.set_total(resp.content_length());

    if let Err(e) = stream_to_file(resp, &part, progress).await {
        let _ = fs::remove_file(&part);
        return Err(e);
    }
    fs::rename(&part, output)?;

    Ok(DownloadSummary {
        output: output.to_path_buf(),
        bytes: progress.downloaded(),
        elapsed: started.elapsed(),
        resumed: false,
        ranged: false,
    })
}

async fn stream_to_file(
    mut resp: reqwest::Response,
    part: &Path,
    progress: &Progress,
) -> Result<()> {
    let mut file = File::create(part)?;
    while let Some(chunk) = resp.chunk().await? {
        file.write_all(&chunk)?;
        progress.add(chunk.len() as u64);
    }
    file.flush()?;
    Ok(())
}

// ---------------------------------------------------------------------------
// 格式化辅助
// ---------------------------------------------------------------------------

/// 把字节数格式化成可读字符串，例如 `1.5 MiB`。
pub fn human_bytes(bytes: u64) -> String {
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
        let piece_size: u64 = 100;
        let total: u64 = 250;
        let count = total.div_ceil(piece_size);
        assert_eq!(count, 3);
        assert_eq!(
            piece_bounds(0, total, piece_size),
            PieceRange { start: 0, end: 99 }
        );
        assert_eq!(
            piece_bounds(1, total, piece_size),
            PieceRange {
                start: 100,
                end: 199
            }
        );
        assert_eq!(
            piece_bounds(2, total, piece_size),
            PieceRange {
                start: 200,
                end: 249
            }
        );
    }

    #[test]
    fn piece_bounds_single_piece() {
        let r = piece_bounds(0, 10, 100);
        assert_eq!(r, PieceRange { start: 0, end: 9 });
    }

    #[test]
    fn state_roundtrip_and_validation() {
        let dir = std::env::temp_dir().join(format!("fishdown-test-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("out.bin.fishdown");

        let url = "https://example.com/out.bin";
        fs::write(
            &path,
            format!("url {url}\ntotal 250\npiece_size 100\npiece 0\npiece 2\n"),
        )
        .unwrap();

        let done = load_state(&path, url, 250, 100).unwrap();
        assert_eq!(done.len(), 2);
        assert!(done.contains(&0));
        assert!(done.contains(&2));

        // URL / 大小 / 分片大小任一不匹配都拒绝恢复
        assert!(load_state(&path, "https://other/x", 250, 100).is_none());
        assert!(load_state(&path, url, 251, 100).is_none());
        assert!(load_state(&path, url, 250, 101).is_none());

        // 残缺的尾行与越界片号被忽略
        fs::write(
            &path,
            format!("url {url}\ntotal 250\npiece_size 100\npiece 0\npiece 7\npiec"),
        )
        .unwrap();
        let done = load_state(&path, url, 250, 100).unwrap();
        assert_eq!(done.into_iter().collect::<Vec<_>>(), vec![0]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn percent_decode_basic() {
        assert_eq!(percent_decode("my%20file.zip"), "my file.zip");
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("a%2"), "a%2");
    }

    #[test]
    fn default_output_name() {
        let url = Url::parse("https://example.com/files/my%20file.zip?x=1").unwrap();
        assert_eq!(default_output_path(&url), PathBuf::from("my file.zip"));

        let url = Url::parse("https://example.com/").unwrap();
        assert_eq!(default_output_path(&url), PathBuf::from("download"));

        // 解码后的路径分隔符被替换，避免路径穿越
        let url = Url::parse("https://example.com/a%2F..%2Fb").unwrap();
        assert_eq!(default_output_path(&url), PathBuf::from("a_.._b"));
    }

    #[test]
    fn progress_metrics() {
        let p = Progress::default();
        assert_eq!(p.downloaded(), 0);
        assert_eq!(p.total(), None);
        assert_eq!(p.percent(), None);
        assert!(!p.is_complete());

        p.set_total(Some(1000));
        p.add(250);
        assert_eq!(p.total(), Some(1000));
        assert_eq!(p.percent(), Some(25.0));
        assert!(!p.is_complete());

        p.add(1000); // 超出时百分比封顶 100
        assert_eq!(p.percent(), Some(100.0));
        assert!(p.is_complete());
    }

    #[test]
    fn human_sizes() {
        assert_eq!(human_bytes(0), "0 B");
        assert_eq!(human_bytes(1023), "1023 B");
        assert_eq!(human_bytes(1024), "1.0 KiB");
        assert_eq!(human_bytes(2 * 1024 * 1024), "2.0 MiB");
    }
}
