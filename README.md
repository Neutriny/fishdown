# fishdown —— 一个多线程下载库

`fishdown` 是一个用 Rust 写的 HTTP/HTTPS 多连接下载器，同时提供**库**和**命令行工具**两种形态。

这个仓库用于方便本人开发的程序复用多线程下载逻辑，不上传到 crates.io，通过 git 依赖直接引用。

开源许可为 [Unlicense](LICENSE)（公共领域贡献）。如果你想修改代码，请克隆到本机自行维护。

## 特性

- **多连接分片下载**：利用 HTTP Range 把文件切成小块并发下载（默认每片 2 MiB、8 个连接，最多 64 连接）
- **断点续传**：中断后重新执行同一条命令/调用即可从已完成的分片继续
- **自动退化**：服务器不支持 Range（返回 200）时自动改用单连接流式下载
- **分片级重试**：失败分片指数退避重试，并从已写入位置继续传输
- **无锁并行写**：各分片直接定位写入输出文件（Unix `write_all_at` / Windows `seek_write`）
- **实时进度**：`Arc<Progress>` 可在任意线程/任务中轮询
- **零额外依赖**：只依赖 `reqwest`（rustls-tls）和 `tokio`
- **CLI 工具**：带终端进度显示，适合直接下载文件

## 作为库使用

### 添加依赖

```toml
[dependencies]
fishdown = { git = "https://github.com/Neutriny/fishdown.git" }
```

需要 Rust 1.85+（使用 edition 2024），已在 Rust 1.101.0 上验证。

### 最简单的用法

```rust
use fishdown::{download, DownloadOptions};

#[tokio::main]
async fn main() -> fishdown::Result<()> {
    let options = DownloadOptions::new("example.zip").connections(8);
    let summary = download("https://example.com/example.zip", &options).await?;
    println!(
        "下载完成: {}（{} 字节，耗时 {:.2?}）",
        summary.output.display(),
        summary.bytes,
        summary.elapsed
    );
    Ok(())
}
```

`download()` 返回的 `DownloadTask` 是惰性的，`await` 时才真正开始；
输出路径可以写相对路径或绝对路径，父目录需已存在。

### 显示进度

`download()` 返回的 `DownloadTask` 是一个 Future，在 `await` 之前可以取出 `Arc<Progress>` 交给其他任务轮询：

```rust
use std::time::Duration;
use fishdown::{download, human_bytes, DownloadOptions};

#[tokio::main]
async fn main() -> fishdown::Result<()> {
    let options = DownloadOptions::new("example.zip");
    let task = download("https://example.com/example.zip", &options);
    let progress = task.progress();

    let watcher = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            tick.tick().await;
            match progress.total() {
                Some(total) => println!(
                    "{:5.1}%  {} / {}",
                    progress.percent().unwrap_or(0.0),
                    human_bytes(progress.downloaded()),
                    human_bytes(total),
                ),
                None => println!("已下载 {}", human_bytes(progress.downloaded())),
            }
        }
    });

    let summary = task.await?;
    watcher.abort();
    Ok(())
}
```

完整示例见 [`examples/progress.rs`](examples/progress.rs)：

```sh
cargo run --example progress -- <URL> [输出文件] [并发数]
```

### API 参考

| 项 | 说明 |
| --- | --- |
| `download(url: &str, options: &DownloadOptions) -> DownloadTask` | 创建下载任务；`await` 开始执行并返回 `Result<DownloadSummary>` |
| `DownloadTask::progress(&self) -> Arc<Progress>` | 在 `await` 前获取进度句柄 |
| `DownloadOptions::new(path)` | 创建配置，输出路径接受 `impl Into<PathBuf>` |
| `DownloadOptions::connections(u64)` | 并发连接数，默认 8，实际会被限制在 1–64 |
| `DownloadOptions::piece_size(u64)` | 分片大小（字节），默认 2 MiB |
| `DownloadOptions::max_attempts(u32)` | 每个分片的最大尝试次数（含首次），默认 5 |
| `Progress::downloaded() -> u64` | 已成功写入文件的字节数 |
| `Progress::total() -> Option<u64>` | 文件总大小；未知时为 `None`（如流式下载） |
| `Progress::percent() -> Option<f64>` | 完成百分比（0–100）；`total` 未知时为 `None` |
| `Progress::is_complete() -> bool` | 是否已全部下载完成 |
| `DownloadSummary.output: PathBuf` | 最终输出文件路径 |
| `DownloadSummary.bytes: u64` | 本次下载写入的字节数 |
| `DownloadSummary.elapsed: Duration` | 总耗时 |
| `DownloadSummary.resumed: bool` | 是否从上次中断处恢复 |
| `DownloadSummary.ranged: bool` | 是否使用了分片并发（`false` 表示单连接流式） |
| `DEFAULT_CONNECTIONS` / `MAX_CONNECTIONS` | 默认 8 / 上限 64 |
| `DEFAULT_PIECE_SIZE` | 2 MiB |
| `DEFAULT_MAX_ATTEMPTS` | 5 |
| `default_output_path(&Url) -> PathBuf` | 从 URL 推导默认文件名 |
| `human_bytes(u64) -> String` | 字节数转可读字符串（如 `1.5 MiB`） |
| `part_path(output)` / `state_path(output)` | 临时分片文件/状态文件路径（输出路径后分别加 `.part` / `.fishdown`） |

`fishdown::Result<T>` 是 `std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>` 的别名，
错误可以直接用 `?` 向上传递，或用 `match` 处理。

### 行为细节

- **探测**：先发 `Range: bytes=0-0` 请求。返回 `206` 则按 `Content-Range` 解析总大小并分片；返回 `200` 则说明服务器不支持 Range，改用单连接流式下载。空文件（`416` 且 `Content-Range: bytes */0`）会直接创建空文件。
- **重试**：每个分片独立重试，退避时间为 `500ms × 2^(n-1)`，上限 5 秒。重试时只请求该分片尚未写入的部分，不会从头重下整个分片。任一分片最终失败则所有任务中止并返回错误。
- **断点续传**：数据先写入 `<输出文件>.part`，同时在 `<输出文件>.fishdown` 中记录 URL、总大小、分片大小和已完成的分片编号（每完成一片追加一行并刷新到磁盘）。下次运行同一 URL、同一输出文件时：
  - 三行元信息与当前一致 → 复用 `.part`，跳过已完成的分片；
  - 不一致或状态文件损坏 → 丢弃旧状态，从头开始；
  - 全部完成后删除状态文件，再把 `.part` 重命名为最终文件。
- **错误与清理**：流式下载失败时会删除未完成的 `.part`；分片下载失败则保留 `.part` 和状态文件供续传。
- **进度语义**：`downloaded()` 只统计已成功落盘的数据，正在重试的未完成分片不计入；`percent()` 在总大小未知时返回 `None`。
- **连接策略**：每个 worker 使用独立的 `reqwest::Client`，避免 HTTP/2 将并发请求复用到同一条 TCP 连接上。
- **超时**：连接超时 15 秒，读超时 60 秒。
- **校验**：分片响应会检查状态码 `206`、`Content-Range` 起点是否等于请求位置、数据是否完整到达分片末尾，防止拼出错误文件。

## 作为 CLI 工具使用

### 构建与安装

```sh
# 直接安装可执行文件到 ~/.cargo/bin
cargo install --git https://github.com/Neutriny/fishdown.git

# 或者克隆后本地构建
git clone https://github.com/Neutriny/fishdown.git
cd fishdown
cargo build --release
# 产物: target/release/fishdown
```

### 用法

```
fishdown <URL> [选项]

选项:
  -o, --output <FILE>     输出文件路径（默认取 URL 最后一段）
  -c, --connections <N>   并发连接数，1-64（默认 8）
  -h, --help              显示此帮助
```

示例：

```sh
fishdown https://example.com/big-file.iso
fishdown https://example.com/big-file.iso -o ./data/big.iso -c 16
```

运行时的终端输出：

```
下载到: big-file.iso
76.4 MiB / 100.0 MiB   76.4%  12.3 MiB/s
完成: big-file.iso（100.0 MiB，多连接下载，耗时 8.2s，平均 12.2 MiB/s）
```

标准输出不是终端（如重定向到文件）时，进度会每 2 秒输出一行而不是原地刷新。

**中断后重新执行同一条命令即可断点续传**，完成行会标注“断点续传”。
如果服务器不支持 Range，会显示“单连接下载”，此时无法续传。

## 测试

```sh
cargo test
```

包含 8 个单元测试（`Content-Range` 解析、分片边界、状态文件往返与校验、URL 百分号解码、默认文件名、进度计算、字节单位格式化）和 2 个文档测试。

## 已知限制与建议

- 仅支持 `http` / `https`；不支持认证、自定义请求头、限速、代理配置。
- 断点续传只比较 URL、总大小、分片大小，**不校验 ETag / Last-Modified**：如果远端文件内容变化但大小相同，续传结果可能出错，需删除 `.part` 和 `.fishdown` 后重下。
- 服务器不支持 Range 时退化为单连接流式下载，流式下载不可续传。
- 进程被强制终止时，最多丢失当前已下载但未确认完成的分片数据（每片最多 2 MiB 需重下）。
- 并发数并非越大越好，请按服务器限流情况调整（建议 4–16）。
- 输出目录不会自动创建，请确保父目录已存在。

## 许可证

[Unlicense](LICENSE)（公共领域贡献），详见 LICENSE 文件。
