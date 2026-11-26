# BioDownloader-Engine (`biodl-fetch`)

BioDownloader 专属独立下载与断点修复内核（独立版本号、独立仓库），基于 `curl` 多分段 Range 传输与 `ETag + BGZF / gzip / FASTQ / SRA` 结构校验，用于在 `aria2` 高速下载出现局部坏块或官方限制多线程（如 CNCB）时，进行高可靠下载或仅针对损坏区间的精确补取修复。

## 核心能力

1. **`download`**：基于原生 `curl` 的多分段 HTTP Range 并发下载，支持 `--proxy` 代理统一、`--resume` 断点续传与 `.biodl-meta.json` 分片状态持久化；不支持 Range 时自动回退单流续传。
2. **`verify`**：
   - **BGZF / BAM**：逐块解析 RFC 1952 + `BC` extra subfield（`BSIZE`），逐块校验 `CRC32`、`ISIZE` 与 28B EOF 标记，精确输出损坏块的字节区间 `[start, end]`。
   - **Gzip / FASTQ.gz**：流式解压定位坏块偏移，支持 FASTQ 四行结构校验与全文 MD5/SHA256 核验。
   - **SRA**：核验文件大小、SRA/VDB 容器头签名与可选 MD5。
3. **`repair`**：`aria2` 等高速下载完成后若校验发现局部错误，先 `HEAD` 核验强 `ETag` 与 `Accept-Ranges: bytes`，再通过 `If-Match: <ETag>` + `curl -r start-end` **仅补取损坏分段或缺失尾部**，写入前自动备份并在修复后复核全文结构与摘要。

## 用法

```bash
# 查看版本
biodl-fetch --version

# 多分段下载（支持代理）
biodl-fetch download "https://example.org/sample.fastq.gz" -o sample.fastq.gz --segments 8 --proxy http://127.0.0.1:7890 --resume

# 结构与摘要校验
biodl-fetch verify sample.bam --format bam --json

# 仅修补损坏分段（不重下整文件）
biodl-fetch repair sample.bam --url "https://example.org/sample.bam" --format bam --proxy http://127.0.0.1:7890 --json
```
