'use strict';

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const { spawn } = require('node:child_process');

const RETRYABLE_CURL_CODES = new Set([6, 7, 18, 28, 52, 56]);
const DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024;
const DEFAULT_SEGMENTS = 6;

class EngineError extends Error {
  constructor(code, message, detail = {}) {
    super(message);
    this.name = 'EngineError';
    this.code = code;
    this.detail = detail;
  }
}

function buildCurlBaseArgs(options = {}) {
  const args = [
    '--silent',
    '--show-error',
    '--globoff',
    '--no-netrc',
    '--location',
    '--proto', '=http,https',
    '--connect-timeout', String(options.connectTimeoutSec || 20),
    '--max-time', String(options.maxTimeSec || 180)
  ];
  if (options.proxy) {
    args.push('--proxy', options.proxy);
  } else if (options.noProxy) {
    args.push('--noproxy', '*');
  }
  return args;
}

function runCurl(curlBinary, args, { captureStdout = true } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(curlBinary || 'curl', args, {
      shell: false,
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe']
    });
    const stdoutChunks = [];
    const stderrChunks = [];
    child.stdout.on('data', (d) => {
      if (captureStdout) stdoutChunks.push(d);
    });
    child.stderr.on('data', (d) => stderrChunks.push(d));
    child.once('error', (err) => {
      reject(new EngineError('CURL_SPAWN_FAILED', `无法启动 curl: ${err.message}`, { cause: err.message }));
    });
    child.once('close', (code) => {
      resolve({
        code,
        stdout: Buffer.concat(stdoutChunks),
        stderr: Buffer.concat(stderrChunks).toString('utf8').trim()
      });
    });
  });
}

function parseHttpHeaders(rawHeaderText) {
  const blocks = rawHeaderText.split(/\r?\n\r?\n/).filter((b) => /^HTTP\/\d/i.test(b.trim()));
  if (blocks.length === 0) {
    throw new EngineError('HEADER_INVALID', '未收到有效的 HTTP 响应头');
  }
  const lastBlock = blocks[blocks.length - 1];
  const lines = lastBlock.split(/\r?\n/);
  const statusLine = lines.shift() || '';
  const statusMatch = /^HTTP\/\d(?:\.\d)?\s+(\d{3})/.exec(statusLine);
  if (!statusMatch) {
    throw new EngineError('HEADER_INVALID', `响应状态行无效: ${statusLine}`);
  }
  const status = Number(statusMatch[1]);
  const headers = {};
  for (const line of lines) {
    const idx = line.indexOf(':');
    if (idx <= 0) continue;
    const key = line.slice(0, idx).trim().toLowerCase();
    const val = line.slice(idx + 1).trim();
    headers[key] = val;
  }
  return { status, headers };
}

function isStrongEtag(etag) {
  return typeof etag === 'string' && /^"[^"\r\n]+"$/.test(etag.trim());
}

async function headProbe(url, options = {}) {
  const curlBin = options.curlBinary || 'curl';
  const args = [
    ...buildCurlBaseArgs(options),
    '--head',
    '--dump-header', '-',
    '--output', process.platform === 'win32' ? 'NUL' : '/dev/null',
    '--url', url
  ];
  const res = await runCurl(curlBin, args);
  if (res.code !== 0) {
    throw new EngineError('PROBE_FAILED', `HEAD 探测失败 (curl=${res.code}): ${res.stderr}`, { exitCode: res.code });
  }
  const { status, headers } = parseHttpHeaders(res.stdout.toString('latin1'));
  if (status >= 400) {
    throw new EngineError('HTTP_' + status, `源站返回 HTTP ${status}`, { status });
  }
  const contentLength = headers['content-length'] && /^\d+$/.test(headers['content-length'])
    ? Number(headers['content-length'])
    : null;
  const etag = headers.etag || null;
  const acceptRanges = (headers['accept-ranges'] || '').toLowerCase();
  return {
    status,
    size: contentLength,
    etag,
    strongEtag: isStrongEtag(etag),
    acceptRanges: acceptRanges === 'bytes',
    lastModified: headers['last-modified'] || null
  };
}

async function fetchRange(url, start, end, options = {}) {
  const curlBin = options.curlBinary || 'curl';
  const expectedLen = end - start + 1;
  const maxAttempts = options.maxAttempts || 4;
  let lastErr;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    const args = [
      ...buildCurlBaseArgs(options),
      '--include',
      '--header', `Range: bytes=${start}-${end}`,
      '--header', 'Accept-Encoding: identity'
    ];
    if (options.ifMatch) {
      args.push('--header', `If-Match: ${options.ifMatch}`);
    }
    args.push('--url', url);

    const res = await runCurl(curlBin, args);
    if (res.code !== 0 && !RETRYABLE_CURL_CODES.has(res.code)) {
      throw new EngineError('CURL_FAILED', `curl 分段失败 (code=${res.code}): ${res.stderr}`, { exitCode: res.code });
    }

    const raw = res.stdout;
    // Locate final HTTP header block before body
    let sepIdx = -1;
    let searchFrom = 0;
    while (true) {
      const next = raw.indexOf('\r\n\r\n', searchFrom);
      if (next < 0) break;
      const candidate = raw.subarray(searchFrom, next).toString('latin1');
      if (/^HTTP\/\d/i.test(candidate.trimStart())) {
        sepIdx = next;
        searchFrom = next + 4;
        // Stop once we see a non-3xx header block
        const m = /^HTTP\/\d(?:\.\d)?\s+(\d{3})/m.exec(candidate);
        if (m && Number(m[1]) < 300 || Number(m[1]) >= 400) break;
      } else {
        break;
      }
    }

    if (sepIdx < 0) {
      lastErr = new EngineError('HEADER_INVALID', `分段响应缺少 HTTP 头 (curl=${res.code})`);
      if (attempt < maxAttempts) {
        await new Promise((r) => setTimeout(r, 400 * attempt));
        continue;
      }
      throw lastErr;
    }

    const headerText = raw.subarray(0, sepIdx).toString('latin1');
    const body = raw.subarray(sepIdx + 4);
    const { status, headers } = parseHttpHeaders(headerText);

    if (status === 412) {
      throw new EngineError('SOURCE_CHANGED', '源文件 ETag 已变化 (HTTP 412 Precondition Failed)', { status });
    }
    if (status >= 400) {
      throw new EngineError('HTTP_' + status, `源站拒绝分段请求 (HTTP ${status})`, { status });
    }
    if (status !== 206) {
      throw new EngineError('RANGE_NOT_SUPPORTED', `源站未返回 206 Partial Content (HTTP ${status})`, { status });
    }
    const crMatch = /^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/i.exec(headers['content-range'] || '');
    if (!crMatch || Number(crMatch[1]) !== start || Number(crMatch[2]) !== end) {
      throw new EngineError('RANGE_INVALID', `Content-Range 不匹配请求 ${start}-${end}: ${headers['content-range'] || 'none'}`);
    }
    if (options.expectedTotalSize && crMatch[3] !== '*' && Number(crMatch[3]) !== options.expectedTotalSize) {
      throw new EngineError('SOURCE_CHANGED', '远程文件总大小已变化');
    }
    if (options.ifMatch && headers.etag && headers.etag !== options.ifMatch) {
      throw new EngineError('SOURCE_CHANGED', `分段 ETag 不一致: ${headers.etag}`);
    }
    if (body.length !== expectedLen) {
      lastErr = new EngineError('SHORT_BODY', `分段长度不足: 期望 ${expectedLen}, 实际 ${body.length}`);
      if (attempt < maxAttempts) {
        await new Promise((r) => setTimeout(r, 400 * attempt));
        continue;
      }
      throw lastErr;
    }

    return {
      bytes: body,
      etag: headers.etag || options.ifMatch || null
    };
  }
  throw lastErr || new EngineError('CURL_FAILED', '分段请求重试耗尽');
}

async function downloadSingleStream(url, outputPath, options = {}) {
  const curlBin = options.curlBinary || 'curl';
  const partPath = outputPath + '.part';
  const args = [
    ...buildCurlBaseArgs({ ...options, maxTimeSec: options.maxTimeSec || 3600 }),
    '-C', '-',
    '-o', partPath,
    '--url', url
  ];
  const res = await runCurl(curlBin, args, { captureStdout: false });
  if (res.code !== 0) {
    throw new EngineError('CURL_FAILED', `单流下载失败 (code=${res.code}): ${res.stderr}`, { exitCode: res.code });
  }
  await fsp.rename(partPath, outputPath);
  const st = await fsp.stat(outputPath);
  return {
    ok: true,
    mode: 'single-stream',
    output: outputPath,
    size: st.size
  };
}

async function downloadMultiSegment({
  url,
  output,
  segments = DEFAULT_SEGMENTS,
  chunkSize = DEFAULT_CHUNK_SIZE,
  proxy = null,
  resume = true,
  force = false,
  curlBinary = 'curl',
  onProgress = () => {}
}) {
  const outPath = path.resolve(output);
  await fsp.mkdir(path.dirname(outPath), { recursive: true });

  const probe = await headProbe(url, { proxy, curlBinary });
  if (!probe.acceptRanges || !probe.size || probe.size <= 0) {
    return downloadSingleStream(url, outPath, { proxy, curlBinary });
  }

  const totalSize = probe.size;
  const partPath = outPath + '.part';
  const metaPath = outPath + '.biodl-meta.json';
  const totalChunks = Math.ceil(totalSize / chunkSize);

  let meta = null;
  if (resume && fs.existsSync(metaPath) && fs.existsSync(partPath)) {
    try {
      meta = JSON.parse(await fsp.readFile(metaPath, 'utf8'));
      if (meta.size !== totalSize || (probe.etag && meta.etag && meta.etag !== probe.etag && !force)) {
        if (probe.etag && meta.etag && meta.etag !== probe.etag && !force) {
          throw new EngineError('SOURCE_CHANGED', '远程文件 ETag 已变化，请使用 --force 重新下载');
        }
        meta = null;
      }
    } catch (e) {
      if (e instanceof EngineError) throw e;
      meta = null;
    }
  }

  if (!meta) {
    meta = {
      url,
      etag: probe.etag,
      size: totalSize,
      chunkSize,
      completed: new Array(totalChunks).fill(false),
      updatedAt: new Date().toISOString()
    };
    const fdInit = await fsp.open(partPath, 'w');
    await fdInit.truncate(totalSize);
    await fdInit.close();
    await fsp.writeFile(metaPath, JSON.stringify(meta, null, 2));
  }

  const pendingIndices = [];
  let completedBytes = 0;
  for (let i = 0; i < totalChunks; i++) {
    const start = i * chunkSize;
    const end = Math.min(totalSize - 1, start + chunkSize - 1);
    if (meta.completed[i]) {
      completedBytes += end - start + 1;
    } else {
      pendingIndices.push(i);
    }
  }

  const fd = await fsp.open(partPath, 'r+');
  let cursor = 0;
  const workerCount = Math.max(1, Math.min(segments, pendingIndices.length || 1));

  try {
    const runWorker = async () => {
      while (true) {
        const idxPos = cursor++;
        if (idxPos >= pendingIndices.length) break;
        const chunkIndex = pendingIndices[idxPos];
        const start = chunkIndex * chunkSize;
        const end = Math.min(totalSize - 1, start + chunkSize - 1);
        const result = await fetchRange(url, start, end, {
          proxy,
          curlBinary,
          ifMatch: probe.strongEtag ? probe.etag : null,
          expectedTotalSize: totalSize
        });
        await fd.write(result.bytes, 0, result.bytes.length, start);
        meta.completed[chunkIndex] = true;
        meta.updatedAt = new Date().toISOString();
        completedBytes += result.bytes.length;
        await fsp.writeFile(metaPath, JSON.stringify(meta));
        onProgress({
          completedBytes,
          totalBytes: totalSize,
          chunkIndex,
          totalChunks
        });
      }
    };

    await Promise.all(Array.from({ length: workerCount }, () => runWorker()));
    await fd.sync();
  } finally {
    await fd.close();
  }

  await fsp.rename(partPath, outPath);
  await fsp.rm(metaPath, { force: true });

  return {
    ok: true,
    mode: 'multi-segment-curl',
    output: outPath,
    size: totalSize,
    etag: probe.etag,
    segments: workerCount,
    chunks: totalChunks
  };
}

module.exports = {
  EngineError,
  headProbe,
  fetchRange,
  downloadMultiSegment
};
