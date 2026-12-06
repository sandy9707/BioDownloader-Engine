'use strict';

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const { spawn } = require('node:child_process');

const RETRYABLE_CURL_CODES = new Set([6, 7, 18, 28, 35, 52, 55, 56, 97]);
const THROTTLE_HTTP_STATUSES = new Set([429, 502, 503, 504]);
const DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024;
const DEFAULT_SEGMENTS = 6;
const MAX_SEGMENTS = 32;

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
    '--connect-timeout', String(options.connectTimeoutSec || 15),
    '--speed-time', String(options.speedTimeSec || 30),
    '--speed-limit', String(options.speedLimitBps || 1),
    '--max-time', String(options.maxTimeSec || 180)
  ];
  if (options.http11 !== false) {
    args.push('--http1.1');
  }
  if (options.proxy) {
    args.push('--proxy', options.proxy, '--noproxy', '');
  } else if (options.noProxy) {
    args.push('--proxy', '', '--noproxy', '*');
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

function isProxyTunnelStatus(status, statusLine) {
  return status === 200 && /\bconnection established\b/i.test(statusLine || '');
}

function parseRetryAfterMs(headerVal) {
  if (!headerVal) return 0;
  const trimmed = String(headerVal).trim();
  const sec = Number(trimmed);
  if (Number.isFinite(sec) && sec > 0) return Math.min(30000, Math.round(sec * 1000));
  const at = Date.parse(trimmed);
  if (Number.isFinite(at) && at > Date.now()) return Math.min(30000, at - Date.now());
  return 0;
}

function parseHttpHeaders(rawHeaderText) {
  const blocks = rawHeaderText.split(/\r?\n\r?\n/).filter((b) => /^HTTP\/\d/i.test(b.trim()));
  if (blocks.length === 0) {
    throw new EngineError('HEADER_INVALID', '未收到有效的 HTTP 响应头');
  }
  let chosen = null;
  for (let i = blocks.length - 1; i >= 0; i--) {
    const firstLine = (blocks[i].split(/\r?\n/)[0] || '').trim();
    const m = /^HTTP\/\d(?:\.\d)?\s+(\d{3})/.exec(firstLine);
    if (!m) continue;
    const st = Number(m[1]);
    if (st >= 100 && st < 200) continue;
    if (isProxyTunnelStatus(st, firstLine)) continue;
    chosen = blocks[i];
    break;
  }
  const lastBlock = chosen || blocks[blocks.length - 1];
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
  return { status, statusLine, headers };
}

function isStrongEtag(etag) {
  return typeof etag === 'string' && /^"[^"\r\n]+"$/.test(etag.trim());
}

async function headProbe(url, options = {}) {
  const curlBin = options.curlBinary || 'curl';
  const maxAttempts = options.maxAttempts || 5;
  let lastErr;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    const args = [
      ...buildCurlBaseArgs(options),
      '--head',
      '--dump-header', '-',
      '--output', process.platform === 'win32' ? 'NUL' : '/dev/null',
      '--url', url
    ];
    const res = await runCurl(curlBin, args);
    if (res.code !== 0) {
      lastErr = new EngineError('PROBE_FAILED', `HEAD 探测失败 (curl=${res.code}): ${res.stderr}`, { exitCode: res.code });
      if (RETRYABLE_CURL_CODES.has(res.code) && attempt < maxAttempts) {
        await new Promise((r) => setTimeout(r, Math.min(5000, 500 * attempt)));
        continue;
      }
      throw lastErr;
    }
    const { status, headers } = parseHttpHeaders(res.stdout.toString('latin1'));
    if (THROTTLE_HTTP_STATUSES.has(status)) {
      lastErr = new EngineError('HTTP_' + status, `HEAD 探测遇临时错误 HTTP ${status}`, { status });
      if (attempt < maxAttempts) {
        await new Promise((r) => setTimeout(r, Math.min(8000, 600 * attempt)));
        continue;
      }
      throw lastErr;
    }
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
  throw lastErr || new EngineError('PROBE_FAILED', 'HEAD 探测重试耗尽');
}

async function fetchRange(url, start, end, options = {}) {
  const curlBin = options.curlBinary || 'curl';
  const expectedLen = end - start + 1;
  const maxAttempts = options.maxAttempts || 10;
  const assembled = Buffer.allocUnsafe(expectedLen);
  let offset = 0;
  let boundEtag = options.ifMatch || null;
  let lastErr;

  for (let attempt = 1; attempt <= maxAttempts && offset < expectedLen; attempt++) {
    const reqStart = start + offset;
    const reqExpected = end - reqStart + 1;
    const args = [
      ...buildCurlBaseArgs(options),
      '--include',
      '--header', `Range: bytes=${reqStart}-${end}`,
      '--header', 'Accept-Encoding: identity'
    ];
    if (boundEtag) {
      args.push('--header', `If-Match: ${boundEtag}`);
    }
    args.push('--url', url);

    const res = await runCurl(curlBin, args);
    if (res.code !== 0 && !RETRYABLE_CURL_CODES.has(res.code)) {
      throw new EngineError('CURL_FAILED', `curl 分段失败 (code=${res.code}): ${res.stderr}`, { exitCode: res.code });
    }

    const raw = res.stdout;
    // Locate final HTTP header block before body, skipping 1xx, 3xx, and proxy 200 Connection established
    let sepIdx = -1;
    let searchFrom = 0;
    while (true) {
      const next = raw.indexOf('\r\n\r\n', searchFrom);
      if (next < 0) break;
      const candidate = raw.subarray(searchFrom, next).toString('latin1');
      if (/^HTTP\/\d/i.test(candidate.trimStart())) {
        sepIdx = next;
        searchFrom = next + 4;
        const firstLine = (candidate.trimStart().split(/\r?\n/)[0] || '').trim();
        const m = /^HTTP\/\d(?:\.\d)?\s+(\d{3})/.exec(firstLine);
        if (m) {
          const st = Number(m[1]);
          if ((st >= 100 && st < 200) || (st >= 300 && st < 400) || isProxyTunnelStatus(st, firstLine)) {
            continue;
          }
          break;
        }
      } else {
        break;
      }
    }

    if (sepIdx < 0) {
      lastErr = new EngineError('HEADER_INVALID', `分段响应缺少 HTTP 头 (curl=${res.code})`);
      if (typeof options.onRetry === 'function') options.onRetry({ attempt, code: 'HEADER_INVALID', exitCode: res.code, throttle: false });
      if (attempt < maxAttempts) {
        await new Promise((r) => setTimeout(r, Math.min(8000, 400 * attempt)));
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
    if (THROTTLE_HTTP_STATUSES.has(status)) {
      const waitMs = Math.max(parseRetryAfterMs(headers['retry-after']), Math.min(15000, 600 * Math.pow(2, Math.min(attempt - 1, 5))));
      lastErr = new EngineError('HTTP_' + status, `源站限流或暂时过载 (HTTP ${status})`, { status, retryable: true });
      if (typeof options.onRetry === 'function') options.onRetry({ attempt, code: 'HTTP_' + status, status, throttle: true, waitMs });
      if (attempt < maxAttempts) {
        await new Promise((r) => setTimeout(r, waitMs));
        continue;
      }
      throw lastErr;
    }
    if (status >= 400) {
      throw new EngineError('HTTP_' + status, `源站拒绝分段请求 (HTTP ${status})`, { status });
    }
    if (status !== 206) {
      throw new EngineError('RANGE_NOT_SUPPORTED', `源站未返回 206 Partial Content (HTTP ${status})`, { status });
    }
    const crMatch = /^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/i.exec(headers['content-range'] || '');
    if (!crMatch || Number(crMatch[1]) !== reqStart || Number(crMatch[2]) !== end) {
      throw new EngineError('RANGE_INVALID', `Content-Range 不匹配请求 ${reqStart}-${end}: ${headers['content-range'] || 'none'}`);
    }
    if (options.expectedTotalSize && crMatch[3] !== '*' && Number(crMatch[3]) !== options.expectedTotalSize) {
      throw new EngineError('SOURCE_CHANGED', '远程文件总大小已变化');
    }
    if (boundEtag && headers.etag && headers.etag !== boundEtag) {
      throw new EngineError('SOURCE_CHANGED', `分段 ETag 不一致: ${headers.etag}`);
    }
    if (!boundEtag && isStrongEtag(headers.etag)) {
      boundEtag = headers.etag;
    }
    if (body.length > reqExpected) {
      throw new EngineError('BODY_OVERRUN', `分段响应超出请求长度: 期望 <=${reqExpected}, 实际 ${body.length}`);
    }

    // Partial-byte salvage: preserve validated 206 prefix bytes and resume only the remaining gap
    if (body.length > 0 && (body.length === reqExpected || boundEtag)) {
      body.copy(assembled, offset);
      offset += body.length;
    }
    if (offset === expectedLen) {
      return {
        bytes: assembled,
        etag: headers.etag || boundEtag || null
      };
    }

    lastErr = new EngineError('SHORT_BODY', `分段传输中断，已保全 ${offset}/${expectedLen} 字节 (curl=${res.code})`);
    if (typeof options.onRetry === 'function') {
      options.onRetry({ attempt, code: 'SHORT_BODY', exitCode: res.code, salvagedBytes: offset, throttle: false });
    }
    if (attempt < maxAttempts) {
      await new Promise((r) => setTimeout(r, Math.min(5000, 400 * attempt)));
      continue;
    }
    throw lastErr;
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
  adaptive = true,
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
  const maxAllowed = Math.max(1, Math.min(MAX_SEGMENTS, Number(segments) || DEFAULT_SEGMENTS, pendingIndices.length || 1));
  let adaptiveCeiling = maxAllowed;
  let currentLimit = adaptive ? Math.min(6, maxAllowed) : maxAllowed;
  let goodBlocks = 0;
  let stableCeilingBlocks = 0;
  let lastBackoffAt = 0;
  let peakLimit = currentLimit;
  let throttleCount = 0;
  let cursor = 0;
  let metaDirty = false;
  let metaWriteChain = Promise.resolve();
  const flushMeta = () => {
    if (!metaDirty) return metaWriteChain;
    metaDirty = false;
    const snapshot = JSON.stringify(meta);
    metaWriteChain = metaWriteChain.then(() => fsp.writeFile(metaPath, snapshot));
    return metaWriteChain;
  };

  try {
    const inFlight = new Set();
    let fatalError = null;
    const launchChunk = (chunkIndex) => {
      const start = chunkIndex * chunkSize;
      const end = Math.min(totalSize - 1, start + chunkSize - 1);
      const job = fetchRange(url, start, end, {
        proxy,
        curlBinary,
        ifMatch: probe.strongEtag ? probe.etag : null,
        expectedTotalSize: totalSize,
        onRetry: (info) => {
          if (!adaptive) return;
          const now = Date.now();
          if (info.throttle && (!lastBackoffAt || now - lastBackoffAt >= 3000)) {
            throttleCount++;
            const prev = currentLimit;
            currentLimit = Math.max(1, Math.floor(prev / 2));
            adaptiveCeiling = Math.max(2, Math.min(adaptiveCeiling, Math.max(currentLimit, Math.floor(prev * 0.75))));
            goodBlocks = 0;
            stableCeilingBlocks = 0;
            lastBackoffAt = now;
          }
        }
      }).then(async (result) => {
        await fd.write(result.bytes, 0, result.bytes.length, start);
        meta.completed[chunkIndex] = true;
        meta.updatedAt = new Date().toISOString();
        metaDirty = true;
        completedBytes += result.bytes.length;
        if (adaptive) {
          if (++goodBlocks >= 2 && currentLimit < adaptiveCeiling) {
            currentLimit = Math.min(adaptiveCeiling, currentLimit + 2);
            peakLimit = Math.max(peakLimit, currentLimit);
            goodBlocks = 0;
          } else if (currentLimit >= adaptiveCeiling && adaptiveCeiling < maxAllowed) {
            if (++stableCeilingBlocks >= 24) {
              adaptiveCeiling = Math.min(maxAllowed, adaptiveCeiling + 1);
              currentLimit = adaptiveCeiling;
              peakLimit = Math.max(peakLimit, currentLimit);
              stableCeilingBlocks = 0;
            }
          }
        }
        await flushMeta();
        onProgress({
          completedBytes,
          totalBytes: totalSize,
          chunkIndex,
          totalChunks,
          connections: currentLimit
        });
      }).catch((err) => {
        if (!fatalError) fatalError = err;
      }).finally(() => {
        inFlight.delete(job);
      });
      inFlight.add(job);
    };

    while ((cursor < pendingIndices.length && !fatalError) || inFlight.size > 0) {
      while (!fatalError && cursor < pendingIndices.length && inFlight.size < currentLimit) {
        launchChunk(pendingIndices[cursor++]);
      }
      if (inFlight.size > 0) {
        await Promise.race(inFlight);
      }
    }
    await metaWriteChain;
    if (fatalError) throw fatalError;
    await fd.sync();
  } finally {
    await fd.close();
  }

  await fsp.rename(partPath, outPath);
  await fsp.rm(metaPath, { force: true });

  return {
    ok: true,
    mode: adaptive ? 'multi-segment-curl-adaptive' : 'multi-segment-curl',
    output: outPath,
    size: totalSize,
    etag: probe.etag,
    segments: peakLimit,
    finalSegments: currentLimit,
    throttleCount,
    chunks: totalChunks
  };
}

module.exports = {
  EngineError,
  RETRYABLE_CURL_CODES,
  parseHttpHeaders,
  headProbe,
  fetchRange,
  downloadMultiSegment
};
