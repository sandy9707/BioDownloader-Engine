'use strict';

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const { spawn } = require('node:child_process');
const { setTimeout: delay } = require('node:timers/promises');

const PARTIAL_CODES = new Set([18, 28, 56]);
const RETRYABLE_CURL_CODES = new Set([6, 7, 18, 28, 35, 52, 55, 56, 97]);
const THROTTLE_HTTP_STATUSES = new Set([429, 502, 503, 504]);
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const SINGLE_VALUE_HEADERS = new Set(['content-range', 'content-length', 'etag', 'content-encoding', 'location']);
const UNSUPPORTED_LINK_CODES = new Set(['ENOTSUP', 'EPERM', 'ENOSYS', 'EXDEV']);

const DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024;
const DEFAULT_SEGMENTS = 6;
const MAX_SEGMENTS = 32;
const HEADER_LIMIT = 65536;
const STDERR_LIMIT = 65536;
const REDIRECT_BODY_LIMIT = 65536;
const MAX_RECLAIM_CHAIN_DEPTH = 3;

class EngineError extends Error {
  constructor(code, message, detail = {}) {
    super(message);
    this.name = 'EngineError';
    this.code = code;
    this.detail = detail;
  }
}

function isProxyTunnelStatus(status, statusLine) {
  return status === 200 && /\bconnection established\b/i.test(statusLine || '');
}

function isStrongEtag(etag) {
  return typeof etag === 'string' && /^"[^"\r\n]*"$/.test(etag.trim());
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

function parseHeaderBlock(blockText) {
  const lines = String(blockText || '').split(/\r?\n/);
  const statusLine = lines.shift() || '';
  const match = /^HTTP\/\d(?:\.\d)? (\d{3})(?: |$)/.exec(statusLine);
  if (!match) {
    throw new EngineError('HEADER_INVALID', `响应头格式无效: ${statusLine}`);
  }
  const status = Number(match[1]);
  const headers = {};
  for (const line of lines) {
    if (!line) continue;
    const colon = line.indexOf(':');
    if (colon <= 0) {
      throw new EngineError('HEADER_INVALID', '响应头格式无效');
    }
    const key = line.slice(0, colon).trim().toLowerCase();
    const val = line.slice(colon + 1).trim();
    if (headers[key] !== undefined && SINGLE_VALUE_HEADERS.has(key)) {
      throw new EngineError('HEADER_INVALID', `响应头重复: ${key}`);
    }
    headers[key] = val;
  }
  return { status, statusLine, headers };
}

function parseHttpHeaders(rawHeaderText) {
  const blocks = String(rawHeaderText || '').split(/\r?\n\r?\n/).filter((b) => /^HTTP\/\d/i.test(b.trim()));
  if (blocks.length === 0) {
    throw new EngineError('HEADER_INVALID', '未收到有效的 HTTP 响应头');
  }
  let chosen = null;
  for (let i = blocks.length - 1; i >= 0; i--) {
    const parsed = parseHeaderBlock(blocks[i].trim());
    if (parsed.status >= 100 && parsed.status < 200) continue;
    if (isProxyTunnelStatus(parsed.status, parsed.statusLine)) continue;
    chosen = parsed;
    break;
  }
  if (!chosen) {
    throw new EngineError('HEADER_INVALID', '未收到终态 HTTP 响应头');
  }
  return chosen;
}

function validateRedirectTarget(currentUrl, location) {
  if (!location) {
    throw new EngineError('REDIRECT_INVALID', '跳转过多或地址缺失');
  }
  let next;
  let cur;
  try {
    cur = new URL(currentUrl);
    next = new URL(location, currentUrl);
  } catch {
    throw new EngineError('REDIRECT_INVALID', '跳转地址无效');
  }
  if (
    !['http:', 'https:'].includes(next.protocol) ||
    next.username ||
    next.password ||
    (cur.protocol === 'https:' && next.protocol !== 'https:')
  ) {
    throw new EngineError('TLS_DOWNGRADE', '拒绝不安全跳转');
  }
  return next.href;
}

async function abortableDelay(ms, signal) {
  if (signal?.aborted) {
    throw new EngineError('PAUSED', '已暂停');
  }
  if (ms <= 0) return;
  try {
    await delay(ms, undefined, signal ? { signal } : undefined);
  } catch (err) {
    if (signal?.aborted || err?.name === 'AbortError') {
      throw new EngineError('PAUSED', '已暂停');
    }
    throw err;
  }
  if (signal?.aborted) {
    throw new EngineError('PAUSED', '已暂停');
  }
}

async function writeAll(fd, buf, position, writeFn = null) {
  let offset = 0;
  const doWrite = writeFn || ((handle, b, o, l, p) => handle.write(b, o, l, p));
  while (offset < buf.length) {
    const res = await doWrite(fd, buf, offset, buf.length - offset, position + offset);
    const written = res && typeof res.bytesWritten === 'number' ? res.bytesWritten : 0;
    if (written <= 0) {
      throw new EngineError('WRITE_FAILED', '磁盘写入无进展，已停止提交');
    }
    offset += written;
  }
}

function buildCurlArgs(url, options = {}) {
  const timeoutMs = Number.isFinite(options.timeoutMs) && options.timeoutMs > 0
    ? options.timeoutMs
    : (options.maxTimeSec ? options.maxTimeSec * 1000 : 180000);
  const connectTimeoutMs = Number.isFinite(options.connectTimeoutMs) && options.connectTimeoutMs > 0
    ? options.connectTimeoutMs
    : (options.connectTimeoutSec ? options.connectTimeoutSec * 1000 : Math.min(timeoutMs, 30000));
  const proto = (() => {
    try { return new URL(url).protocol; } catch { return ''; }
  })();
  const args = [
    '-q',
    '--silent',
    '--show-error',
    '--globoff',
    '--no-netrc'
  ];
  if (options.http11 !== false) {
    args.push('--http1.1');
  }
  if (options.ipv4Only) {
    args.push('-4');
  }
  if (options.caCertificate) {
    args.push('--cacert', String(options.caCertificate));
  }
  if (options.proxy && typeof options.proxy === 'string') {
    args.push('--proxy', options.proxy, '--noproxy', '');
  } else {
    args.push('--proxy', '', '--noproxy', '*');
  }
  args.push('--proto', '=http,https');
  if (proto === 'https:') {
    args.push('--proto-redir', '=https');
  }
  args.push(
    '--speed-time', String(options.speedTimeSec || 30),
    '--speed-limit', String(options.speedLimitBps || 1),
    '--max-time', String(timeoutMs / 1000),
    '--connect-timeout', String(Math.min(timeoutMs, connectTimeoutMs) / 1000)
  );
  if (options.extraArgs && options.extraArgs.length > 0) {
    args.push(...options.extraArgs);
  }
  args.push('--url', url);
  return args;
}

function spawnCurlStream(curlBinary, args, {
  signal = null,
  onHeaders = null,
  onBodyChunk = null,
  onChildEvent = null
} = {}) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new EngineError('PAUSED', '已暂停'));
      return;
    }
    const child = spawn(curlBinary || 'curl', args, {
      shell: false,
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe']
    });
    let headerBuf = Buffer.alloc(0);
    let headerBytes = 0;
    let parsedHeader = null;
    let redirectBodyBytes = 0;
    let stderrBytes = 0;
    const stderrChunks = [];
    let error = null;
    let spawnError = null;
    let abortedBySignal = false;
    let stoppedEarly = false;
    let killTimer = null;
    let settled = false;

    const killChild = () => {
      try { child.kill(); } catch (_) {}
      if (!killTimer) {
        killTimer = setTimeout(() => {
          try { child.kill('SIGKILL'); } catch (_) {}
        }, 1000);
        killTimer.unref();
      }
    };
    const fail = (err) => {
      if (!error) error = err;
      killChild();
    };
    const stopEarly = () => {
      stoppedEarly = true;
      killChild();
    };
    const onAbort = () => {
      abortedBySignal = true;
      killChild();
    };
    if (signal) {
      signal.addEventListener('abort', onAbort, { once: true });
    }
    if (typeof onChildEvent === 'function') {
      try { onChildEvent({ phase: 'spawned', pid: child.pid }); } catch (_) {}
    }

    child.once('error', (err) => {
      spawnError = err;
    });

    child.stderr.on('data', (chunk) => {
      stderrBytes += chunk.length;
      if (stderrBytes > STDERR_LIMIT) {
        fail(new EngineError('CURL_STDERR_LIMIT', 'curl 错误输出超出预算'));
        return;
      }
      stderrChunks.push(chunk);
    });

    child.stdout.on('data', (chunk) => {
      if (error || abortedBySignal || stoppedEarly) return;
      try {
        if (!parsedHeader) {
          headerBuf = Buffer.concat([headerBuf, chunk]);
          let boundary;
          while ((boundary = headerBuf.indexOf('\r\n\r\n')) >= 0) {
            headerBytes += boundary + 4;
            if (headerBytes > HEADER_LIMIT) {
              throw new EngineError('HEADER_LIMIT', '响应头超出预算');
            }
            const blockText = headerBuf.subarray(0, boundary).toString('latin1');
            const parsed = parseHeaderBlock(blockText);
            headerBuf = headerBuf.subarray(boundary + 4);
            if (parsed.status >= 100 && parsed.status < 200) continue;
            if (isProxyTunnelStatus(parsed.status, parsed.statusLine)) continue;
            parsedHeader = parsed;
            if (typeof onHeaders === 'function') {
              const action = onHeaders(parsedHeader, { stopEarly, fail });
              if (stoppedEarly || error) return;
              if (action === 'stop') {
                stopEarly();
                return;
              }
            }
            chunk = headerBuf;
            headerBuf = null;
            break;
          }
          if (!parsedHeader) {
            if (headerBuf.length > HEADER_LIMIT) {
              throw new EngineError('HEADER_LIMIT', '响应头超出预算');
            }
            return;
          }
        }
        if (REDIRECT_STATUSES.has(parsedHeader.status)) {
          redirectBodyBytes += chunk.length;
          if (redirectBodyBytes > REDIRECT_BODY_LIMIT) {
            throw new EngineError('BODY_OVERRUN', '跳转正文超出预算');
          }
          return;
        }
        if (chunk.length > 0 && typeof onBodyChunk === 'function') {
          onBodyChunk(chunk, { child, stopEarly, fail });
        }
      } catch (err) {
        fail(err);
      }
    });

    child.once('close', (code, sig) => {
      if (settled) return;
      settled = true;
      clearTimeout(killTimer);
      if (signal) {
        signal.removeEventListener('abort', onAbort);
      }
      if (typeof onChildEvent === 'function') {
        try { onChildEvent({ phase: 'closed', pid: child.pid, exitCode: code, signal: sig }); } catch (_) {}
      }
      const stderrText = Buffer.concat(stderrChunks).toString('utf8').trim();
      if (spawnError) {
        reject(new EngineError('CURL_START', `无法启动指定 curl: ${spawnError.message}`, { cause: spawnError }));
        return;
      }
      if (error) {
        reject(error);
        return;
      }
      if (abortedBySignal || signal?.aborted) {
        reject(new EngineError('PAUSED', '已暂停'));
        return;
      }
      resolve({
        code,
        signal: sig,
        header: parsedHeader,
        stderr: stderrText,
        stoppedEarly
      });
    });
  });
}

function validateRangeHeaders(parsed, start, end, {
  boundMeta = null,
  expectedTotalSize = null,
  requireStrongEtag = false,
  strictRange = false,
  strictTotalSize = true
} = {}) {
  const { status, headers } = parsed;
  if (status === 412) {
    throw new EngineError('SOURCE_CHANGED', '源文件版本已变化 (HTTP 412)', { status });
  }
  if (status === 429 || status >= 500) {
    const retryAfter = headers['retry-after'] || null;
    throw new EngineError('HTTP_' + status, `源站暂时限流或过载（HTTP ${status}）`, {
      retryable: true,
      status,
      retryAfter,
      retryAfterMs: parseRetryAfterMs(retryAfter)
    });
  }
  if (status >= 400) {
    throw new EngineError('HTTP_' + status, `源站拒绝下载（HTTP ${status}）`, {
      status,
      retryAfter: headers['retry-after'] || null
    });
  }
  if (status !== 206) {
    if (status === 200 && !strictRange) {
      throw new EngineError('RANGE_NOT_SUPPORTED', `源站未返回 206 Partial Content (HTTP ${status})`, { status });
    }
    throw new EngineError('RANGE_INVALID', '源站未返回请求的精确分段', { status });
  }
  const crMatch = /^bytes (\d+)-(\d+)\/(\d+|\*)$/i.exec(headers['content-range'] || '');
  if (!crMatch) {
    throw new EngineError('RANGE_INVALID', '源站未返回有效的 Content-Range');
  }
  const rStart = Number(crMatch[1]);
  const rEnd = Number(crMatch[2]);
  const rawTotal = crMatch[3];
  if (rawTotal === '*' && (strictTotalSize || expectedTotalSize != null || boundMeta?.size != null)) {
    throw new EngineError('RANGE_INVALID', '源站未返回文件总大小');
  }
  const total = rawTotal === '*' ? null : Number(rawTotal);
  const expectedSize = boundMeta?.size ?? expectedTotalSize;
  if (
    rStart !== start ||
    rEnd !== end ||
    (total !== null && (!Number.isSafeInteger(total) || total <= end)) ||
    (expectedSize != null && total !== expectedSize)
  ) {
    throw new EngineError('RANGE_INVALID', '源站未返回请求的精确分段');
  }
  if (headers['content-encoding'] && headers['content-encoding'] !== 'identity') {
    throw new EngineError('ENCODING_CHANGED', '服务器改变了内容编码');
  }
  const expectedLen = end - start + 1;
  if (headers['content-length'] !== undefined && (!/^\d+$/.test(headers['content-length']) || Number(headers['content-length']) !== expectedLen)) {
    throw new EngineError('LENGTH_INVALID', '分段响应长度不一致');
  }
  const etag = headers.etag || null;
  if (requireStrongEtag && !isStrongEtag(etag)) {
    throw new EngineError('VALIDATOR_REQUIRED', '源站缺少强 ETag');
  }
  if (boundMeta?.etag) {
    if (requireStrongEtag && etag !== boundMeta.etag) {
      throw new EngineError('SOURCE_CHANGED', '源文件 ETag 已变化');
    }
    if (!requireStrongEtag && etag && etag !== boundMeta.etag) {
      throw new EngineError('SOURCE_CHANGED', '源文件 ETag 已变化');
    }
  }
  const resolvedEtag = etag || boundMeta?.etag || null;
  return { size: total, etag: resolvedEtag };
}

async function requestRangeOnce(url, start, end, options = {}) {
  const reqExpected = end - start + 1;
  const boundMeta = options.boundMeta || null;
  const extraArgs = [
    '--include',
    '--header', `Range: bytes=${start}-${end}`,
    '--header', 'Accept-Encoding: identity'
  ];
  if (boundMeta?.etag && isStrongEtag(boundMeta.etag)) {
    extraArgs.push('--header', `If-Match: ${boundMeta.etag}`);
  }
  const args = buildCurlArgs(url, { ...options, extraArgs });
  const chunks = [];
  let received = 0;
  let validatedMeta = null;

  const res = await spawnCurlStream(options.curlBinary || 'curl', args, {
    signal: options.signal || null,
    onChildEvent: options.onChildEvent || null,
    onHeaders: (parsed) => {
      if (REDIRECT_STATUSES.has(parsed.status)) {
        return;
      }
      validatedMeta = validateRangeHeaders(parsed, start, end, {
        boundMeta,
        expectedTotalSize: options.expectedTotalSize ?? null,
        requireStrongEtag: Boolean(options.requireStrongEtag),
        strictRange: Boolean(options.strictRange),
        strictTotalSize: options.strictTotalSize !== false
      });
    },
    onBodyChunk: (chunk) => {
      if (received + chunk.length > reqExpected) {
        throw new EngineError('BODY_OVERRUN', '分段响应超出请求范围');
      }
      chunks.push(chunk);
      received += chunk.length;
      if (typeof options.onChunk === 'function') {
        options.onChunk(chunk.length, received);
      }
    }
  });

  if (!res.header) {
    throw new EngineError('CURL_FAILED', 'curl 未返回有效响应头', {
      exitCode: res.code,
      stderr: res.stderr,
      retryableNetwork: RETRYABLE_CURL_CODES.has(res.code)
    });
  }
  if (REDIRECT_STATUSES.has(res.header.status)) {
    if (res.code !== 0) {
      throw new EngineError('CURL_FAILED', 'curl 跳转响应未完成', { exitCode: res.code, stderr: res.stderr });
    }
    return { redirect: res.header.headers.location || '' };
  }
  if (res.code !== 0 && !PARTIAL_CODES.has(res.code)) {
    throw new EngineError('CURL_FAILED', `curl 分段请求失败 (code=${res.code})`, {
      exitCode: res.code,
      stderr: res.stderr
    });
  }
  if (res.code === 0 && received !== reqExpected) {
    throw new EngineError('SHORT_BODY', '分段响应提前结束', { received, expected: reqExpected });
  }
  return {
    bytes: Buffer.concat(chunks, received),
    meta: validatedMeta,
    partial: res.code !== 0,
    exitCode: res.code
  };
}

async function fetchRange(url, start, end, options = {}) {
  const expectedLen = end - start + 1;
  const assembled = Buffer.allocUnsafe(expectedLen);
  const maxAttempts = Number.isInteger(options.maxAttempts) && options.maxAttempts > 0 ? options.maxAttempts : 10;
  const maxRedirects = Number.isInteger(options.maxRedirects) ? options.maxRedirects : 5;
  const retryThrottle = options.retryThrottle !== false;
  const retryBaseMs = Number.isFinite(options.retryBaseMs) && options.retryBaseMs > 0 ? options.retryBaseMs : 400;
  const retryMaxMs = Number.isFinite(options.retryMaxMs) && options.retryMaxMs > 0 ? options.retryMaxMs : 15000;
  const retryBudget = options.retryBudget || null;
  const signal = options.signal || null;

  let boundMeta = null;
  if (options.ifMatch || options.expectedTotalSize != null) {
    boundMeta = {
      etag: options.ifMatch || null,
      size: options.expectedTotalSize ?? null
    };
  }

  let currentUrl = url;
  let offset = 0;
  let redirects = 0;
  let attempts = 0;

  while (offset < expectedLen) {
    if (signal?.aborted) {
      throw new EngineError('PAUSED', '已暂停');
    }
    let attemptTimeoutMs = options.timeoutMs;
    if (retryBudget && Number.isFinite(retryBudget.limitMs)) {
      const remaining = retryBudget.limitMs - (retryBudget.spentMs || 0);
      if (remaining <= 0 || ++attempts > maxAttempts) {
        throw new EngineError('NETWORK_WAIT', 'curl 请求预算已耗尽，已提交断点保留', { resumable: true });
      }
      attemptTimeoutMs = Number.isFinite(options.timeoutMs) ? Math.min(remaining, options.timeoutMs) : remaining;
    } else if (++attempts > maxAttempts) {
      throw new EngineError('NETWORK_WAIT', 'curl 请求次数已耗尽，已提交断点保留', { resumable: true });
    }

    const attemptStarted = Date.now();
    let result;
    let requestErr = null;
    // Scope onActiveChange strictly to the live curl request (never during backoff sleep: P2-2).
    if (typeof options.onActiveChange === 'function') options.onActiveChange(1);
    try {
      result = await requestRangeOnce(currentUrl, start + offset, end, {
        ...options,
        timeoutMs: attemptTimeoutMs,
        boundMeta,
        onChunk: (delta, reqReceived) => {
          if (typeof options.onChunk === 'function') {
            options.onChunk(delta, offset + reqReceived);
          }
        }
      });
    } catch (err) {
      requestErr = err;
    } finally {
      if (typeof options.onActiveChange === 'function') options.onActiveChange(-1);
    }

    if (requestErr) {
      const err = requestErr;
      if (signal?.aborted || err?.code === 'PAUSED') {
        throw new EngineError('PAUSED', '已暂停');
      }
      if (err instanceof EngineError && err.detail?.retryable && THROTTLE_HTTP_STATUSES.has(err.detail.status)) {
        if (!retryThrottle) {
          throw err;
        }
        const elapsedMs = Math.max(1, Date.now() - attemptStarted);
        if (retryBudget) retryBudget.spentMs = (retryBudget.spentMs || 0) + elapsedMs;
        if (attempts >= maxAttempts) throw err;
        const expBackoff = Math.min(retryMaxMs, Math.max(600, retryBaseMs) * Math.pow(2, Math.min(attempts - 1, 5)));
        let waitMs = Math.max(err.detail.retryAfterMs || 0, expBackoff);
        if (retryBudget && Number.isFinite(retryBudget.limitMs)) {
          const left = retryBudget.limitMs - (retryBudget.spentMs || 0);
          if (left <= 0) throw new EngineError('NETWORK_WAIT', 'curl 请求预算已耗尽，已提交断点保留', { resumable: true });
          waitMs = Math.min(waitMs, left);
          retryBudget.spentMs += waitMs;
        }
        if (typeof options.onRetry === 'function') {
          options.onRetry({
            attempt: attempts,
            code: err.code,
            status: err.detail.status,
            throttle: true,
            waitMs,
            receivedBytes: offset,
            missingStart: start + offset,
            salvagedBytes: offset
          });
        }
        await abortableDelay(waitMs, signal);
        continue;
      }
      if (err instanceof EngineError && err.detail?.retryableNetwork) {
        result = {
          bytes: Buffer.alloc(0),
          meta: boundMeta,
          partial: true,
          exitCode: err.detail.exitCode,
          preheaderFailure: true
        };
      } else {
        throw err;
      }
    }

    if (result.redirect !== undefined) {
      attempts--; // redirects bounded separately by maxRedirects
      if (++redirects > maxRedirects) {
        throw new EngineError('REDIRECT_INVALID', '跳转过多或地址缺失');
      }
      currentUrl = validateRedirectTarget(currentUrl, result.redirect);
      continue;
    }

    if (result.meta) {
      if (!boundMeta) {
        boundMeta = { size: result.meta.size, etag: result.meta.etag };
      } else {
        if (boundMeta.size == null && result.meta.size != null) boundMeta.size = result.meta.size;
        if (!boundMeta.etag && result.meta.etag) boundMeta.etag = result.meta.etag;
      }
    }

    const canSalvage = result.bytes.length > 0 && (
      result.bytes.length === (end - (start + offset) + 1) ||
      Boolean(boundMeta?.etag && isStrongEtag(boundMeta.etag))
    );
    if (canSalvage) {
      result.bytes.copy(assembled, offset);
      offset += result.bytes.length;
    }

    if (result.partial && retryBudget) {
      retryBudget.spentMs = (retryBudget.spentMs || 0) + Math.max(1, Date.now() - attemptStarted);
    }

    if (offset === expectedLen) {
      const finalMeta = {
        size: boundMeta?.size ?? result.meta?.size ?? null,
        etag: boundMeta?.etag ?? result.meta?.etag ?? null
      };
      return {
        bytes: assembled,
        etag: finalMeta.etag,
        size: finalMeta.size,
        meta: finalMeta
      };
    }

    const retryCode = result.preheaderFailure ? 'CURL_NETWORK' : 'CURL_PARTIAL';
    const rawWait = Math.min(retryMaxMs, retryBaseMs * Math.pow(2, Math.min(attempts - 1, 8)));
    let waitMs = rawWait;
    if (retryBudget && Number.isFinite(retryBudget.limitMs)) {
      const left = retryBudget.limitMs - (retryBudget.spentMs || 0);
      if (left <= 0 || attempts >= maxAttempts) {
        throw new EngineError('NETWORK_WAIT', 'curl 请求预算已耗尽，已提交断点保留', { resumable: true });
      }
      waitMs = Math.min(rawWait, Math.max(1, left));
      retryBudget.spentMs = (retryBudget.spentMs || 0) + waitMs;
    } else if (attempts >= maxAttempts) {
      throw new EngineError('NETWORK_WAIT', 'curl 请求次数已耗尽，已提交断点保留', { resumable: true });
    }

    if (typeof options.onRetry === 'function') {
      options.onRetry({
        attempt: attempts,
        code: retryCode,
        exitCode: result.exitCode,
        receivedBytes: offset,
        missingStart: start + offset,
        salvagedBytes: offset,
        throttle: false,
        waitMs
      });
    }
    await abortableDelay(waitMs, signal);
  }

  throw new EngineError('CURL_FAILED', '分段请求重试耗尽');
}

async function probeOnce(url, { method = 'HEAD', rangeZero = false, ...options } = {}) {
  let currentUrl = url;
  const maxRedirects = Number.isInteger(options.maxRedirects) ? options.maxRedirects : 5;
  for (let redirects = 0; ; redirects++) {
    const extraArgs = method === 'HEAD'
      ? ['--head']
      : [
          '--include',
          '--header', 'Range: bytes=0-0',
          '--header', 'Accept-Encoding: identity',
          '--max-filesize', '65536'
        ];
    const args = buildCurlArgs(currentUrl, { ...options, extraArgs });
    let capturedHeader = null;
    const res = await spawnCurlStream(options.curlBinary || 'curl', args, {
      signal: options.signal || null,
      onChildEvent: options.onChildEvent || null,
      onHeaders: (parsed, { stopEarly }) => {
        capturedHeader = parsed;
        if (!REDIRECT_STATUSES.has(parsed.status) && rangeZero) {
          stopEarly();
          return 'stop';
        }
      }
    });
    const header = res.header || capturedHeader;
    if (!header) {
      throw new EngineError('PROBE_FAILED', `探测失败 (curl=${res.code}): ${res.stderr}`, {
        exitCode: res.code,
        retryableNetwork: RETRYABLE_CURL_CODES.has(res.code)
      });
    }
    if (REDIRECT_STATUSES.has(header.status)) {
      if (redirects >= maxRedirects) {
        throw new EngineError('REDIRECT_INVALID', '跳转过多或地址缺失');
      }
      currentUrl = validateRedirectTarget(currentUrl, header.headers.location || '');
      continue;
    }
    if (!res.stoppedEarly && res.code !== 0 && res.code !== 63) {
      throw new EngineError('PROBE_FAILED', `探测失败 (curl=${res.code}): ${res.stderr}`, {
        exitCode: res.code,
        retryableNetwork: RETRYABLE_CURL_CODES.has(res.code)
      });
    }
    return { status: header.status, headers: header.headers, finalUrl: currentUrl };
  }
}

async function runProbeWithRetry(url, probeOpts) {
  const maxAttempts = probeOpts.maxAttempts || 5;
  const signal = probeOpts.signal || null;
  let lastErr;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    if (signal?.aborted) throw new EngineError('PAUSED', '已暂停');
    try {
      const res = await probeOnce(url, probeOpts);
      if (THROTTLE_HTTP_STATUSES.has(res.status)) {
        lastErr = new EngineError('HTTP_' + res.status, `探测遇临时错误 HTTP ${res.status}`, {
          status: res.status,
          retryable: true,
          retryAfterMs: parseRetryAfterMs(res.headers['retry-after'])
        });
        if (attempt < maxAttempts) {
          const waitMs = Math.max(lastErr.detail.retryAfterMs || 0, Math.min(8000, 500 * attempt));
          await abortableDelay(waitMs, signal);
          continue;
        }
        throw lastErr;
      }
      return res;
    } catch (err) {
      if (signal?.aborted || err?.code === 'PAUSED') throw new EngineError('PAUSED', '已暂停');
      lastErr = err;
      if (err instanceof EngineError && err.detail?.retryableNetwork && attempt < maxAttempts) {
        await abortableDelay(Math.min(5000, 400 * attempt), signal);
        continue;
      }
      throw err;
    }
  }
  throw lastErr || new EngineError('PROBE_FAILED', '探测重试耗尽');
}

async function headProbe(url, options = {}) {
  const headRes = await runProbeWithRetry(url, { ...options, method: 'HEAD', rangeZero: false });
  const h = headRes.headers;
  const headSize = h['content-length'] && /^\d+$/.test(h['content-length']) ? Number(h['content-length']) : null;
  const headEtag = h.etag || null;
  const headAcceptRanges = (h['accept-ranges'] || '').toLowerCase();

  if (headRes.status >= 200 && headRes.status < 300 && headSize !== null && Number.isSafeInteger(headSize) && (headAcceptRanges === 'bytes' || headAcceptRanges === 'none')) {
    return {
      status: headRes.status,
      size: headSize,
      etag: headEtag,
      strongEtag: isStrongEtag(headEtag),
      acceptRanges: headAcceptRanges === 'bytes',
      lastModified: h['last-modified'] || null,
      finalUrl: headRes.finalUrl
    };
  }

  const shouldFallback = (headRes.status >= 200 && headRes.status < 300) || [403, 405, 501].includes(headRes.status);
  if (!shouldFallback) {
    throw new EngineError('HTTP_' + headRes.status, `源站返回 HTTP ${headRes.status}`, { status: headRes.status });
  }

  const rangeRes = await runProbeWithRetry(headRes.finalUrl || url, { ...options, method: 'GET', rangeZero: true });
  const rh = rangeRes.headers;
  const etag = rh.etag || headEtag || null;
  const lastModified = rh['last-modified'] || h['last-modified'] || null;

  if (rangeRes.status === 206) {
    // P1-6: 206 bytes 0-0/<total> MUST have safe integer total > 0 (end = 0)!
    const cr = /^bytes\s+0-0\/(\d+)$/i.exec(rh['content-range'] || '');
    const total = cr ? Number(cr[1]) : null;
    if (total === null || !Number.isSafeInteger(total) || total <= 0) {
      throw new EngineError('RANGE_INVALID', `探测 206 Content-Range 无效: ${rh['content-range'] || 'none'}`, { status: 206 });
    }
    return {
      status: 206,
      size: total,
      etag,
      strongEtag: isStrongEtag(etag),
      acceptRanges: true,
      lastModified,
      finalUrl: rangeRes.finalUrl
    };
  }

  if (rangeRes.status === 416) {
    const crEmpty = /^bytes\s+\*\/0$/i.exec(rh['content-range'] || '');
    if (crEmpty) {
      return {
        status: 416,
        size: 0,
        etag,
        strongEtag: isStrongEtag(etag),
        acceptRanges: false,
        lastModified,
        finalUrl: rangeRes.finalUrl
      };
    }
    throw new EngineError('HTTP_416', '源站返回 HTTP 416', { status: 416 });
  }

  if (rangeRes.status === 200) {
    // P1-6: On 200 without Content-Length, MUST return size: null (never inherit HEAD's size!).
    const len = rh['content-length'] && /^\d+$/.test(rh['content-length']) ? Number(rh['content-length']) : null;
    const validLen = len !== null && Number.isSafeInteger(len) ? len : null;
    return {
      status: 200,
      size: validLen,
      etag,
      strongEtag: isStrongEtag(etag),
      acceptRanges: false,
      lastModified,
      finalUrl: rangeRes.finalUrl
    };
  }

  throw new EngineError('HTTP_' + rangeRes.status, `源站返回 HTTP ${rangeRes.status}`, { status: rangeRes.status });
}

// =============================================================================
// Atomic exclusive lock & crash-recoverable chained reclaim guards (R6 P1-1 / P2-1)
// =============================================================================

function defaultIsPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    if (err && err.code === 'ESRCH') return false;
    if (err && err.code === 'EPERM') return true;
    return null;
  }
}

async function writeFileAtomic(filePath, content) {
  const tmpPath = `${filePath}.tmp.${crypto.randomUUID()}`;
  let fh;
  try {
    fh = await fsp.open(tmpPath, 'wx');
    await fh.writeFile(content, 'utf8');
    await fh.sync();
  } finally {
    if (fh) await fh.close();
  }
  await fsp.rename(tmpPath, filePath);
}

async function atomicExclusiveCreate(targetPath, payloadObj, deps = {}) {
  const open = deps.open || fsp.open;
  const link = deps.link || fsp.link;
  const unlink = deps.unlink || fsp.unlink;
  const tmpPath = `${targetPath}.tmp.${crypto.randomUUID()}`;
  const content = JSON.stringify(payloadObj);
  let fh;
  try {
    fh = await open(tmpPath, 'wx');
    await fh.writeFile(content, 'utf8');
    await fh.sync();
  } finally {
    if (fh) await fh.close();
  }
  try {
    await link(tmpPath, targetPath);
  } catch (err) {
    if (err && UNSUPPORTED_LINK_CODES.has(err.code)) {
      throw new EngineError('FILESYSTEM_UNSUPPORTED', '目标文件系统不支持原子排他锁发布', {
        fsCode: err.code,
        cause: err.message
      });
    }
    throw err;
  } finally {
    await unlink(tmpPath).catch(() => {});
  }
}

async function readJsonFileSafe(filePath, deps = {}) {
  const readFile = deps.readFile || fsp.readFile;
  try {
    const raw = await readFile(filePath, 'utf8');
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === 'object' ? parsed : null;
  } catch {
    return null;
  }
}

async function acquireFileLock(outPath, deps = {}) {
  const lockPath = outPath + '.biodl-lock';
  const unlink = deps.unlink || fsp.unlink;
  const hostname = typeof deps.hostname === 'function' ? deps.hostname() : (deps.hostname || os.hostname());
  const isPidAlive = deps.isPidAlive || defaultIsPidAlive;
  const pid = deps.pid || process.pid;
  const heartbeatIntervalMs = Number.isInteger(deps.heartbeatIntervalMs) && deps.heartbeatIntervalMs > 0
    ? deps.heartbeatIntervalMs
    : 30000;

  const makePayload = (extra = {}) => {
    const now = new Date().toISOString();
    return {
      token: crypto.randomUUID(),
      pid,
      host: hostname,
      createdAt: now,
      updatedAt: now,
      ...extra
    };
  };

  const lockPayload = makePayload();

  const startHandle = (payload) => {
    let released = false;
    let heartbeatChain = Promise.resolve();
    // P2-1: Atomically refresh updatedAt in lock JSON while verifying token ownership.
    const refreshHeartbeat = () => {
      if (released) return;
      heartbeatChain = heartbeatChain.then(async () => {
        if (released) return;
        const cur = await readJsonFileSafe(lockPath, deps);
        if (!cur || cur.token !== payload.token) return;
        const nextPayload = { ...payload, updatedAt: new Date().toISOString() };
        await writeFileAtomic(lockPath, JSON.stringify(nextPayload));
      }).catch(() => {});
    };
    const timer = setInterval(refreshHeartbeat, heartbeatIntervalMs);
    timer.unref();
    return {
      lockPath,
      token: payload.token,
      async release() {
        if (released) return;
        released = true;
        clearInterval(timer);
        await heartbeatChain.catch(() => {});
        const cur = await readJsonFileSafe(lockPath, deps);
        if (cur && cur.token === payload.token) {
          await unlink(lockPath).catch(() => {});
        }
      }
    };
  };

  try {
    await atomicExclusiveCreate(lockPath, lockPayload, deps);
    return startHandle(lockPayload);
  } catch (err) {
    if (!err || err.code !== 'EEXIST') throw err;
  }

  // Lock already exists — inspect ownership; NEVER reclaim purely by age!
  const existing = await readJsonFileSafe(lockPath, deps);
  if (!existing || typeof existing.token !== 'string' || !existing.token || existing.host !== hostname) {
    throw new EngineError('LOCK_BUSY', '目标文件正被其他任务占用或锁归属无法确认', { lockPath });
  }
  const alive = isPidAlive(existing.pid);
  if (alive !== false) {
    throw new EngineError('LOCK_BUSY', `目标文件正被进程 PID=${existing.pid} 占用`, { lockPath, ownerPid: existing.pid });
  }

  // Dead local PID confirmed — acquire chained token-keyed reclaim guard via atomicExclusiveCreate.
  const deadToken = existing.token;
  const guardChain = [];
  let guardPath = `${lockPath}.reclaim.${deadToken}`;
  let ourGuardPath = null;
  let ourGuardToken = null;

  for (let depth = 1; depth <= MAX_RECLAIM_CHAIN_DEPTH; depth++) {
    const guardPayload = makePayload({ targetToken: deadToken, depth });
    try {
      await atomicExclusiveCreate(guardPath, guardPayload, deps);
      ourGuardPath = guardPath;
      ourGuardToken = guardPayload.token;
      guardChain.push({ path: guardPath, token: guardPayload.token, ownedByUs: true });
      break;
    } catch (err) {
      if (!err || err.code !== 'EEXIST') throw err;
      const existingGuard = await readJsonFileSafe(guardPath, deps);
      const guardValid = Boolean(existingGuard && typeof existingGuard.token === 'string' && existingGuard.token && existingGuard.host === hostname);
      const guardAlive = guardValid ? isPidAlive(existingGuard.pid) : null;
      // P2-1: At max chain depth, ONLY return LOCK_BUSY if guard is confirmed alive;
      // if dead or corrupt/unreadable at depth 3 -> explicitly return LOCK_ORPHAN!
      if (depth === MAX_RECLAIM_CHAIN_DEPTH) {
        if (guardAlive === true) {
          throw new EngineError('LOCK_BUSY', `目标文件锁正由 PID=${existingGuard.pid} 回收中`, { lockPath, guardPath });
        }
        throw new EngineError('LOCK_ORPHAN', `回收守卫链已达最大深度，请人工核查残留锁文件: ${guardPath}`, {
          lockPath,
          guardPath
        });
      }
      if (!guardValid) {
        throw new EngineError('LOCK_BUSY', '目标文件锁正在被其他进程回收', { lockPath, guardPath });
      }
      if (guardAlive !== false) {
        throw new EngineError('LOCK_BUSY', `目标文件锁正由 PID=${existingGuard.pid} 回收中`, { lockPath, guardPath });
      }
      // Keep dead parent guard intact on disk while chaining the next guard!
      guardChain.push({ path: guardPath, token: existingGuard.token, ownedByUs: false });
      guardPath = `${guardPath}.${existingGuard.token}`;
    }
  }

  let acquiredNewLock = false;
  try {
    const currentLock = await readJsonFileSafe(lockPath, deps);
    if (!currentLock || currentLock.token !== deadToken || currentLock.host !== hostname || isPidAlive(currentLock.pid) !== false) {
      throw new EngineError('LOCK_BUSY', '目标文件锁已被其他进程接管', { lockPath });
    }
    await unlink(lockPath).catch((e) => {
      if (e && e.code !== 'ENOENT') throw e;
    });
    try {
      await atomicExclusiveCreate(lockPath, lockPayload, deps);
      acquiredNewLock = true;
    } catch (err) {
      if (err && err.code === 'EEXIST') {
        throw new EngineError('LOCK_BUSY', '目标文件锁已被其他进程接管', { lockPath });
      }
      throw err;
    }
    return startHandle(lockPayload);
  } finally {
    if (acquiredNewLock) {
      for (let i = guardChain.length - 1; i >= 0; i--) {
        const g = guardChain[i];
        const cur = await readJsonFileSafe(g.path, deps);
        if (cur && cur.token === g.token) {
          await unlink(g.path).catch(() => {});
        }
      }
    } else if (ourGuardPath) {
      const cur = await readJsonFileSafe(ourGuardPath, deps);
      if (cur && cur.token === ourGuardToken) {
        await unlink(ourGuardPath).catch(() => {});
      }
    }
  }
}

// =============================================================================
// Hardened single-stream download (R6 P1-1..P1-6)
// =============================================================================

async function downloadSingleStream(url, outputPath, options = {}) {
  const outPath = path.resolve(outputPath);
  await fsp.mkdir(path.dirname(outPath), { recursive: true });
  const lock = options._lockHeld ? null : await acquireFileLock(outPath, options.lockDeps);

  const partPath = outPath + '.part';
  const metaPath = outPath + '.biodl-meta.json';
  const streamMetaPath = outPath + '.biodl-stream.json';
  const signal = options.signal || null;
  const maxAttempts = Number.isInteger(options.maxAttempts) && options.maxAttempts > 0 ? options.maxAttempts : 5;
  const maxRedirects = Number.isInteger(options.maxRedirects) ? options.maxRedirects : 5;
  const onProgress = typeof options.onProgress === 'function' ? options.onProgress : () => {};
  const writeFn = options.writeFn || null;

  const probe = options.probe || null;
  let acceptRanges = options.acceptRanges !== undefined ? Boolean(options.acceptRanges) : Boolean(probe?.acceptRanges);
  let expectedTotal = options.expectedSize !== undefined ? options.expectedSize : (probe?.size ?? null);
  let boundEtag = probe?.strongEtag ? probe.etag : (isStrongEtag(options.etag) ? options.etag : null);
  let canSafeResume = Boolean(acceptRanges && options.resume !== false && isStrongEtag(boundEtag));

  try {
    // Check if an existing .part is a verified contiguous incomplete single-stream prefix.
    // P1-1 & P1-2: Must match url, etag, sidecar.size === expectedTotal, AND st.size < expectedTotal (never publish a pre-existing full-size .part without a verified HTTP response!).
    let writtenOffset = 0;
    const hasSegmentedMeta = fs.existsSync(metaPath);
    if (canSafeResume && !hasSegmentedMeta && fs.existsSync(partPath) && fs.existsSync(streamMetaPath)) {
      const sidecar = await readJsonFileSafe(streamMetaPath);
      const st = await fsp.stat(partPath).catch(() => null);
      const sidecarSizeMatches = expectedTotal == null ? sidecar?.size == null : sidecar?.size === expectedTotal;
      const strictlyIncomplete = expectedTotal == null ? true : (st && st.size < expectedTotal);
      if (
        sidecar &&
        sidecar.mode === 'single-stream' &&
        sidecar.url === url &&
        sidecar.etag === boundEtag &&
        sidecarSizeMatches &&
        st &&
        st.isFile() &&
        st.size > 0 &&
        strictlyIncomplete
      ) {
        writtenOffset = st.size;
      } else {
        await fsp.rm(partPath, { force: true });
        await fsp.rm(streamMetaPath, { force: true });
      }
    } else {
      await fsp.rm(partPath, { force: true });
      await fsp.rm(streamMetaPath, { force: true });
    }

    let currentUrl = url;
    let redirects = 0;
    let subRangeHops = 0;
    let lastProgressAt = 0;
    let lastProgressBytes = writtenOffset;
    let lastProgressTime = Date.now();
    let finalEtag = boundEtag;
    let completedCleanly = false;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      if (signal?.aborted) throw new EngineError('PAUSED', '已暂停');

      const resumeOffset = (canSafeResume && writtenOffset > 0 && (expectedTotal == null || writtenOffset < expectedTotal)) ? writtenOffset : 0;
      if (resumeOffset === 0 && writtenOffset > 0) {
        // Unverified full-size or non-resumable prefix from prior attempt must be discarded before starting cleanly from byte 0.
        writtenOffset = 0;
        await fsp.rm(partPath, { force: true });
        await fsp.rm(streamMetaPath, { force: true });
      }
      const extraArgs = [
        '--include',
        '--header', 'Accept-Encoding: identity'
      ];
      if (resumeOffset > 0) {
        extraArgs.push('--header', `Range: bytes=${resumeOffset}-`, '--header', `If-Match: ${boundEtag}`);
      }
      const args = buildCurlArgs(currentUrl, {
        ...options,
        timeoutMs: options.timeoutMs || 3600000,
        extraArgs
      });

      let partFd = null;
      let writeChain = Promise.resolve();
      let writeError = null;
      let expectedResponseLen = null;
      let responseReceived = 0;
      let diskWrittenBytes = 0;
      let responseStatus = null;
      let responseTotal = expectedTotal;
      let activeFail = null;

      try {
        const res = await spawnCurlStream(options.curlBinary || 'curl', args, {
          signal,
          onChildEvent: options.onChildEvent || null,
          onHeaders: (parsed, { fail }) => {
            activeFail = fail;
            if (REDIRECT_STATUSES.has(parsed.status)) {
              return;
            }
            const { status, headers } = parsed;
            responseStatus = status;
            if (status === 412) {
              throw new EngineError('SOURCE_CHANGED', '源文件版本已变化 (HTTP 412)', { status });
            }
            if (THROTTLE_HTTP_STATUSES.has(status)) {
              const retryAfter = headers['retry-after'] || null;
              throw new EngineError('HTTP_' + status, `源站暂时限流或过载 (HTTP ${status})`, {
                retryable: true,
                status,
                retryAfter,
                retryAfterMs: parseRetryAfterMs(retryAfter)
              });
            }
            if (status >= 400) {
              throw new EngineError('HTTP_' + status, `源站拒绝下载 (HTTP ${status})`, { status });
            }
            if (headers['content-encoding'] && headers['content-encoding'] !== 'identity') {
              throw new EngineError('ENCODING_CHANGED', '服务器改变了内容编码');
            }
            const hdrEtag = headers.etag || null;
            if (resumeOffset > 0) {
              if (status === 206) {
                const cr = /^bytes\s+(\d+)-(\d+)\/(\d+)$/i.exec(headers['content-range'] || '');
                if (!cr) {
                  throw new EngineError('RANGE_INVALID', '单流续传响应缺少有效的 Content-Range');
                }
                const rStart = Number(cr[1]);
                const rEnd = Number(cr[2]);
                const rTotal = Number(cr[3]);
                if (
                  rStart !== resumeOffset ||
                  rEnd < rStart ||
                  !Number.isSafeInteger(rTotal) ||
                  rTotal <= rEnd ||
                  (expectedTotal != null && rTotal !== expectedTotal)
                ) {
                  throw new EngineError('RANGE_INVALID', `单流续传 Content-Range 不匹配: ${headers['content-range']}`);
                }
                if (!isStrongEtag(hdrEtag) || hdrEtag !== boundEtag) {
                  throw new EngineError('SOURCE_CHANGED', '单流续传 ETag 不一致');
                }
                expectedResponseLen = rEnd - rStart + 1;
                responseTotal = rTotal;
                expectedTotal = rTotal;
                if (headers['content-length'] !== undefined && (!/^\d+$/.test(headers['content-length']) || Number(headers['content-length']) !== expectedResponseLen)) {
                  throw new EngineError('LENGTH_INVALID', '单流续传 Content-Length 与区间长度不一致');
                }
              } else if (status === 200) {
                if (boundEtag && hdrEtag && hdrEtag !== boundEtag) {
                  throw new EngineError('SOURCE_CHANGED', '单流回退 200 时检测到 ETag 已变化');
                }
                acceptRanges = false;
                canSafeResume = false;
                writtenOffset = 0;
                const cl = headers['content-length'] && /^\d+$/.test(headers['content-length']) ? Number(headers['content-length']) : null;
                expectedResponseLen = cl;
                if (cl !== null) {
                  if (expectedTotal != null && cl !== expectedTotal) {
                    throw new EngineError('SOURCE_CHANGED', '远程文件大小已变化');
                  }
                  expectedTotal = cl;
                  responseTotal = cl;
                }
                finalEtag = isStrongEtag(hdrEtag) ? hdrEtag : null;
              } else {
                throw new EngineError('HTTP_' + status, `意外的 HTTP 状态码 ${status}`, { status });
              }
            } else {
              if (status !== 200) {
                throw new EngineError('HTTP_' + status, `单流下载期望 HTTP 200，实际收到 ${status}`, { status });
              }
              // P1-2: Bind prefix strictly to actual 200 response's strong ETag; fail before writing if conflicting with bound ETag!
              if (boundEtag) {
                if (hdrEtag && hdrEtag !== boundEtag) {
                  throw new EngineError('SOURCE_CHANGED', `单流 200 响应 ETag 与预期冲突 (${hdrEtag} !== ${boundEtag})`);
                }
                if (!isStrongEtag(hdrEtag)) {
                  boundEtag = null;
                  finalEtag = null;
                  canSafeResume = false;
                } else {
                  finalEtag = hdrEtag;
                  canSafeResume = Boolean(acceptRanges && options.resume !== false);
                }
              } else if (isStrongEtag(hdrEtag)) {
                boundEtag = hdrEtag;
                finalEtag = hdrEtag;
                canSafeResume = Boolean(acceptRanges && options.resume !== false);
              } else {
                finalEtag = null;
                canSafeResume = false;
              }
              const cl = headers['content-length'] && /^\d+$/.test(headers['content-length']) ? Number(headers['content-length']) : null;
              expectedResponseLen = cl;
              if (cl !== null) {
                if (expectedTotal != null && cl !== expectedTotal) {
                  throw new EngineError('SOURCE_CHANGED', '远程文件大小已变化');
                }
                expectedTotal = cl;
                responseTotal = cl;
              }
            }
          },
          onBodyChunk: (chunk, { child, fail }) => {
            if (writeError) return;
            if (expectedResponseLen != null && responseReceived + chunk.length > expectedResponseLen) {
              throw new EngineError('BODY_OVERRUN', `单流响应超出声明长度 (${responseReceived + chunk.length} > ${expectedResponseLen})`);
            }
            const writePos = (resumeOffset > 0 && responseStatus === 206 ? resumeOffset : 0) + responseReceived;
            responseReceived += chunk.length;
            const copyBuf = Buffer.from(chunk);
            child.stdout.pause();
            writeChain = writeChain.then(async () => {
              // P1-3: Never write after a prior disk error or external abort!
              if (writeError || signal?.aborted) return;
              if (!partFd) {
                const openFlag = (resumeOffset > 0 && responseStatus === 206) ? 'r+' : 'w';
                // P1-2: BEFORE truncating/overwriting byte 0 of .part, ALWAYS revoke any stale sidecar from a previous version!
                if (openFlag === 'w') {
                  await fsp.rm(streamMetaPath, { force: true });
                }
                partFd = await fsp.open(partPath, openFlag);
                if (canSafeResume && isStrongEtag(boundEtag)) {
                  await writeFileAtomic(streamMetaPath, JSON.stringify({
                    mode: 'single-stream',
                    url,
                    etag: boundEtag,
                    size: expectedTotal,
                    updatedAt: new Date().toISOString()
                  }));
                }
              }
              await writeAll(partFd, copyBuf, writePos, writeFn);
              diskWrittenBytes += copyBuf.length;
              const now = Date.now();
              const curBytes = writePos + copyBuf.length;
              if (now - lastProgressAt >= 250 || (expectedTotal && curBytes === expectedTotal)) {
                const elapsed = Math.max(1, now - lastProgressTime);
                const speedBps = Math.round(((curBytes - lastProgressBytes) * 1000) / elapsed);
                lastProgressAt = now;
                lastProgressTime = now;
                lastProgressBytes = curBytes;
                try {
                  onProgress({
                    completedBytes: curBytes,
                    committedBytes: curBytes,
                    totalBytes: expectedTotal || 0,
                    speedBps,
                    connections: 1,
                    activeConnections: 1
                  });
                } catch (_) {}
              }
              if (!writeError && !signal?.aborted) {
                try { child.stdout.resume(); } catch (_) {}
              }
            }).catch((err) => {
              // P1-3: Stop curl immediately on first disk error and do NOT resume stdout!
              if (!writeError) writeError = err;
              try { (fail || activeFail)?.(err); } catch (_) {}
            });
          }
        });

        await writeChain;
        if (writeError) throw writeError;

        if (!res.header) {
          throw new EngineError('CURL_FAILED', `单流下载未返回有效响应头 (code=${res.code})`, {
            exitCode: res.code,
            retryableNetwork: RETRYABLE_CURL_CODES.has(res.code)
          });
        }
        if (REDIRECT_STATUSES.has(res.header.status)) {
          attempt--;
          if (++redirects > maxRedirects) {
            throw new EngineError('REDIRECT_INVALID', '跳转过多或地址缺失');
          }
          currentUrl = validateRedirectTarget(currentUrl, res.header.headers.location || '');
          continue;
        }

        // Advance verified contiguous prefix strictly by diskWrittenBytes!
        if (diskWrittenBytes > 0 && partFd) {
          await partFd.sync();
        }
        if (resumeOffset === 0 || responseStatus === 200) {
          writtenOffset = diskWrittenBytes;
        } else if (responseStatus === 206) {
          writtenOffset = resumeOffset + diskWrittenBytes;
        }

        if (res.code !== 0) {
          throw new EngineError('CURL_FAILED', `单流下载中断 (code=${res.code}): ${res.stderr}`, {
            exitCode: res.code,
            retryableNetwork: RETRYABLE_CURL_CODES.has(res.code)
          });
        }

        // P1-6: Valid 200 response with 0 bytes (whether expectedTotal is 0 OR unknown null) must create & fsync empty .part!
        if (!partFd && responseStatus === 200 && writtenOffset === 0 && (expectedTotal === 0 || expectedTotal === null)) {
          await fsp.rm(streamMetaPath, { force: true });
          partFd = await fsp.open(partPath, 'w');
          await partFd.sync();
        }

        if (expectedResponseLen != null && diskWrittenBytes !== expectedResponseLen) {
          throw new EngineError('SHORT_BODY', `单流响应长度不足 (${diskWrittenBytes}/${expectedResponseLen})`, {
            retryableNetwork: true
          });
        }

        if (responseStatus === 206 && responseTotal != null && writtenOffset < responseTotal) {
          if (partFd) { await partFd.close(); partFd = null; }
          if (++subRangeHops > 128) {
            throw new EngineError('SHORT_BODY', '单流分段续传次数超出上限');
          }
          attempt--;
          continue;
        }

        if (expectedTotal != null && writtenOffset !== expectedTotal) {
          throw new EngineError('SHORT_BODY', `单流落盘大小不足 (${writtenOffset}/${expectedTotal})`, {
            retryableNetwork: true
          });
        }

        if (partFd) {
          await partFd.sync();
          await partFd.close();
          partFd = null;
        }
        completedCleanly = true;
        break;
      } catch (err) {
        // P1-3: ALWAYS drain queued writes BEFORE closing partFd or releasing lock!
        await writeChain.catch(() => {});
        if (diskWrittenBytes > 0 && !writeError && canSafeResume) {
          if (resumeOffset === 0 || responseStatus === 200) {
            writtenOffset = diskWrittenBytes;
          } else if (responseStatus === 206) {
            writtenOffset = resumeOffset + diskWrittenBytes;
          }
        }
        if (partFd) {
          await partFd.sync().catch(() => {});
          await partFd.close().catch(() => {});
          partFd = null;
        }
        const effectiveErr = writeError || err;
        if (signal?.aborted || effectiveErr?.code === 'PAUSED') {
          throw new EngineError('PAUSED', '已暂停');
        }
        // P1-2: NEVER delete existing .part / sidecar on SOURCE_CHANGED (412 / ETag conflict)!
        if (effectiveErr instanceof EngineError && effectiveErr.code === 'SOURCE_CHANGED') {
          throw effectiveErr;
        }
        const isRetryable = !writeError && effectiveErr instanceof EngineError && (
          effectiveErr.detail?.retryable ||
          effectiveErr.detail?.retryableNetwork ||
          THROTTLE_HTTP_STATUSES.has(effectiveErr.detail?.status)
        );
        if (!isRetryable || attempt >= maxAttempts) {
          if (
            writeError ||
            !canSafeResume ||
            (effectiveErr instanceof EngineError && effectiveErr.detail?.status >= 400 && !THROTTLE_HTTP_STATUSES.has(effectiveErr.detail?.status))
          ) {
            if (resumeOffset === 0 || writeError || !canSafeResume) {
              await fsp.rm(partPath, { force: true });
              await fsp.rm(streamMetaPath, { force: true });
            }
          }
          throw effectiveErr;
        }
        if (!canSafeResume) {
          writtenOffset = 0;
          await fsp.rm(partPath, { force: true });
          await fsp.rm(streamMetaPath, { force: true });
        }
        const waitMs = Math.max(effectiveErr.detail?.retryAfterMs || 0, Math.min(10000, 400 * Math.pow(2, Math.min(attempt - 1, 4))));
        await abortableDelay(waitMs, signal);
      }
    }

    // P1-1: Refuse publication unless a verified code === 0 HTTP transfer completed cleanly!
    if (!completedCleanly) {
      throw new EngineError('CURL_FAILED', '单流下载未通过完整成功门禁，禁止发布');
    }
    const st = await fsp.stat(partPath);
    if (expectedTotal != null && st.size !== expectedTotal) {
      await fsp.rm(partPath, { force: true });
      throw new EngineError('SHORT_BODY', `单流文件大小校验失败 (${st.size}/${expectedTotal})`);
    }
    await fsp.rename(partPath, outPath);
    await fsp.rm(streamMetaPath, { force: true });
    return {
      ok: true,
      mode: acceptRanges ? 'single-stream' : 'single-stream-nonrange',
      acceptRanges,
      output: outPath,
      size: st.size,
      etag: finalEtag || null
    };
  } finally {
    if (lock) await lock.release();
  }
}

// =============================================================================
// Hardened multi-segment download (R6 P1-1..P1-6)
// =============================================================================

async function downloadMultiSegment({
  url,
  output,
  segments = DEFAULT_SEGMENTS,
  chunkSize = DEFAULT_CHUNK_SIZE,
  proxy = null,
  ipv4Only = false,
  caCertificate = null,
  adaptive = true,
  resume = true,
  force = false,
  curlBinary = 'curl',
  signal = null,
  lockDeps = null,
  writeFn = null,
  onChildEvent = null,
  onProgress = () => {}
}) {
  // P1-5: Validate chunkSize & segments BEFORE acquiring lock or touching any checkpoint/files!
  if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0) {
    throw new EngineError('INVALID_ARGS', `chunkSize 必须为正整数，当前值: ${chunkSize}`);
  }
  if (!Number.isSafeInteger(segments) || segments < 1) {
    throw new EngineError('INVALID_ARGS', `segments 必须为正整数，当前值: ${segments}`);
  }

  const outPath = path.resolve(output);
  await fsp.mkdir(path.dirname(outPath), { recursive: true });
  const lock = await acquireFileLock(outPath, lockDeps || {});

  const partPath = outPath + '.part';
  const metaPath = outPath + '.biodl-meta.json';

  try {
    if (signal?.aborted) throw new EngineError('PAUSED', '已暂停');

    const probe = await headProbe(url, { proxy, ipv4Only, caCertificate, curlBinary, signal, onChildEvent });

    if (probe.size === 0) {
      const fh = await fsp.open(partPath, 'w');
      try { await fh.sync(); } finally { await fh.close(); }
      await fsp.rename(partPath, outPath);
      await fsp.rm(metaPath, { force: true });
      return {
        ok: true,
        mode: 'empty-file',
        acceptRanges: probe.acceptRanges,
        output: outPath,
        size: 0,
        etag: probe.etag
      };
    }

    if (!probe.acceptRanges || probe.size == null || probe.size <= 0) {
      return await downloadSingleStream(url, outPath, {
        _lockHeld: true,
        proxy,
        ipv4Only,
        caCertificate,
        curlBinary,
        resume,
        signal,
        writeFn,
        acceptRanges: probe.acceptRanges,
        expectedSize: probe.size,
        probe,
        onChildEvent,
        onProgress
      });
    }

    const totalSize = probe.size;
    const totalChunks = Math.ceil(totalSize / chunkSize);

    // P1-2 & P1-4: Resume identity requires url + size + chunkSize + strong ETag + exact .part size === totalSize!
    let meta = null;
    if (resume && fs.existsSync(metaPath) && fs.existsSync(partPath)) {
      const candidate = await readJsonFileSafe(metaPath);
      const partStat = await fsp.stat(partPath).catch(() => null);
      if (candidate && candidate.url === url) {
        const etagChanged = Boolean(probe.etag && candidate.etag && candidate.etag !== probe.etag);
        if (etagChanged) {
          if (!force) {
            throw new EngineError('SOURCE_CHANGED', '远程文件 ETag 已变化，请使用 --force 重新下载');
          }
          meta = null;
        } else if (
          candidate.size === totalSize &&
          candidate.chunkSize === chunkSize &&
          probe.strongEtag &&
          candidate.etag === probe.etag &&
          partStat &&
          partStat.isFile() &&
          partStat.size === totalSize &&
          Array.isArray(candidate.completed) &&
          candidate.completed.length === totalChunks
        ) {
          meta = candidate;
          if (!Array.isArray(meta.chunkHashes) || meta.chunkHashes.length !== totalChunks) {
            meta.chunkHashes = new Array(totalChunks).fill(null);
          }
        }
      }
    }

    const needRebuild = !meta;
    if (needRebuild) {
      await fsp.rm(partPath, { force: true });
      await fsp.rm(metaPath, { force: true });
      meta = {
        version: 2,
        url,
        etag: probe.etag,
        size: totalSize,
        chunkSize,
        completed: new Array(totalChunks).fill(false),
        chunkHashes: new Array(totalChunks).fill(null),
        updatedAt: new Date().toISOString()
      };
      const fdInit = await fsp.open(partPath, 'w');
      try {
        await fdInit.truncate(totalSize);
        await fdInit.sync();
      } finally {
        await fdInit.close();
      }
      await writeFileAtomic(metaPath, JSON.stringify(meta, null, 2));
    }

    const fd = await fsp.open(partPath, 'r+');
    let fdClosed = false;
    const closeFd = async () => {
      if (!fdClosed) {
        fdClosed = true;
        await fd.close();
      }
    };

    const pendingIndices = [];
    let committedBytes = 0;
    let metaDirty = false;
    let peakLimit = 1;
    let currentLimit = 1;
    let throttleCount = 0;
    try {
      for (let i = 0; i < totalChunks; i++) {
        if (signal?.aborted) throw new EngineError('PAUSED', '已暂停');
        const start = i * chunkSize;
        const end = Math.min(totalSize - 1, start + chunkSize - 1);
        const len = end - start + 1;
        if (meta.completed[i]) {
          const expectedHash = typeof meta.chunkHashes[i] === 'string' && /^[a-f0-9]{64}$/.test(meta.chunkHashes[i])
            ? meta.chunkHashes[i]
            : null;
          let valid = false;
          if (expectedHash) {
            const buf = Buffer.allocUnsafe(len);
            let readOff = 0;
            while (readOff < len) {
              const { bytesRead } = await fd.read(buf, readOff, len - readOff, start + readOff);
              if (!bytesRead) break;
              readOff += bytesRead;
            }
            if (readOff === len) {
              const actualHash = crypto.createHash('sha256').update(buf).digest('hex');
              valid = actualHash === expectedHash;
            }
          }
          if (valid) {
            committedBytes += len;
          } else {
            meta.completed[i] = false;
            meta.chunkHashes[i] = null;
            metaDirty = true;
            pendingIndices.push(i);
          }
        } else {
          pendingIndices.push(i);
        }
      }

      const maxAllowed = Math.max(1, Math.min(MAX_SEGMENTS, segments, pendingIndices.length || 1));
      let adaptiveCeiling = maxAllowed;
      currentLimit = adaptive ? Math.min(6, maxAllowed) : maxAllowed;
      let goodBlocks = 0;
      let stableCeilingBlocks = 0;
      let lastBackoffAt = 0;
      peakLimit = currentLimit;
      throttleCount = 0;
      let cursor = 0;
      let metaWriteChain = Promise.resolve();
      const flushMeta = () => {
        if (!metaDirty) return metaWriteChain;
        metaDirty = false;
        const snapshot = JSON.stringify(meta);
        metaWriteChain = metaWriteChain.then(() => writeFileAtomic(metaPath, snapshot));
        return metaWriteChain;
      };
      if (metaDirty) await flushMeta();

      const internalAbort = new AbortController();
      const onExternalAbort = () => internalAbort.abort();
      if (signal) {
        if (signal.aborted) internalAbort.abort();
        else signal.addEventListener('abort', onExternalAbort, { once: true });
      }

      const inFlight = new Set();
      const inFlightBytes = new Map();
      let activeCount = 0;
      let networkBytes = 0;
      let lastTickBytes = 0;
      let lastTickTime = Date.now();
      let fatalError = null;
      let fallbackToSingleStream = false;

      const emitProgress = () => {
        const now = Date.now();
        const elapsed = Math.max(1, now - lastTickTime);
        const speedBps = Math.round(((networkBytes - lastTickBytes) * 1000) / elapsed);
        lastTickTime = now;
        lastTickBytes = networkBytes;
        let flying = 0;
        for (const n of inFlightBytes.values()) flying += n;
        const completedBytes = Math.min(totalSize, committedBytes + flying);
        try {
          onProgress({
            completedBytes,
            committedBytes,
            totalBytes: totalSize,
            totalChunks,
            speedBps,
            connections: currentLimit,
            activeConnections: activeCount
          });
        } catch (_) {}
      };
      const progressTimer = setInterval(emitProgress, 250);
      progressTimer.unref();

      const launchChunk = (chunkIndex) => {
        const start = chunkIndex * chunkSize;
        const end = Math.min(totalSize - 1, start + chunkSize - 1);
        inFlightBytes.set(chunkIndex, 0);
        const job = fetchRange(url, start, end, {
          proxy,
          ipv4Only,
          caCertificate,
          curlBinary,
          ifMatch: probe.strongEtag ? probe.etag : null,
          expectedTotalSize: totalSize,
          signal: internalAbort.signal,
          onChildEvent,
          onActiveChange: (d) => { activeCount += d; },
          onChunk: (delta, totalChunkReceived) => {
            networkBytes += delta;
            inFlightBytes.set(chunkIndex, totalChunkReceived);
          },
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
          if (internalAbort.signal.aborted) return;
          // P1-4: Use writeAll to handle short writes and only commit hash/completion AFTER full write + sync!
          await writeAll(fd, result.bytes, start, writeFn);
          await fd.sync();
          const chunkHash = crypto.createHash('sha256').update(result.bytes).digest('hex');
          meta.completed[chunkIndex] = true;
          meta.chunkHashes[chunkIndex] = chunkHash;
          meta.updatedAt = new Date().toISOString();
          metaDirty = true;
          committedBytes += result.bytes.length;
          inFlightBytes.delete(chunkIndex);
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
          emitProgress();
        }).catch((err) => {
          inFlightBytes.delete(chunkIndex);
          if (err instanceof EngineError && err.code === 'RANGE_NOT_SUPPORTED') {
            fallbackToSingleStream = true;
            internalAbort.abort();
            return;
          }
          if (!fatalError && !(err instanceof EngineError && err.code === 'PAUSED')) {
            fatalError = err;
            internalAbort.abort();
          }
        }).finally(() => {
          inFlight.delete(job);
        });
        inFlight.add(job);
      };

      try {
        while ((cursor < pendingIndices.length && !fatalError && !internalAbort.signal.aborted) || inFlight.size > 0) {
          while (!fatalError && !internalAbort.signal.aborted && cursor < pendingIndices.length && inFlight.size < currentLimit) {
            launchChunk(pendingIndices[cursor++]);
          }
          if (inFlight.size > 0) {
            await Promise.race(inFlight);
          }
        }
        await Promise.allSettled([...inFlight]);
        await flushMeta();
        await metaWriteChain;
      } finally {
        clearInterval(progressTimer);
        if (signal) signal.removeEventListener('abort', onExternalAbort);
      }

      if (fallbackToSingleStream) {
        await closeFd();
        await fsp.rm(partPath, { force: true });
        await fsp.rm(metaPath, { force: true });
        return await downloadSingleStream(url, outPath, {
          _lockHeld: true,
          proxy,
          ipv4Only,
          caCertificate,
          curlBinary,
          resume,
          signal,
          writeFn,
          acceptRanges: false,
          expectedSize: totalSize,
          probe: { ...probe, acceptRanges: false },
          onChildEvent,
          onProgress
        });
      }

      if (signal?.aborted) {
        throw new EngineError('PAUSED', '已暂停');
      }
      if (fatalError) throw fatalError;

      // P1-4: Verify all chunks committed AND actual .part size === totalSize before rename!
      if (!meta.completed.every(Boolean)) {
        throw new EngineError('NOT_COMPLETE', '仍有未提交分块，禁止发布');
      }
      const finalStat = await fd.stat();
      if (finalStat.size !== totalSize) {
        throw new EngineError('DATA_SIZE', `临时文件大小不一致 (${finalStat.size} !== ${totalSize})，禁止发布`);
      }
      await fd.sync();
      await closeFd();
    } finally {
      await closeFd();
    }

    await fsp.rename(partPath, outPath);
    await fsp.rm(metaPath, { force: true });

    return {
      ok: true,
      mode: adaptive ? 'multi-segment-curl-adaptive' : 'multi-segment-curl',
      acceptRanges: true,
      output: outPath,
      size: totalSize,
      etag: probe.etag,
      segments: peakLimit,
      finalSegments: currentLimit,
      throttleCount,
      chunks: totalChunks
    };
  } finally {
    await lock.release();
  }
}

module.exports = {
  EngineError,
  PARTIAL_CODES,
  RETRYABLE_CURL_CODES,
  THROTTLE_HTTP_STATUSES,
  isStrongEtag,
  parseHttpHeaders,
  validateRedirectTarget,
  writeAll,
  atomicExclusiveCreate,
  acquireFileLock,
  headProbe,
  fetchRange,
  downloadSingleStream,
  downloadMultiSegment
};
