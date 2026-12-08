'use strict';

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const zlib = require('node:zlib');
const crypto = require('node:crypto');
const path = require('node:path');
const { finished } = require('node:stream/promises');
const { EngineError } = require('./curl-range');

function checkSignal(signal) {
  if (signal?.aborted) {
    throw new EngineError('PAUSED', '已中止');
  }
}

const BGZF_EOF_HEX = '1f8b08040000000000ff0600424302001b0003000000000000000000';
const DEFAULT_REPAIR_WINDOW = 1024 * 1024; // 1 MiB alignment for generic gzip/stream

function detectFormat(filePath, explicitFormat = 'auto') {
  if (explicitFormat && explicitFormat !== 'auto') {
    return explicitFormat.toLowerCase();
  }
  const lower = path.basename(filePath).toLowerCase();
  if (lower.endsWith('.bam') || lower.endsWith('.bgzf') || lower.endsWith('.bgz')) return 'bgzf';
  if (lower.endsWith('.fq.gz') || lower.endsWith('.fastq.gz')) return 'fastq';
  if (lower.endsWith('.gz')) return 'gzip';
  if (lower.endsWith('.sra')) return 'sra';
  return 'raw';
}

async function computeHashes(filePath, algoList = ['md5'], signal = null) {
  checkSignal(signal);
  const hashes = Object.fromEntries(algoList.map((k) => [k, crypto.createHash(k)]));
  const stream = fs.createReadStream(filePath, { highWaterMark: 256 * 1024 });
  const onAbort = () => stream.destroy(new EngineError('PAUSED', '已中止'));
  if (signal) signal.addEventListener('abort', onAbort, { once: true });
  try {
    for await (const chunk of stream) {
      checkSignal(signal);
      for (const h of Object.values(hashes)) h.update(chunk);
    }
  } catch (err) {
    if (signal?.aborted) throw new EngineError('PAUSED', '已中止');
    throw err;
  } finally {
    if (signal) signal.removeEventListener('abort', onAbort);
  }
  checkSignal(signal);
  return Object.fromEntries(Object.entries(hashes).map(([k, h]) => [k, h.digest('hex')]));
}

/**
 * Verify BGZF / BAM block-by-block:
 * RFC 1952 header + FEXTRA (0x04) + BC subfield -> BSIZE (total block size - 1).
 * Decompresses each block's deflate payload and verifies CRC32 and ISIZE.
 */
async function verifyBgzf(filePath, signal = null) {
  checkSignal(signal);
  const st = await fsp.stat(filePath);
  const totalBytes = st.size;
  const fd = await fsp.open(filePath, 'r');
  const badRanges = [];
  let offset = 0;
  let blocksChecked = 0;
  let hasEof = false;

  try {
    const headerBuf = Buffer.alloc(18);
    while (offset < totalBytes) {
      checkSignal(signal);
      const remaining = totalBytes - offset;
      if (remaining < 28) {
        badRanges.push({
          start: offset,
          end: totalBytes - 1,
          blockIndex: blocksChecked,
          reason: `BGZF 尾部截断或不足最小块长度 (${remaining} bytes)`
        });
        break;
      }

      const { bytesRead } = await fd.read(headerBuf, 0, 18, offset);
      if (bytesRead < 18) {
        badRanges.push({ start: offset, end: totalBytes - 1, blockIndex: blocksChecked, reason: '读取 BGZF 块头失败' });
        break;
      }

      const isGzip = headerBuf[0] === 0x1f && headerBuf[1] === 0x8b && headerBuf[2] === 0x08;
      const hasExtra = (headerBuf[3] & 0x04) !== 0;
      const xlen = headerBuf.readUInt16LE(10);
      const si1 = headerBuf[12];
      const si2 = headerBuf[13];
      const slen = headerBuf.readUInt16LE(14);
      const bsize = headerBuf.readUInt16LE(16);

      if (!isGzip || !hasExtra || xlen < 6 || si1 !== 0x42 || si2 !== 0x43 || slen !== 2) {
        // Cannot trust BSIZE; mark from current offset up to a bounded 1 MiB window or EOF
        const end = Math.min(totalBytes - 1, offset + DEFAULT_REPAIR_WINDOW - 1);
        badRanges.push({
          start: offset,
          end,
          blockIndex: blocksChecked,
          reason: 'BGZF 块头或 BC 子字段损坏'
        });
        break;
      }

      const blockSize = bsize + 1;
      if (blockSize < 28 || offset + blockSize > totalBytes) {
        badRanges.push({
          start: offset,
          end: Math.min(totalBytes - 1, offset + blockSize - 1),
          blockIndex: blocksChecked,
          reason: `BGZF BSIZE 超出文件范围 (blockSize=${blockSize})`
        });
        break;
      }

      const blockBuf = Buffer.allocUnsafe(blockSize);
      const blockRead = await fd.read(blockBuf, 0, blockSize, offset);
      if (blockRead.bytesRead !== blockSize) {
        badRanges.push({
          start: offset,
          end: offset + blockSize - 1,
          blockIndex: blocksChecked,
          reason: '读取完整 BGZF 块失败'
        });
        break;
      }

      if (offset + blockSize === totalBytes && blockSize === 28 && blockBuf.toString('hex') === BGZF_EOF_HEX) {
        hasEof = true;
        blocksChecked++;
        offset += blockSize;
        break;
      }

      const cdataStart = 12 + xlen;
      const cdataEnd = blockSize - 8;
      if (cdataEnd < cdataStart) {
        badRanges.push({
          start: offset,
          end: offset + blockSize - 1,
          blockIndex: blocksChecked,
          reason: 'BGZF 压缩数据区间无效'
        });
      } else {
        const expectedCrc = blockBuf.readUInt32LE(blockSize - 8);
        const expectedIsize = blockBuf.readUInt32LE(blockSize - 4);
        try {
          const uncompressed = zlib.inflateRawSync(blockBuf.subarray(cdataStart, cdataEnd));
          const actualCrc = zlib.crc32(uncompressed) >>> 0;
          const actualIsize = uncompressed.length >>> 0;
          if (actualCrc !== expectedCrc || actualIsize !== expectedIsize) {
            badRanges.push({
              start: offset,
              end: offset + blockSize - 1,
              blockIndex: blocksChecked,
              reason: `BGZF 块校验失败 (crc=${actualCrc}/${expectedCrc}, isize=${actualIsize}/${expectedIsize})`
            });
          }
        } catch (err) {
          badRanges.push({
            start: offset,
            end: offset + blockSize - 1,
            blockIndex: blocksChecked,
            reason: `BGZF 解压失败: ${err.message}`
          });
        }
      }

      blocksChecked++;
      offset += blockSize;
    }
  } finally {
    await fd.close();
  }

  return {
    ok: badRanges.length === 0,
    format: 'bgzf',
    totalBytes,
    blocksChecked,
    hasEof,
    badRanges
  };
}

/**
 * Stream gzip / fastq.gz sequentially in 64 KiB chunks to pinpoint the exact
 * compressed offset where inflate/CRC/ISIZE fails, and optionally validate FASTQ 4-line records.
 */
async function verifyGzipOrFastq(filePath, { checkFastq = false, signal = null } = {}) {
  checkSignal(signal);
  const st = await fsp.stat(filePath);
  const totalBytes = st.size;
  const fd = await fsp.open(filePath, 'r');
  const CHUNK = 64 * 1024;
  const gunzip = zlib.createGunzip();
  const endPromise = finished(gunzip);
  endPromise.catch(() => {});

  let offset = 0;
  let fastqCarry = '';
  let fastqLineNo = 0;
  let seqLen = 0;
  let fastqError = null;

  gunzip.on('data', (chunk) => {
    if (!checkFastq || fastqError) return;
    const text = fastqCarry + chunk.toString('latin1');
    const lines = text.split(/\r?\n/);
    fastqCarry = lines.pop() || '';
    for (const line of lines) {
      const mod = fastqLineNo % 4;
      if (mod === 0 && !line.startsWith('@')) {
        fastqError = `FASTQ 第 ${fastqLineNo + 1} 行缺少 '@' 头标记`;
        break;
      }
      if (mod === 1) seqLen = line.length;
      if (mod === 2 && !line.startsWith('+')) {
        fastqError = `FASTQ 第 ${fastqLineNo + 1} 行缺少 '+' 分隔符`;
        break;
      }
      if (mod === 3 && line.length !== seqLen) {
        fastqError = `FASTQ 第 ${fastqLineNo + 1} 行质量长度(${line.length})与序列长度(${seqLen})不一致`;
        break;
      }
      fastqLineNo++;
    }
  });

  try {
    const buf = Buffer.allocUnsafe(CHUNK);
    while (offset < totalBytes) {
      checkSignal(signal);
      const toRead = Math.min(CHUNK, totalBytes - offset);
      const { bytesRead } = await fd.read(buf, 0, toRead, offset);
      if (!bytesRead) break;
      const slice = Buffer.from(buf.subarray(0, bytesRead));
      try {
        await new Promise((resolve, reject) => {
          let settled = false;
          const finish = (err) => {
            if (settled) return;
            settled = true;
            gunzip.off('error', onErr);
            if (err) reject(err);
            else resolve();
          };
          const onErr = (e) => finish(e);
          gunzip.once('error', onErr);
          gunzip.write(slice, (writeErr) => {
            if (writeErr) return finish(writeErr);
            // Force libuv zlib worker to decompress this exact chunk before advancing offset
            gunzip.flush(zlib.constants.Z_SYNC_FLUSH, () => finish(null));
          });
        });
      } catch (err) {
        const winStart = Math.max(0, offset - CHUNK);
        const winEnd = Math.min(totalBytes - 1, offset + DEFAULT_REPAIR_WINDOW - 1);
        return {
          ok: false,
          format: checkFastq ? 'fastq' : 'gzip',
          totalBytes,
          badRanges: [{
            start: winStart,
            end: winEnd,
            reason: `gzip 流损坏 (${err.code || err.message})`
          }]
        };
      }
      if (checkFastq && fastqError) {
        const winStart = Math.max(0, offset - CHUNK);
        const winEnd = Math.min(totalBytes - 1, offset + DEFAULT_REPAIR_WINDOW - 1);
        return {
          ok: false,
          format: 'fastq',
          totalBytes,
          badRanges: [{
            start: winStart,
            end: winEnd,
            reason: `FASTQ 解压内容异常 @ ${offset}: ${fastqError}`
          }]
        };
      }
      offset += bytesRead;
    }

    try {
      gunzip.end();
      await endPromise;
    } catch (err) {
      return {
        ok: false,
        format: checkFastq ? 'fastq' : 'gzip',
        totalBytes,
        badRanges: [{
          start: Math.max(0, totalBytes - DEFAULT_REPAIR_WINDOW),
          end: Math.max(0, totalBytes - 1),
          reason: `gzip 流结尾损坏或截断 (${err.code || err.message})`
        }]
      };
    }

    if (checkFastq) {
      if (fastqCarry.length > 0) {
        // Trailing line without newline at EOF
        const mod = fastqLineNo % 4;
        if (mod === 3 && fastqCarry.length === seqLen) {
          fastqLineNo++;
        } else {
          fastqError = fastqError || 'FASTQ 末尾记录不完整';
        }
      }
      if (!fastqError && fastqLineNo % 4 !== 0) {
        fastqError = `FASTQ 总行数(${fastqLineNo})不是 4 的倍数`;
      }
      if (fastqError) {
        return {
          ok: false,
          format: 'fastq',
          totalBytes,
          badRanges: [{
            start: Math.max(0, totalBytes - DEFAULT_REPAIR_WINDOW),
            end: Math.max(0, totalBytes - 1),
            reason: fastqError
          }]
        };
      }
    }

    return {
      ok: true,
      format: checkFastq ? 'fastq' : 'gzip',
      totalBytes,
      badRanges: []
    };
  } finally {
    gunzip.destroy();
    await fd.close();
  }
}

async function verifySra(filePath) {
  const st = await fsp.stat(filePath);
  const totalBytes = st.size;
  if (totalBytes < 16) {
    return {
      ok: false,
      format: 'sra',
      totalBytes,
      badRanges: [{ start: 0, end: Math.max(0, totalBytes - 1), reason: 'SRA 文件过小或为空' }]
    };
  }
  const fd = await fsp.open(filePath, 'r');
  try {
    const head = Buffer.alloc(16);
    await fd.read(head, 0, 16, 0);
    const ascii = head.toString('latin1');
    const validMagic = ascii.startsWith('NCBI.sra') || ascii.includes('VDB');
    if (!validMagic) {
      return {
        ok: false,
        format: 'sra',
        totalBytes,
        badRanges: [{ start: 0, end: Math.min(totalBytes - 1, DEFAULT_REPAIR_WINDOW - 1), reason: 'SRA 文件头签名无效' }]
      };
    }
    return { ok: true, format: 'sra', totalBytes, badRanges: [] };
  } finally {
    await fd.close();
  }
}

async function verifyFile(filePath, options = {}) {
  const signal = options.signal || null;
  checkSignal(signal);
  const format = detectFormat(filePath, options.format);
  let result;
  if (format === 'bgzf' || format === 'bam') {
    result = await verifyBgzf(filePath, signal);
    result.format = format;
  } else if (format === 'fastq') {
    result = await verifyGzipOrFastq(filePath, { checkFastq: true, signal });
  } else if (format === 'gzip') {
    result = await verifyGzipOrFastq(filePath, { checkFastq: false, signal });
  } else if (format === 'sra') {
    result = await verifySra(filePath);
  } else {
    const st = await fsp.stat(filePath);
    result = { ok: true, format: 'raw', totalBytes: st.size, badRanges: [] };
  }
  checkSignal(signal);

  if (options.expectedSize !== undefined && options.expectedSize !== null && result.totalBytes !== options.expectedSize) {
    result.ok = false;
    result.sizeMismatch = { expected: options.expectedSize, actual: result.totalBytes };
    if (result.totalBytes < options.expectedSize) {
      result.badRanges.push({
        start: result.totalBytes,
        end: options.expectedSize - 1,
        reason: `文件尾部缺失 (${result.totalBytes} < ${options.expectedSize})`
      });
    }
  }

  if (options.md5) {
    const hashes = await computeHashes(filePath, ['md5'], signal);
    result.md5 = hashes.md5;
    if (hashes.md5 !== options.md5.toLowerCase()) {
      result.ok = false;
      result.md5Mismatch = { expected: options.md5.toLowerCase(), actual: hashes.md5 };
    }
  }
  checkSignal(signal);

  return result;
}

module.exports = {
  BGZF_EOF_HEX,
  detectFormat,
  computeHashes,
  verifyFile
};
