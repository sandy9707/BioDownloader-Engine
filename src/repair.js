'use strict';

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const { EngineError, headProbe, fetchRange } = require('./curl-range');
const { verifyFile } = require('./verify');

const DEFAULT_MAX_PATCH_BYTES = 64 * 1024 * 1024; // 64 MiB safety budget

function mergeRanges(ranges, maxGap = 4096) {
  if (!ranges.length) return [];
  const sorted = [...ranges].sort((a, b) => a.start - b.start);
  const merged = [{ start: sorted[0].start, end: sorted[0].end, reasons: [sorted[0].reason] }];
  for (let i = 1; i < sorted.length; i++) {
    const cur = sorted[i];
    const prev = merged[merged.length - 1];
    if (cur.start <= prev.end + maxGap + 1) {
      prev.end = Math.max(prev.end, cur.end);
      prev.reasons.push(cur.reason);
    } else {
      merged.push({ start: cur.start, end: cur.end, reasons: [cur.reason] });
    }
  }
  return merged;
}

async function repairFile({
  filePath,
  url,
  format = 'auto',
  md5 = null,
  proxy = null,
  maxPatchBytes = DEFAULT_MAX_PATCH_BYTES,
  backup = true,
  curlBinary = 'curl'
}) {
  const absPath = path.resolve(filePath);
  const st = await fsp.stat(absPath);
  const probe = await headProbe(url, { proxy, curlBinary });

  if (!probe.acceptRanges) {
    throw new EngineError('RANGE_NOT_SUPPORTED', '源站不支持 Accept-Ranges: bytes，无法局部修复');
  }
  if (!probe.strongEtag) {
    throw new EngineError('VALIDATOR_REQUIRED', `源站缺少强 ETag (当前: ${probe.etag || 'none'})，禁止不安全分段覆写`);
  }
  if (!probe.size || probe.size <= 0) {
    throw new EngineError('SIZE_UNKNOWN', '无法确定远程文件大小');
  }

  const initialVerify = await verifyFile(absPath, {
    format,
    expectedSize: probe.size,
    md5
  });

  if (initialVerify.ok) {
    return {
      ok: true,
      repaired: false,
      message: '文件校验已通过，无需修复',
      verification: initialVerify
    };
  }

  let rangesToFetch = mergeRanges(initialVerify.badRanges || []);
  if (rangesToFetch.length === 0 && initialVerify.md5Mismatch) {
    throw new EngineError(
      'UNLOCATABLE_MISMATCH',
      '容器结构未发现明确坏块，但全文 MD5 不一致，无法安全局部定位修复（已保留原文件）',
      { verification: initialVerify }
    );
  }

  // Clamp ranges to remote size
  rangesToFetch = rangesToFetch
    .map((r) => ({ ...r, end: Math.min(probe.size - 1, r.end) }))
    .filter((r) => r.start <= r.end);

  const totalPatchBytes = rangesToFetch.reduce((sum, r) => sum + (r.end - r.start + 1), 0);
  if (totalPatchBytes > maxPatchBytes) {
    throw new EngineError(
      'PATCH_BUDGET_EXCEEDED',
      `待补取字节数 (${totalPatchBytes}) 超出上限 (${maxPatchBytes})，请改用完整重下`,
      { totalPatchBytes, maxPatchBytes }
    );
  }

  const backupPath = absPath + '.biodl-repair-bak';
  if (backup) {
    await fsp.copyFile(absPath, backupPath);
  }

  let fetchedBytes = 0;
  const fd = await fsp.open(absPath, 'r+');
  try {
    if (st.size !== probe.size) {
      await fd.truncate(probe.size);
    }
    for (const range of rangesToFetch) {
      const res = await fetchRange(url, range.start, range.end, {
        proxy,
        curlBinary,
        ifMatch: probe.etag,
        expectedTotalSize: probe.size
      });
      await fd.write(res.bytes, 0, res.bytes.length, range.start);
      fetchedBytes += res.bytes.length;
    }
    await fd.sync();
  } catch (err) {
    await fd.close();
    if (backup && fs.existsSync(backupPath)) {
      await fsp.copyFile(backupPath, absPath);
    }
    throw err;
  }
  await fd.close();

  const finalVerify = await verifyFile(absPath, {
    format,
    expectedSize: probe.size,
    md5
  });

  if (!finalVerify.ok) {
    if (backup && fs.existsSync(backupPath)) {
      await fsp.copyFile(backupPath, absPath);
    }
    throw new EngineError('REPAIR_VERIFY_FAILED', '补取写入后复核仍未通过，已回滚原文件', {
      finalVerify,
      backupPath: backup ? backupPath : null
    });
  }

  if (backup && fs.existsSync(backupPath)) {
    await fsp.rm(backupPath, { force: true });
  }

  return {
    ok: true,
    repaired: true,
    patches: rangesToFetch.length,
    fetchedBytes,
    totalBytes: probe.size,
    etag: probe.etag,
    verification: finalVerify
  };
}

module.exports = {
  mergeRanges,
  repairFile
};
