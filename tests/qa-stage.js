'use strict';
// Shared container QA staging helper used both by unit tests and live container verification.
const fsp = require('node:fs/promises');
const path = require('node:path');
const crypto = require('node:crypto');

async function stageUniqueTestFile(testsDir, content, { maxAttempts = 3, onAfterMkdir = null } = {}) {
  let createdDir = false;
  let filePath = null;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    createdDir = false;
    try {
      await fsp.mkdir(testsDir);
      createdDir = true;
    } catch (err) {
      if (err.code !== 'EEXIST') throw err;
    }
    if (typeof onAfterMkdir === 'function') {
      await onAfterMkdir(attempt, createdDir);
    }
    const candidate = path.join(testsDir, `.qa-engine-v020-${crypto.randomUUID()}.test.js`);
    try {
      const fh = await fsp.open(candidate, 'wx');
      try {
        if (content !== undefined && content !== null) {
          await fh.writeFile(content);
          await fh.sync();
        }
      } finally {
        await fh.close();
      }
      filePath = candidate;
      break;
    } catch (err) {
      if (err.code === 'ENOENT' && attempt < maxAttempts) continue;
      throw err;
    }
  }
  if (!filePath) {
    throw new Error('Failed to stage unique QA test file');
  }
  return {
    createdDir,
    filePath,
    async cleanup() {
      if (filePath) await fsp.unlink(filePath).catch(() => {});
      if (createdDir) await fsp.rmdir(testsDir).catch(() => {});
    }
  };
}

module.exports = { stageUniqueTestFile };
