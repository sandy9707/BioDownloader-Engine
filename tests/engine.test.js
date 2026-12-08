'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const https = require('node:https');
const fs = require('node:fs');
const fsp = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const zlib = require('node:zlib');
const crypto = require('node:crypto');
const { execFile, spawn, spawnSync } = require('node:child_process');
const { promisify } = require('node:util');
const execFileAsync = promisify(execFile);

const {
  EngineError,
  headProbe,
  downloadMultiSegment,
  downloadSingleStream,
  fetchRange,
  parseHttpHeaders,
  writeAll,
  acquireFileLock,
  atomicExclusiveCreate,
  RETRYABLE_CURL_CODES
} = require('../src/curl-range');
const { verifyFile, BGZF_EOF_HEX } = require('../src/verify');
const { repairFile } = require('../src/repair');
const { parseArgs } = require('../bin/biodl-fetch');
const { stageUniqueTestFile } = require('./qa-stage');

function makeBgzfBlock(payloadBuf) {
  const deflated = zlib.deflateRawSync(payloadBuf);
  const blockSize = 18 + deflated.length + 8;
  const bsize = blockSize - 1;
  const buf = Buffer.alloc(blockSize);
  buf[0] = 0x1f;
  buf[1] = 0x8b;
  buf[2] = 0x08;
  buf[3] = 0x04;
  buf[9] = 0xff;
  buf.writeUInt16LE(6, 10);
  buf[12] = 0x42;
  buf[13] = 0x43;
  buf.writeUInt16LE(2, 14);
  buf.writeUInt16LE(bsize, 16);
  deflated.copy(buf, 18);
  const crc = zlib.crc32(payloadBuf) >>> 0;
  buf.writeUInt32LE(crc, blockSize - 8);
  buf.writeUInt32LE(payloadBuf.length >>> 0, blockSize - 4);
  return buf;
}

function startRangeServer(filesMap) {
  const rangeRequests = [];
  const server = http.createServer((req, res) => {
    const entry = filesMap[req.url];
    if (!entry) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }
    const { data, etag } = entry;
    if (req.method === 'HEAD') {
      res.writeHead(200, {
        'Content-Length': String(data.length),
        'Accept-Ranges': 'bytes',
        'ETag': etag
      });
      res.end();
      return;
    }
    if (req.headers['if-match'] && req.headers['if-match'] !== etag) {
      res.writeHead(412, { 'ETag': etag });
      res.end('Precondition Failed');
      return;
    }
    const rangeHdr = req.headers.range;
    if (rangeHdr) {
      const m = /^bytes=(\d+)-(\d*)$/.exec(rangeHdr);
      if (!m) {
        res.writeHead(416);
        res.end();
        return;
      }
      const start = Number(m[1]);
      const end = m[2] === '' ? data.length - 1 : Math.min(data.length - 1, Number(m[2]));
      const slice = data.subarray(start, end + 1);
      rangeRequests.push({ url: req.url, start, end, bytes: slice.length });
      res.writeHead(206, {
        'Content-Range': `bytes ${start}-${end}/${data.length}`,
        'Content-Length': String(slice.length),
        'Accept-Ranges': 'bytes',
        'ETag': etag
      });
      res.end(slice);
      return;
    }
    res.writeHead(200, {
      'Content-Length': String(data.length),
      'Accept-Ranges': 'bytes',
      'ETag': etag
    });
    res.end(data);
  });

  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      resolve({ server, baseUrl: `http://127.0.0.1:${addr.port}`, rangeRequests });
    });
  });
}

test('multi-segment curl download, BGZF/BAM pinpoint verify & repair, FASTQ.gz repair, and ETag mismatch guard', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-engine-test-'));

  const b1 = makeBgzfBlock(Buffer.from('BAM\x01' + 'A'.repeat(20000)));
  const b2 = makeBgzfBlock(Buffer.from('READ_BLOCK_2_' + 'B'.repeat(25000)));
  const b3 = makeBgzfBlock(Buffer.from('READ_BLOCK_3_' + 'C'.repeat(20000)));
  const eof = Buffer.from(BGZF_EOF_HEX, 'hex');
  const validBam = Buffer.concat([b1, b2, b3, eof]);
  const validBamMd5 = crypto.createHash('md5').update(validBam).digest('hex');

  const fastqLines = [];
  for (let i = 0; i < 500; i++) {
    fastqLines.push(`@READ_${i}\nACGTACGTACGTACGT\n+\nIIIIIIIIIIIIIIII\n`);
  }
  const validFastq = zlib.gzipSync(Buffer.from(fastqLines.join('')));
  const validFastqMd5 = crypto.createHash('md5').update(validFastq).digest('hex');

  const payload = crypto.randomBytes(512 * 1024);
  const payloadMd5 = crypto.createHash('md5').update(payload).digest('hex');

  const filesMap = {
    '/sample.bam': { data: validBam, etag: '"bam-v1"' },
    '/sample.fastq.gz': { data: validFastq, etag: '"fq-v1"' },
    '/payload.bin': { data: payload, etag: '"bin-v1"' }
  };

  const { server, baseUrl, rangeRequests } = await startRangeServer(filesMap);

  try {
    const dlOut = path.join(tmpDir, 'payload.bin');
    const dlRes = await downloadMultiSegment({
      url: `${baseUrl}/payload.bin`,
      output: dlOut,
      segments: 4,
      chunkSize: 128 * 1024
    });
    assert.equal(dlRes.ok, true);
    assert.equal(dlRes.chunks, 4);
    const dlVerify = await verifyFile(dlOut, { md5: payloadMd5 });
    assert.equal(dlVerify.ok, true);

    const corruptBamPath = path.join(tmpDir, 'sample.bam');
    const corruptBam = Buffer.from(validBam);
    const b2Start = b1.length;
    corruptBam[b2Start + 22] ^= 0xff;
    await fsp.writeFile(corruptBamPath, corruptBam);

    const vBamBad = await verifyFile(corruptBamPath, { format: 'bam', md5: validBamMd5 });
    assert.equal(vBamBad.ok, false);
    assert.equal(vBamBad.badRanges.length, 1);
    assert.equal(vBamBad.badRanges[0].start, b2Start);
    assert.equal(vBamBad.badRanges[0].end, b2Start + b2.length - 1);

    const reqBefore = rangeRequests.length;
    const repairBam = await repairFile({
      filePath: corruptBamPath,
      url: `${baseUrl}/sample.bam`,
      format: 'bam',
      md5: validBamMd5
    });
    assert.equal(repairBam.ok, true);
    assert.equal(repairBam.repaired, true);
    assert.equal(repairBam.patches, 1);
    assert.equal(repairBam.fetchedBytes, b2.length);
    assert.equal(rangeRequests.length - reqBefore, 1);

    const corruptFqPath = path.join(tmpDir, 'sample.fastq.gz');
    const corruptFq = Buffer.from(validFastq.subarray(0, validFastq.length - 50));
    corruptFq[Math.floor(corruptFq.length / 2)] ^= 0xff;
    await fsp.writeFile(corruptFqPath, corruptFq);

    const repairFq = await repairFile({
      filePath: corruptFqPath,
      url: `${baseUrl}/sample.fastq.gz`,
      format: 'fastq',
      md5: validFastqMd5
    });
    assert.equal(repairFq.ok, true);
    assert.equal(repairFq.repaired, true);
    assert.equal(repairFq.verification.md5, validFastqMd5);

    await fsp.writeFile(corruptBamPath, corruptBam);
    filesMap['/sample.bam'].etag = 'W/"weak-etag"';
    await assert.rejects(
      repairFile({ filePath: corruptBamPath, url: `${baseUrl}/sample.bam`, format: 'bam' }),
      (err) => err.code === 'VALIDATOR_REQUIRED'
    );
  } finally {
    server.closeAllConnections();
    server.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('proxy 200 Connection established parsing, retryable TLS/proxy codes, partial-byte salvage and 429 backoff', async () => {
  for (const code of [6, 7, 18, 28, 35, 52, 55, 56, 97]) {
    assert.equal(RETRYABLE_CURL_CODES.has(code), true, `expected curl code ${code} to be retryable`);
  }

  const rawProxyHdr = [
    'HTTP/1.1 200 Connection established\r\nProxy-Agent: test\r\n\r\n',
    'HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-9/100\r\nETag: "v1"\r\nContent-Length: 10\r\n\r\n'
  ].join('');
  const parsed = parseHttpHeaders(rawProxyHdr);
  assert.equal(parsed.status, 206);
  assert.equal(parsed.headers.etag, '"v1"');

  const payload = crypto.randomBytes(64 * 1024);
  const etag = '"salvage-v1"';
  let reqCount = 0;
  const startsSeen = [];
  const server = http.createServer((req, res) => {
    if (req.url !== '/partial') {
      res.writeHead(404);
      res.end();
      return;
    }
    reqCount++;
    const rangeHdr = req.headers.range || '';
    const m = /^bytes=(\d+)-(\d+)$/.exec(rangeHdr);
    const start = m ? Number(m[1]) : 0;
    const end = m ? Number(m[2]) : payload.length - 1;
    startsSeen.push(start);
    if (reqCount === 1) {
      res.writeHead(429, { 'Retry-After': '1' });
      res.end('Too Many Requests');
      return;
    }
    if (reqCount === 2) {
      const fullLen = end - start + 1;
      res.writeHead(206, {
        'Content-Range': `bytes ${start}-${end}/${payload.length}`,
        'Content-Length': String(fullLen),
        'ETag': etag
      });
      res.write(payload.subarray(start, start + 16384), () => {
        setTimeout(() => req.socket.destroy(), 35);
      });
      return;
    }
    const slice = payload.subarray(start, end + 1);
    res.writeHead(206, {
      'Content-Range': `bytes ${start}-${end}/${payload.length}`,
      'Content-Length': String(slice.length),
      'ETag': etag
    });
    res.end(slice);
  });

  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  let throttleSeen = false;
  let salvagedSeen = 0;
  try {
    const out = await fetchRange(`http://127.0.0.1:${port}/partial`, 0, payload.length - 1, {
      ifMatch: etag,
      expectedTotalSize: payload.length,
      onRetry: (ev) => {
        if (ev.throttle) throttleSeen = true;
        if (ev.salvagedBytes) salvagedSeen = Math.max(salvagedSeen, ev.salvagedBytes);
      }
    });
    assert.equal(Buffer.compare(out.bytes, payload), 0);
    assert.equal(out.size, payload.length);
    assert.deepEqual(out.meta, { size: payload.length, etag });
    assert.equal(throttleSeen, true);
    assert.equal(salvagedSeen, 16384);
    assert.deepEqual(startsSeen, [0, 0, 16384]);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test('non-Range probe branches (HEAD missing size, 200 with/without length, 416 empty, lying HEAD fallback)', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-nonrange-test-'));
  const bigBody = crypto.randomBytes(256 * 1024);
  const noLenBody = crypto.randomBytes(96 * 1024);
  const lieBody = crypto.randomBytes(128 * 1024);
  let rangeHeadersSeen = [];

  const server = http.createServer((req, res) => {
    if (req.url === '/allen-like') {
      if (req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Type': 'application/octet-stream' });
        res.end();
        return;
      }
      // Ignores Range and always returns 200 with Content-Length
      if (req.headers.range) rangeHeadersSeen.push(req.headers.range);
      res.writeHead(200, { 'Content-Length': String(bigBody.length) });
      res.end(bigBody);
      return;
    }
    if (req.url === '/no-length-200') {
      if (req.method === 'HEAD') {
        res.writeHead(200);
        res.end();
        return;
      }
      // Chunked 200 with NO Content-Length
      res.writeHead(200, { 'Transfer-Encoding': 'chunked' });
      res.end(noLenBody);
      return;
    }
    if (req.url === '/empty-file') {
      if (req.method === 'HEAD') {
        res.writeHead(200);
        res.end();
        return;
      }
      if (req.headers.range === 'bytes=0-0') {
        res.writeHead(416, { 'Content-Range': 'bytes */0' });
        res.end();
        return;
      }
      res.writeHead(200, { 'Content-Length': '0' });
      res.end();
      return;
    }
    if (req.url === '/head-lies-range') {
      if (req.method === 'HEAD') {
        res.writeHead(200, {
          'Content-Length': String(lieBody.length),
          'Accept-Ranges': 'bytes',
          'ETag': '"lie-v1"'
        });
        res.end();
        return;
      }
      // Ignores Range on GET and returns 200!
      res.writeHead(200, { 'Content-Length': String(lieBody.length), 'ETag': '"lie-v1"' });
      res.end(lieBody);
      return;
    }
    res.writeHead(404);
    res.end('nope');
  });

  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  try {
    // 1. allen-like: HEAD without Content-Length, GET Range 0-0 returns 200 with length -> acceptRanges:false
    const p1 = await headProbe(`${baseUrl}/allen-like`);
    assert.equal(p1.size, bigBody.length);
    assert.equal(p1.acceptRanges, false);
    assert.ok(rangeHeadersSeen.includes('bytes=0-0'));

    // Stale .part must NOT cause curl -C - failure; clean non-Range single-stream succeeds
    const out1 = path.join(tmpDir, 'allen.h5ad');
    await fsp.writeFile(out1 + '.part', Buffer.from('stale garbage'));
    const r1 = await downloadMultiSegment({ url: `${baseUrl}/allen-like`, output: out1 });
    assert.equal(r1.ok, true);
    assert.equal(r1.mode, 'single-stream-nonrange');
    assert.equal(r1.acceptRanges, false);
    assert.deepEqual(await fsp.readFile(out1), bigBody);

    // 2. 200 without Content-Length -> size:null, acceptRanges:false, single-stream succeeds
    const p2 = await headProbe(`${baseUrl}/no-length-200`);
    assert.equal(p2.size, null);
    assert.equal(p2.acceptRanges, false);
    const out2 = path.join(tmpDir, 'nolen.bin');
    const r2 = await downloadMultiSegment({ url: `${baseUrl}/no-length-200`, output: out2 });
    assert.equal(r2.ok, true);
    assert.deepEqual(await fsp.readFile(out2), noLenBody);

    // 3. 416 Content-Range: bytes */0 empty file -> size:0, publishes empty file cleanly
    const p3 = await headProbe(`${baseUrl}/empty-file`);
    assert.equal(p3.size, 0);
    assert.equal(p3.acceptRanges, false);
    const out3 = path.join(tmpDir, 'empty.bin');
    const r3 = await downloadMultiSegment({ url: `${baseUrl}/empty-file`, output: out3 });
    assert.equal(r3.ok, true);
    assert.equal(r3.mode, 'empty-file');
    assert.equal((await fsp.stat(out3)).size, 0);

    // 4. HEAD lies about Accept-Ranges: bytes, GET returns 200 -> Engine cleanly downgrades to single-stream,
    //    while strictRange: true (Lite mode) rejects with RANGE_INVALID.
    await assert.rejects(
      fetchRange(`${baseUrl}/head-lies-range`, 0, 1023, { strictRange: true }),
      (e) => e.code === 'RANGE_INVALID'
    );
    const out4 = path.join(tmpDir, 'lie.bin');
    const r4 = await downloadMultiSegment({
      url: `${baseUrl}/head-lies-range`,
      output: out4,
      segments: 2,
      chunkSize: 64 * 1024
    });
    assert.equal(r4.ok, true);
    assert.equal(r4.mode, 'single-stream-nonrange');
    assert.deepEqual(await fsp.readFile(out4), lieBody);
  } finally {
    server.closeAllConnections();
    server.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('single-stream hardening: mid-stream drop retry from 0, 503 error body never pollutes .part, 206 BODY_OVERRUN, 404 never published', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-single-test-'));
  const body = crypto.randomBytes(100 * 1024);
  const smallBody = Buffer.from('0123456789'.repeat(10)); // 100 bytes
  let dropCalls = 0;
  let err503Calls = 0;
  let resumable503Calls = 0;

  const server = http.createServer((req, res) => {
    if (req.url === '/drop-once') {
      dropCalls++;
      res.writeHead(200, { 'Content-Length': String(body.length) });
      if (dropCalls === 1) {
        res.write(body.subarray(0, 32 * 1024));
        setTimeout(() => req.socket.destroy(), 15);
        return;
      }
      res.end(body);
      return;
    }
    if (req.url === '/503-with-html-body') {
      err503Calls++;
      if (err503Calls === 1) {
        res.writeHead(503, { 'Content-Type': 'text/html', 'Retry-After': '0' });
        res.end('<html><body>503 Service Unavailable — MUST NOT POLLUTE FILE</body></html>');
        return;
      }
      res.writeHead(200, { 'Content-Length': String(body.length) });
      res.end(body);
      return;
    }
    if (req.url === '/resumable-503-body') {
      resumable503Calls++;
      const etag = '"res-503-v1"';
      if (resumable503Calls === 1) {
        // First 200 drops halfway at 40 KiB
        res.writeHead(200, { 'Content-Length': String(body.length), 'ETag': etag, 'Accept-Ranges': 'bytes' });
        res.write(body.subarray(0, 40 * 1024));
        setTimeout(() => req.socket.destroy(), 15);
        return;
      }
      if (resumable503Calls === 2) {
        // Resume hits 503 with big HTML body — must NOT corrupt the 40 KiB .part!
        res.writeHead(503, { 'Content-Type': 'text/html', 'Retry-After': '0' });
        res.end('503 ERROR PAGE CONTENT '.repeat(200));
        return;
      }
      // P2-4: Verify .part on disk right BEFORE attempt 3 serves 206 -> zero 503 bytes ever touched .part!
      const partOnDisk = fs.readFileSync(path.join(tmpDir, 'res503.bin.part'));
      assert.equal(partOnDisk.length, 40 * 1024, '503 error body must never be written to .part during retry');
      assert.equal(Buffer.compare(partOnDisk, body.subarray(0, 40 * 1024)), 0);
      const m = /^bytes=(\d+)-$/.exec(req.headers.range || '');
      const start = m ? Number(m[1]) : 0;
      const slice = body.subarray(start);
      res.writeHead(206, {
        'Content-Range': `bytes ${start}-${body.length - 1}/${body.length}`,
        'Content-Length': String(slice.length),
        'ETag': etag
      });
      res.end(slice);
      return;
    }
    if (req.url === '/206-overrun') {
      // Declares bytes 50-74/100 (25 bytes) via Content-Range, omits Content-Length, streams 50 bytes!
      res.writeHead(206, {
        'Content-Range': 'bytes 50-74/100',
        'ETag': '"overrun-v1"'
      });
      res.end(Buffer.alloc(50, 0x41));
      return;
    }
    res.writeHead(404, { 'Content-Type': 'text/html' });
    res.end('<html>Not Found</html>');
  });

  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  try {
    // 1. Mid-stream drop restarts cleanly from byte 0
    const out1 = path.join(tmpDir, 'drop.bin');
    const r1 = await downloadSingleStream(`${baseUrl}/drop-once`, out1, {
      acceptRanges: false,
      expectedSize: body.length
    });
    assert.equal(r1.ok, true);
    assert.equal(dropCalls, 2);
    assert.deepEqual(await fsp.readFile(out1), body);

    // 2. Fresh 503 with HTML body does not pollute .part
    const out2 = path.join(tmpDir, 'err503.bin');
    const r2 = await downloadSingleStream(`${baseUrl}/503-with-html-body`, out2, {
      acceptRanges: false,
      expectedSize: body.length
    });
    assert.equal(r2.ok, true);
    assert.equal(err503Calls, 2);
    assert.deepEqual(await fsp.readFile(out2), body);

    // 3. Resumable single-stream: drops at 40 KiB -> 503 HTML error body -> 206 resumes cleanly at exact 40 KiB
    const out3 = path.join(tmpDir, 'res503.bin');
    const r3 = await downloadSingleStream(`${baseUrl}/resumable-503-body`, out3, {
      acceptRanges: true,
      expectedSize: body.length,
      etag: '"res-503-v1"'
    });
    assert.equal(r3.ok, true);
    assert.equal(resumable503Calls, 3);
    assert.deepEqual(await fsp.readFile(out3), body);

    // 4. 206 declares bytes 50-74/100 (25B) but sends 50B -> rejected with BODY_OVERRUN, NOT published!
    const out4 = path.join(tmpDir, 'overrun.bin');
    await fsp.writeFile(out4 + '.part', smallBody.subarray(0, 50));
    await fsp.writeFile(out4 + '.biodl-stream.json', JSON.stringify({
      mode: 'single-stream',
      url: `${baseUrl}/206-overrun`,
      etag: '"overrun-v1"',
      size: 100
    }));
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/206-overrun`, out4, {
        acceptRanges: true,
        expectedSize: 100,
        etag: '"overrun-v1"'
      }),
      (e) => e.code === 'BODY_OVERRUN'
    );
    assert.equal(fs.existsSync(out4), false);

    // 5. 404 rejects with HTTP_404 and NEVER publishes destination
    const out5 = path.join(tmpDir, 'missing.bin');
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/does-not-exist`, out5, { acceptRanges: false }),
      (e) => e.code === 'HTTP_404'
    );
    assert.equal(fs.existsSync(out5), false);
  } finally {
    server.closeAllConnections();
    server.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('single-writer lock: live PID >30min never reclaimed, concurrent dead-lock race, pre/post-publish crash & link ENOTSUP', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-lock-test-'));
  try {
    // 1. Live local PID lock older than 30 minutes MUST NOT be reclaimed
    const target1 = path.join(tmpDir, 'long-download.h5ad');
    const oldTime = new Date(Date.now() - 2 * 3600 * 1000).toISOString();
    await fsp.writeFile(target1 + '.biodl-lock', JSON.stringify({
      token: 'live-token-1',
      pid: process.pid,
      host: os.hostname(),
      createdAt: oldTime,
      updatedAt: oldTime
    }));
    await assert.rejects(
      acquireFileLock(target1),
      (e) => e.code === 'LOCK_BUSY'
    );

    // 2. Concurrent dead-lock reclamation race: strictly ONE winner, other gets LOCK_BUSY
    const target2 = path.join(tmpDir, 'race.bin');
    const deadPid = 999999;
    await fsp.writeFile(target2 + '.biodl-lock', JSON.stringify({
      token: 'dead-token-race',
      pid: deadPid,
      host: os.hostname(),
      createdAt: oldTime,
      updatedAt: oldTime
    }));
    const [resA, resB] = await Promise.allSettled([
      acquireFileLock(target2, { isPidAlive: (p) => p !== deadPid }),
      acquireFileLock(target2, { isPidAlive: (p) => p !== deadPid })
    ]);
    const fulfilled = [resA, resB].filter((r) => r.status === 'fulfilled');
    const rejected = [resA, resB].filter((r) => r.status === 'rejected');
    assert.equal(fulfilled.length, 1, 'strictly one concurrent reclaimer may acquire the lock');
    assert.equal(rejected.length, 1);
    assert.equal(rejected[0].reason.code, 'LOCK_BUSY');
    await fulfilled[0].value.release();

    // 3. Pre-publish guard crash: dead L0 + leftover empty .reclaim.<T0>.tmp.<uuid> -> next caller acquires cleanly
    const target3 = path.join(tmpDir, 'pre-publish-crash.bin');
    await fsp.writeFile(target3 + '.biodl-lock', JSON.stringify({
      token: 'dead-pre-t0',
      pid: deadPid,
      host: os.hostname(),
      createdAt: oldTime,
      updatedAt: oldTime
    }));
    await fsp.writeFile(`${target3}.biodl-lock.reclaim.dead-pre-t0.tmp.crashed`, '');
    const lock3 = await acquireFileLock(target3, { isPidAlive: (p) => p !== deadPid });
    assert.ok(lock3.token);
    await lock3.release();

    // 4. Post-publish guard crash: dead L0 + published dead g1 -> next caller chains g2, acquires L1, cleans guards!
    const target4 = path.join(tmpDir, 'post-publish-crash.bin');
    const deadGuardPid = 999998;
    const g1Path = `${target4}.biodl-lock.reclaim.dead-post-t0`;
    await fsp.writeFile(target4 + '.biodl-lock', JSON.stringify({
      token: 'dead-post-t0',
      pid: deadPid,
      host: os.hostname(),
      createdAt: oldTime,
      updatedAt: oldTime
    }));
    await fsp.writeFile(g1Path, JSON.stringify({
      token: 'dead-guard-r1',
      pid: deadGuardPid,
      host: os.hostname(),
      targetToken: 'dead-post-t0',
      depth: 1
    }));
    const lock4 = await acquireFileLock(target4, {
      isPidAlive: (p) => p !== deadPid && p !== deadGuardPid
    });
    assert.ok(lock4.token && lock4.token !== 'dead-post-t0');
    assert.equal(fs.existsSync(g1Path), false, 'stale g1 guard must be cleaned after L1 publication');
    assert.equal(fs.existsSync(`${g1Path}.dead-guard-r1`), false, 'chained g2 guard must be cleaned');
    await lock4.release();

    // 5. Unsupported-link filesystem (ENOTSUP): rejects with FILESYSTEM_UNSUPPORTED, no formal lock path, no leftover .tmp
    const target5 = path.join(tmpDir, 'notsup.bin');
    await assert.rejects(
      atomicExclusiveCreate(target5 + '.biodl-lock', { token: 't', pid: process.pid }, {
        link: async () => {
          const e = new Error('Operation not supported');
          e.code = 'ENOTSUP';
          throw e;
        }
      }),
      (e) => e.code === 'FILESYSTEM_UNSUPPORTED'
    );
    assert.equal(fs.existsSync(target5 + '.biodl-lock'), false, 'formal lock path must not exist when link fails');
    const leftoverTmp = (await fsp.readdir(tmpDir)).filter((f) => f.startsWith('notsup.bin.biodl-lock.tmp.'));
    assert.equal(leftoverTmp.length, 0, 'temp file must be cleaned up on ENOTSUP');
  } finally {
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('resume integrity: chunk SHA-256 auto-repair, ETag change guard & --force rebuild, AbortSignal child cleanup & backoff PAUSED', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-resume-test-'));
  const v1 = crypto.randomBytes(256 * 1024);
  const v2 = crypto.randomBytes(256 * 1024);
  let activeData = v1;
  let activeEtag = '"ver-1"';
  let slowChunk = false;
  let throttle429Count = 0;
  const seenStarts = [];

  const server = http.createServer((req, res) => {
    if (req.url !== '/throttle-abort' && req.url !== '/file') {
      res.writeHead(404);
      res.end();
      return;
    }
    if (req.url === '/throttle-abort') {
      throttle429Count++;
      res.writeHead(429, { 'Retry-After': '10' });
      res.end('Slow down');
      return;
    }
    if (req.method === 'HEAD') {
      res.writeHead(200, {
        'Content-Length': String(activeData.length),
        'Accept-Ranges': 'bytes',
        'ETag': activeEtag
      });
      res.end();
      return;
    }
    const m = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range || '');
    const start = Number(m[1]);
    const end = Number(m[2]);
    seenStarts.push(start);
    const slice = activeData.subarray(start, end + 1);
    res.writeHead(206, {
      'Content-Range': `bytes ${start}-${end}/${activeData.length}`,
      'Content-Length': String(slice.length),
      'Accept-Ranges': 'bytes',
      'ETag': activeEtag
    });
    if (slowChunk && start > 0) {
      res.flushHeaders();
      const t = setTimeout(() => res.end(slice), 300);
      res.on('close', () => clearTimeout(t));
      return;
    }
    res.end(slice);
  });

  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  try {
    // 1. Pause after chunk 0 commits -> zero orphan curl children, lock released
    const out1 = path.join(tmpDir, 'resumable.bin');
    const livePids = new Set();
    const ac1 = new AbortController();
    slowChunk = true;
    await assert.rejects(
      downloadMultiSegment({
        url: `${baseUrl}/file`,
        output: out1,
        segments: 2,
        adaptive: false,
        chunkSize: 64 * 1024,
        signal: ac1.signal,
        onChildEvent: (ev) => {
          if (ev.phase === 'spawned') livePids.add(ev.pid);
          else livePids.delete(ev.pid);
        },
        onProgress: (p) => {
          if (p.committedBytes >= 64 * 1024) ac1.abort();
        }
      }),
      (e) => e.code === 'PAUSED'
    );
    assert.equal(livePids.size, 0, 'all curl children must exit before PAUSED settles');
    assert.equal(fs.existsSync(out1 + '.biodl-lock'), false, 'lock must be released after PAUSED');

    // 2. Corrupt committed chunk 0 in .part -> resume detects SHA-256 mismatch and re-fetches chunk 0!
    slowChunk = false;
    const partFd = await fsp.open(out1 + '.part', 'r+');
    await partFd.write(Buffer.from([v1[0] ^ 0xff]), 0, 1, 0);
    await partFd.close();
    const beforeResume = seenStarts.length;
    const rResume = await downloadMultiSegment({
      url: `${baseUrl}/file`,
      output: out1,
      segments: 2,
      adaptive: false,
      chunkSize: 64 * 1024
    });
    assert.equal(rResume.ok, true);
    assert.ok(seenStarts.slice(beforeResume).includes(0), 'corrupted chunk 0 must be re-fetched on resume');
    assert.deepEqual(await fsp.readFile(out1), v1);

    // 3. ETag changed with existing checkpoint: !force throws SOURCE_CHANGED; --force rebuilds cleanly with v2!
    const out2 = path.join(tmpDir, 'force-rebuild.bin');
    const ac2 = new AbortController();
    slowChunk = true;
    await assert.rejects(
      downloadMultiSegment({
        url: `${baseUrl}/file`,
        output: out2,
        segments: 1,
        adaptive: false,
        chunkSize: 64 * 1024,
        signal: ac2.signal,
        onProgress: (p) => { if (p.committedBytes >= 64 * 1024) ac2.abort(); }
      }),
      (e) => e.code === 'PAUSED'
    );
    slowChunk = false;
    activeData = v2;
    activeEtag = '"ver-2"';
    await assert.rejects(
      downloadMultiSegment({
        url: `${baseUrl}/file`,
        output: out2,
        segments: 2,
        adaptive: false,
        chunkSize: 64 * 1024,
        force: false
      }),
      (e) => e.code === 'SOURCE_CHANGED'
    );
    const rForce = await downloadMultiSegment({
      url: `${baseUrl}/file`,
      output: out2,
      segments: 2,
      adaptive: false,
      chunkSize: 64 * 1024,
      force: true
    });
    assert.equal(rForce.ok, true);
    assert.deepEqual(await fsp.readFile(out2), v2, '--force must rebuild cleanly from v2 without mixing v1 blocks');

    // 4. Abort during backoff delay() after 429 -> deterministically rejects with EngineError('PAUSED') & stops requests!
    const acBackoff = new AbortController();
    throttle429Count = 0;
    await assert.rejects(
      fetchRange(`${baseUrl}/throttle-abort`, 0, 1023, {
        signal: acBackoff.signal,
        onRetry: () => {
          setTimeout(() => acBackoff.abort(), 30);
        }
      }),
      (e) => e instanceof EngineError && e.code === 'PAUSED'
    );
    const countRightAfter = throttle429Count;
    await new Promise((r) => setTimeout(r, 120));
    assert.equal(countRightAfter, 1);
    assert.equal(throttle429Count, 1, 'no subsequent request may fire after abort during backoff');
  } finally {
    server.closeAllConnections();
    server.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('real TLS, HTTPS downgrade guard, CLI arg parser & subprocess probe/download/repair with --ca-certificate=PATH and -4', async () => {
  // 1. CLI arg parser unit tests (boolean flags before URL, --flag=val, -4, unknown flags)
  const parsed1 = parseArgs(['download', '--json', '-4', '--no-adaptive', '--ca-certificate=/tmp/ca.pem', 'https://example.org/a.fq.gz', '-o', '/tmp/a.fq.gz']);
  assert.deepEqual(parsed1.positional, ['download', 'https://example.org/a.fq.gz']);
  assert.equal(parsed1.flags.json, true);
  assert.equal(parsed1.flags.ipv4, true);
  assert.equal(parsed1.flags['no-adaptive'], true);
  assert.equal(parsed1.flags['ca-certificate'], '/tmp/ca.pem');
  assert.equal(parsed1.flags.output, '/tmp/a.fq.gz');
  assert.throws(() => parseArgs(['probe', '--bogus-flag', 'https://example.org']), (e) => e.code === 'INVALID_ARGS');

  // 2. Real TLS server + HTTP downgrade trap + CLI subprocess verification
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-cli-tls-'));
  const keyPath = path.join(tmpDir, 'key.pem');
  const certPath = path.join(tmpDir, 'cert.pem');
  const gen = spawnSync('openssl', [
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
    '-keyout', keyPath, '-out', certPath, '-days', '1',
    '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1'
  ], { encoding: 'utf8', timeout: 10000 });
  assert.equal(gen.status, 0, gen.stderr);

  const b1 = makeBgzfBlock(Buffer.from('BAM\x01' + 'X'.repeat(16000)));
  const b2 = makeBgzfBlock(Buffer.from('BLOCK2_' + 'Y'.repeat(16000)));
  const bamBuf = Buffer.concat([b1, b2, Buffer.from(BGZF_EOF_HEX, 'hex')]);
  const bamMd5 = crypto.createHash('md5').update(bamBuf).digest('hex');

  let httpHits = 0;
  const insecureServer = http.createServer((req, res) => {
    if (req.url !== '/leak') {
      res.writeHead(404);
      res.end();
      return;
    }
    httpHits++;
    res.writeHead(200);
    res.end('must-not-be-reached');
  });
  await new Promise((r) => insecureServer.listen(0, '127.0.0.1', r));

  const secureServer = https.createServer({
    key: await fsp.readFile(keyPath),
    cert: await fsp.readFile(certPath)
  }, (req, res) => {
    if (req.url !== '/downgrade' && req.url !== '/sample.bam') {
      res.writeHead(404);
      res.end();
      return;
    }
    if (req.url === '/downgrade') {
      res.writeHead(302, { Location: `http://127.0.0.1:${insecureServer.address().port}/leak` });
      res.end();
      return;
    }
    if (req.method === 'HEAD') {
      res.writeHead(200, { 'Content-Length': String(bamBuf.length), 'Accept-Ranges': 'bytes', 'ETag': '"tls-bam-v1"' });
      res.end();
      return;
    }
    const m = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range || '');
    const start = m ? Number(m[1]) : 0;
    const end = m ? Number(m[2]) : bamBuf.length - 1;
    const slice = bamBuf.subarray(start, end + 1);
    res.writeHead(206, {
      'Content-Range': `bytes ${start}-${end}/${bamBuf.length}`,
      'Content-Length': String(slice.length),
      'Accept-Ranges': 'bytes',
      'ETag': '"tls-bam-v1"'
    });
    res.end(slice);
  });
  await new Promise((r) => secureServer.listen(0, '127.0.0.1', r));

  const cliBin = path.resolve(__dirname, '../bin/biodl-fetch.js');
  const tlsBase = `https://127.0.0.1:${secureServer.address().port}`;
  try {
    // HTTPS -> HTTP downgrade never contacts HTTP server
    await assert.rejects(
      fetchRange(`${tlsBase}/downgrade`, 0, 10, { caCertificate: certPath }),
      (e) => e.code === 'TLS_DOWNGRADE'
    );
    assert.equal(httpHits, 0);

    // CLI probe with --ca-certificate=PATH, -4, --json before URL
    const probeOut = await execFileAsync(process.execPath, [
      cliBin, 'probe', '--json', '-4', `--ca-certificate=${certPath}`, `${tlsBase}/sample.bam`
    ], { encoding: 'utf8' });
    const probeJson = JSON.parse(probeOut.stdout);
    assert.equal(probeJson.size, bamBuf.length);
    assert.equal(probeJson.acceptRanges, true);

    // CLI download with --ca-certificate=PATH, -4, --json
    const cliOut = path.join(tmpDir, 'cli.bam');
    const dlOut = await execFileAsync(process.execPath, [
      cliBin, 'download', '--json', '-4', `--ca-certificate=${certPath}`, '--segments=2', '--chunk-size=16384', `${tlsBase}/sample.bam`, '-o', cliOut
    ], { encoding: 'utf8' });
    const dlJson = JSON.parse(dlOut.stdout);
    assert.equal(dlJson.ok, true);
    assert.deepEqual(await fsp.readFile(cliOut), bamBuf);

    // Corrupt block 2 and run CLI repair with --ca-certificate=PATH, -4, --json
    const bad = Buffer.from(bamBuf);
    bad[b1.length + 22] ^= 0xff;
    await fsp.writeFile(cliOut, bad);
    const repairOut = await execFileAsync(process.execPath, [
      cliBin, 'repair', '--json', '-4', `--ca-certificate=${certPath}`, cliOut, `--url=${tlsBase}/sample.bam`, `--md5=${bamMd5}`
    ], { encoding: 'utf8' });
    const repairJson = JSON.parse(repairOut.stdout);
    assert.equal(repairJson.ok, true);
    assert.equal(repairJson.repaired, true);
    assert.deepEqual(await fsp.readFile(cliOut), bamBuf);
  } finally {
    secureServer.closeAllConnections();
    secureServer.close();
    insecureServer.closeAllConnections();
    insecureServer.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('container QA staging retry handles concurrent directory rmdir interleaving safely (R6 P2-3)', async () => {
  const tmpRoot = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-stage-race-'));
  const testsDir = path.join(tmpRoot, 'tests');

  try {
    // Run A creates tests/ using the exact shared stageUniqueTestFile helper
    const runA = await stageUniqueTestFile(testsDir, '// run A');
    assert.equal(runA.createdDir, true);

    // Run B sees EEXIST on attempt 1, pauses while Run A finishes & removes tests/, then B hits ENOENT, retries, recreates tests/ with createdDir=true!
    let retriedAfterRmdir = false;
    const runB = await stageUniqueTestFile(testsDir, '// run B', {
      onAfterMkdir: async (attempt, created) => {
        if (attempt === 1) {
          assert.equal(created, false);
          await runA.cleanup();
          assert.equal(fs.existsSync(testsDir), false);
          retriedAfterRmdir = true;
        }
      }
    });
    assert.equal(retriedAfterRmdir, true);
    assert.equal(runB.createdDir, true, 'winning retry iteration must claim directory ownership');
    assert.equal(fs.existsSync(runB.filePath), true);
    await runB.cleanup();
    assert.equal(fs.existsSync(testsDir), false, 'empty directory created by winning run B must be cleaned');
  } finally {
    await fsp.rm(tmpRoot, { recursive: true, force: true });
  }
});

test('P1-1 & P1-2: single-stream rejects full-size .part shortcut, non-zero curl after full bytes (incl. retry attempt 2), conflicting/missing ETag, no-ETag 200 sidecar revocation, sidecar size mismatch, and preserves .part on 412', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-p1-single-'));
  const body = crypto.randomBytes(64 * 1024);
  const bodyB = crypto.randomBytes(64 * 1024);
  let fullShortcutHits = 0;
  let nonzeroRetryHits = 0;
  const nonzeroRetryRanges = [];
  let revokeStage = 'return-no-etag-200-B';
  const revokeRangesOnStage2 = [];

  const server = http.createServer((req, res) => {
    if (req.url === '/full-shortcut') {
      fullShortcutHits++;
      res.writeHead(200, { 'Content-Length': String(body.length), 'ETag': '"full-v1"', 'Accept-Ranges': 'bytes' });
      res.end(body);
      return;
    }
    if (req.url === '/conflict-etag') {
      res.writeHead(200, { 'Content-Length': String(body.length), 'ETag': '"etag-B"', 'Accept-Ranges': 'bytes' });
      res.end(body);
      return;
    }
    if (req.url === '/no-etag-200') {
      res.writeHead(200, { 'Content-Length': String(body.length), 'Accept-Ranges': 'bytes' });
      res.write(body.subarray(0, 16 * 1024));
      setTimeout(() => req.socket.destroy(), 15);
      return;
    }
    if (req.url === '/revoke-sidecar') {
      if (revokeStage === 'return-no-etag-200-B') {
        // Server ignores Range on resume and serves 200 WITHOUT ETag with data B slowly so caller aborts mid-stream
        res.writeHead(200, { 'Content-Length': String(bodyB.length) });
        res.write(bodyB.subarray(0, 24 * 1024));
        const t = setTimeout(() => {
          if (!res.destroyed) res.end(bodyB.subarray(24 * 1024));
        }, 300);
        res.on('close', () => clearTimeout(t));
        return;
      }
      // Stage 2: server is back on version A with strong ETag & Range support
      revokeRangesOnStage2.push(req.headers.range || null);
      const m = /^bytes=(\d+)-$/.exec(req.headers.range || '');
      if (m) {
        const start = Number(m[1]);
        const slice = body.subarray(start);
        res.writeHead(206, {
          'Content-Range': `bytes ${start}-${body.length - 1}/${body.length}`,
          'Content-Length': String(slice.length),
          'Accept-Ranges': 'bytes',
          'ETag': '"ver-A"'
        });
        res.end(slice);
        return;
      }
      res.writeHead(200, { 'Content-Length': String(body.length), 'Accept-Ranges': 'bytes', 'ETag': '"ver-A"' });
      res.end(body);
      return;
    }
    if (req.url === '/412-resume') {
      res.writeHead(412, { 'ETag': '"etag-v2"' });
      res.end('Precondition Failed');
      return;
    }
    if (req.url === '/nonzero-after-full') {
      // Chunked 200 sends all body bytes WITHOUT terminating 0\r\n\r\n chunk, then destroys socket -> curl exits non-zero (18)!
      res.writeHead(200, { 'Transfer-Encoding': 'chunked' });
      res.write(body);
      setTimeout(() => req.socket.destroy(), 20);
      return;
    }
    if (req.url === '/nonzero-after-full-retry') {
      nonzeroRetryHits++;
      nonzeroRetryRanges.push(req.headers.range || null);
      if (nonzeroRetryHits === 1) {
        // Attempt 1: strong ETag + Accept-Ranges, streams all body bytes chunked then destroys socket (curl code 18)
        res.writeHead(200, { 'Transfer-Encoding': 'chunked', 'ETag': '"nz-retry-v1"', 'Accept-Ranges': 'bytes' });
        res.write(body);
        setTimeout(() => req.socket.destroy(), 20);
        return;
      }
      // Attempt 2: clean complete 200 response
      res.writeHead(200, { 'Content-Length': String(body.length), 'ETag': '"nz-retry-v1"', 'Accept-Ranges': 'bytes' });
      res.end(body);
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  try {
    // 1. Pre-existing full-size .part with matching sidecar MUST NOT be published without verified HTTP response
    const out1 = path.join(tmpDir, 'full.bin');
    await fsp.writeFile(out1 + '.part', Buffer.alloc(body.length, 0xee));
    await fsp.writeFile(out1 + '.biodl-stream.json', JSON.stringify({
      mode: 'single-stream',
      url: `${baseUrl}/full-shortcut`,
      etag: '"full-v1"',
      size: body.length
    }));
    const r1 = await downloadSingleStream(`${baseUrl}/full-shortcut`, out1, {
      acceptRanges: true,
      expectedSize: body.length,
      etag: '"full-v1"'
    });
    assert.equal(r1.ok, true);
    assert.equal(fullShortcutHits, 1, 'full-size .part must not bypass HTTP download');
    assert.deepEqual(await fsp.readFile(out1), body);

    // 2a. Non-zero curl exit even after sending full bytes MUST NOT publish
    const out2 = path.join(tmpDir, 'nonzero.bin');
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/nonzero-after-full`, out2, {
        acceptRanges: false,
        expectedSize: body.length,
        maxAttempts: 1
      }),
      (e) => e.code === 'CURL_FAILED'
    );
    assert.equal(fs.existsSync(out2), false);

    // 2b. P1-1 regression: acceptRanges:true + maxAttempts:2 -> Attempt 1 sends full bytes then curl exits 18 ->
    //     Attempt 2 MUST NOT shortcut-publish full-size .part; it must discard unverified .part and re-fetch from byte 0!
    const out2b = path.join(tmpDir, 'nonzero-retry.bin');
    const r2b = await downloadSingleStream(`${baseUrl}/nonzero-after-full-retry`, out2b, {
      acceptRanges: true,
      expectedSize: body.length,
      etag: '"nz-retry-v1"',
      maxAttempts: 2
    });
    assert.equal(r2b.ok, true);
    assert.equal(nonzeroRetryHits, 2, 'attempt 2 must re-fetch from HTTP instead of shortcut-publishing attempt 1 full .part');
    assert.deepEqual(nonzeroRetryRanges, [null, null], 'attempt 2 must restart cleanly from byte 0 without Range header');
    assert.deepEqual(await fsp.readFile(out2b), body);

    // 3. Conflicting ETag on fresh 200 fails BEFORE writing
    const out3 = path.join(tmpDir, 'conflict.bin');
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/conflict-etag`, out3, {
        acceptRanges: true,
        expectedSize: body.length,
        etag: '"etag-A"'
      }),
      (e) => e.code === 'SOURCE_CHANGED'
    );
    assert.equal(fs.existsSync(out3), false);
    assert.equal(fs.existsSync(out3 + '.part'), false);

    // 4a. Fresh 200 missing ETag disables safe resume & does NOT write probe ETag into sidecar
    const out4 = path.join(tmpDir, 'noetag.bin');
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/no-etag-200`, out4, {
        acceptRanges: true,
        expectedSize: body.length,
        etag: '"probe-A"',
        maxAttempts: 1
      })
    );
    assert.equal(fs.existsSync(out4 + '.biodl-stream.json'), false, 'must not write stale probe ETag when 200 lacks ETag');

    // 4b. P1-2 blocking regression: existing valid version-A prefix + sidecar -> resume gets no-ETag 200 with data B ->
    //     paused halfway -> old version-A sidecar MUST already be deleted on disk BEFORE byte 0 was overwritten ->
    //     restarting when server is back on A MUST restart from byte 0 and produce exact A bytes (never B prefix + A suffix)!
    const out4b = path.join(tmpDir, 'revoke-sidecar.bin');
    await fsp.writeFile(out4b + '.part', body.subarray(0, 16 * 1024));
    await fsp.writeFile(out4b + '.biodl-stream.json', JSON.stringify({
      mode: 'single-stream',
      url: `${baseUrl}/revoke-sidecar`,
      etag: '"ver-A"',
      size: body.length
    }));
    const acRevoke = new AbortController();
    let wroteChunkB = false;
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/revoke-sidecar`, out4b, {
        acceptRanges: true,
        expectedSize: body.length,
        etag: '"ver-A"',
        signal: acRevoke.signal,
        writeFn: async (fd, buf, off, len, pos) => {
          const wr = await fd.write(buf, off, len, pos);
          wroteChunkB = true;
          acRevoke.abort();
          return wr;
        }
      }),
      (e) => e.code === 'PAUSED'
    );
    assert.equal(wroteChunkB, true, 'must have written at least one chunk of version B before pausing');
    assert.equal(fs.existsSync(out4b + '.biodl-stream.json'), false, 'old version-A sidecar MUST be revoked before overwriting byte 0 on no-ETag 200');
    assert.equal(fs.existsSync(out4b), false);

    revokeStage = 'serve-A';
    const r4b = await downloadSingleStream(`${baseUrl}/revoke-sidecar`, out4b, {
      acceptRanges: true,
      expectedSize: body.length,
      etag: '"ver-A"'
    });
    assert.equal(r4b.ok, true);
    assert.deepEqual(revokeRangesOnStage2, [null], 'restart after revoked sidecar must start from byte 0 without Range');
    assert.deepEqual(await fsp.readFile(out4b), body, 'published file must be pure version A without mixed B prefix');

    // 5. 412 on resume preserves existing verified .part & sidecar byte-for-byte
    const out5 = path.join(tmpDir, 'preserve412.bin');
    const prefix5 = body.subarray(0, 12345);
    const sidecar5 = JSON.stringify({
      mode: 'single-stream',
      url: `${baseUrl}/412-resume`,
      etag: '"etag-v1"',
      size: body.length
    });
    await fsp.writeFile(out5 + '.part', prefix5);
    await fsp.writeFile(out5 + '.biodl-stream.json', sidecar5);
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/412-resume`, out5, {
        acceptRanges: true,
        expectedSize: body.length,
        etag: '"etag-v1"'
      }),
      (e) => e.code === 'SOURCE_CHANGED'
    );
    assert.deepEqual(await fsp.readFile(out5 + '.part'), prefix5, '412 must preserve existing .part');
    assert.equal(await fsp.readFile(out5 + '.biodl-stream.json', 'utf8'), sidecar5, '412 must preserve sidecar');

    // 6. Sidecar size mismatch discards stale .part and re-downloads cleanly
    const out6 = path.join(tmpDir, 'sidemismatch.bin');
    fullShortcutHits = 0;
    await fsp.writeFile(out6 + '.part', Buffer.alloc(1024, 0xaa));
    await fsp.writeFile(out6 + '.biodl-stream.json', JSON.stringify({
      mode: 'single-stream',
      url: `${baseUrl}/full-shortcut`,
      etag: '"full-v1"',
      size: body.length + 999
    }));
    const r6 = await downloadSingleStream(`${baseUrl}/full-shortcut`, out6, {
      acceptRanges: true,
      expectedSize: body.length,
      etag: '"full-v1"'
    });
    assert.equal(r6.ok, true);
    assert.deepEqual(await fsp.readFile(out6), body);
  } finally {
    server.closeAllConnections();
    server.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('P1-3 & P1-4: writeChain drains before lock release on abort, disk error stops curl, short writes handled via writeAll, oversized .part rejected', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-p1-write-'));
  const body = crypto.randomBytes(128 * 1024);

  const server = http.createServer((req, res) => {
    if (req.url !== '/file' && req.url !== '/stream') {
      res.writeHead(404);
      res.end();
      return;
    }
    if (req.method === 'HEAD') {
      res.writeHead(200, { 'Content-Length': String(body.length), 'Accept-Ranges': 'bytes', 'ETag': '"wr-v1"' });
      res.end();
      return;
    }
    const m = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range || '');
    if (m) {
      const s = Number(m[1]), e = Number(m[2]);
      const slice = body.subarray(s, e + 1);
      res.writeHead(206, { 'Content-Range': `bytes ${s}-${e}/${body.length}`, 'Content-Length': String(slice.length), 'ETag': '"wr-v1"' });
      res.end(slice);
      return;
    }
    res.writeHead(200, { 'Content-Length': String(body.length), 'ETag': '"wr-v1"' });
    let off = 0;
    const pump = () => {
      if (off >= body.length || res.destroyed) return res.end();
      res.write(body.subarray(off, off + 16384));
      off += 16384;
      setTimeout(pump, 10);
    };
    pump();
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  try {
    // 1. Delayed write + immediate AbortSignal: write MUST finish strictly BEFORE lock is released!
    const out1 = path.join(tmpDir, 'abort-drain.bin');
    const ac = new AbortController();
    let writeFinished = false;
    let lockPresentWhenWriteFinished = false;
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/stream`, out1, {
        acceptRanges: false,
        expectedSize: body.length,
        signal: ac.signal,
        writeFn: async (fd, buf, off, len, pos) => {
          ac.abort();
          await new Promise((r) => setTimeout(r, 60));
          const res = await fd.write(buf, off, len, pos);
          writeFinished = true;
          lockPresentWhenWriteFinished = fs.existsSync(out1 + '.biodl-lock');
          return res;
        }
      }),
      (e) => e.code === 'PAUSED'
    );
    assert.equal(writeFinished, true);
    assert.equal(lockPresentWhenWriteFinished, true, 'lock must remain held until queued writes drain');
    assert.equal(fs.existsSync(out1 + '.biodl-lock'), false, 'lock must be released after drain');

    // 2. Disk write error stops curl immediately & leaves no published file
    const out2 = path.join(tmpDir, 'disk-err.bin');
    let writeCalls = 0;
    await assert.rejects(
      downloadSingleStream(`${baseUrl}/stream`, out2, {
        acceptRanges: false,
        expectedSize: body.length,
        writeFn: async () => {
          writeCalls++;
          throw new EngineError('ENOSPC', 'simulated disk full');
        }
      }),
      (e) => e.code === 'ENOSPC'
    );
    assert.equal(writeCalls, 1, 'no subsequent writes may execute after first disk error');
    assert.equal(fs.existsSync(out2), false);

    // 3. Short-write injection: partial bytesWritten loops to complete exact file; 0 bytesWritten fails with WRITE_FAILED
    const out3 = path.join(tmpDir, 'short-write.bin');
    let shortCalls = 0;
    const r3 = await downloadMultiSegment({
      url: `${baseUrl}/file`,
      output: out3,
      segments: 2,
      adaptive: false,
      chunkSize: 64 * 1024,
      writeFn: async (fd, buf, off, len, pos) => {
        shortCalls++;
        const sliceLen = Math.min(len, 10000); // force 7 writes per 64 KiB chunk!
        return fd.write(buf, off, sliceLen, pos);
      }
    });
    assert.equal(r3.ok, true);
    assert.ok(shortCalls > 10, `expected looped short writes, got ${shortCalls}`);
    assert.deepEqual(await fsp.readFile(out3), body);

    const outZero = path.join(tmpDir, 'zero-write.bin');
    await assert.rejects(
      downloadMultiSegment({
        url: `${baseUrl}/file`,
        output: outZero,
        segments: 1,
        adaptive: false,
        chunkSize: 64 * 1024,
        writeFn: async () => ({ bytesWritten: 0 })
      }),
      (e) => e.code === 'WRITE_FAILED'
    );
    const metaZero = JSON.parse(await fsp.readFile(outZero + '.biodl-meta.json', 'utf8'));
    assert.equal(metaZero.completed.some(Boolean), false, 'failed short write must not mark chunk completed');

    // 4. All chunk hashes valid + extra trailing bytes appended to .part -> never publishes oversized file!
    const out4 = path.join(tmpDir, 'trailing-extra.bin');
    const c0 = body.subarray(0, 64 * 1024);
    const c1 = body.subarray(64 * 1024);
    await fsp.writeFile(out4 + '.part', Buffer.concat([body, Buffer.from('EXTRA_TRAILING_GARBAGE')]));
    await fsp.writeFile(out4 + '.biodl-meta.json', JSON.stringify({
      version: 2,
      url: `${baseUrl}/file`,
      etag: '"wr-v1"',
      size: body.length,
      chunkSize: 64 * 1024,
      completed: [true, true],
      chunkHashes: [
        crypto.createHash('sha256').update(c0).digest('hex'),
        crypto.createHash('sha256').update(c1).digest('hex')
      ]
    }));
    const r4 = await downloadMultiSegment({
      url: `${baseUrl}/file`,
      output: out4,
      segments: 2,
      adaptive: false,
      chunkSize: 64 * 1024
    });
    assert.equal(r4.ok, true);
    assert.equal((await fsp.stat(out4)).size, body.length, 'must never publish oversized .part with trailing garbage');
    assert.deepEqual(await fsp.readFile(out4), body);
  } finally {
    server.closeAllConnections();
    server.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('P1-5 & P1-6: invalid chunkSize rejected before touching checkpoints; 206 0-0/0 rejected; HEAD 0 + chunked non-empty 200 & empty unknown-length 200 handled cleanly', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-p1-probe-'));
  const nonEmptyStream = Buffer.from('REAL_DATA_DESPITE_HEAD_ZERO_'.repeat(100));
  const cliBin = path.resolve(__dirname, '../bin/biodl-fetch.js');

  const server = http.createServer((req, res) => {
    if (req.url === '/bad-206-zero') {
      if (req.method === 'HEAD') { res.writeHead(200); res.end(); return; }
      res.writeHead(206, { 'Content-Range': 'bytes 0-0/0', 'Content-Length': '0' });
      res.end();
      return;
    }
    if (req.url === '/head-zero-nonempty') {
      if (req.method === 'HEAD') {
        // HEAD falsely says Content-Length: 0 without Accept-Ranges
        res.writeHead(200, { 'Content-Length': '0' });
        res.end();
        return;
      }
      // GET ignores Range and streams chunked non-empty 200 without Content-Length!
      res.writeHead(200, { 'Transfer-Encoding': 'chunked' });
      res.end(nonEmptyStream);
      return;
    }
    if (req.url === '/unknown-empty-200') {
      if (req.method === 'HEAD') { res.writeHead(200); res.end(); return; }
      res.writeHead(200, { 'Transfer-Encoding': 'chunked' });
      res.end();
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  try {
    // P1-5: invalid chunkSize in API & CLI must fail with INVALID_ARGS without creating output or deleting pre-existing checkpoint
    const outBad = path.join(tmpDir, 'bad-chunk.bin');
    await fsp.writeFile(outBad + '.part', 'keep-checkpoint');
    await fsp.writeFile(outBad + '.biodl-meta.json', '{"keep":true}');
    for (const badSize of [-999999, 0, NaN, 1.5]) {
      await assert.rejects(
        downloadMultiSegment({ url: `${baseUrl}/head-zero-nonempty`, output: outBad, chunkSize: badSize }),
        (e) => e.code === 'INVALID_ARGS'
      );
    }
    const cliBad = await execFileAsync(process.execPath, [
      cliBin, 'download', '--json', '--chunk-size=-999999', `${baseUrl}/head-zero-nonempty`, '-o', outBad
    ], { encoding: 'utf8' }).catch((e) => e);
    assert.equal(cliBad.code, 1);
    assert.match(cliBad.stderr, /INVALID_ARGS/);
    assert.equal(fs.existsSync(outBad), false);
    assert.equal(await fsp.readFile(outBad + '.part', 'utf8'), 'keep-checkpoint');
    assert.equal(await fsp.readFile(outBad + '.biodl-meta.json', 'utf8'), '{"keep":true}');

    // P1-6a: 206 bytes 0-0/0 rejected with RANGE_INVALID
    await assert.rejects(
      headProbe(`${baseUrl}/bad-206-zero`),
      (e) => e.code === 'RANGE_INVALID'
    );

    // P1-6b: HEAD Content-Length: 0 (no Accept-Ranges) + 200 chunked non-empty stream -> size: null, downloads FULL stream!
    const pNonEmpty = await headProbe(`${baseUrl}/head-zero-nonempty`);
    assert.equal(pNonEmpty.size, null, '200 without Content-Length must return size: null, never inherit HEAD size');
    assert.equal(pNonEmpty.acceptRanges, false);
    const outNonEmpty = path.join(tmpDir, 'nonempty.bin');
    const rNonEmpty = await downloadMultiSegment({ url: `${baseUrl}/head-zero-nonempty`, output: outNonEmpty });
    assert.equal(rNonEmpty.ok, true);
    assert.deepEqual(await fsp.readFile(outNonEmpty), nonEmptyStream);

    // P1-6c: unknown-length empty 200 creates and publishes 0-byte file cleanly (no ENOENT!)
    const outEmpty200 = path.join(tmpDir, 'empty200.bin');
    const rEmpty200 = await downloadMultiSegment({ url: `${baseUrl}/unknown-empty-200`, output: outEmpty200 });
    assert.equal(rEmpty200.ok, true);
    assert.equal(rEmpty200.size, 0);
    assert.equal((await fsp.stat(outEmpty200)).size, 0);
  } finally {
    server.closeAllConnections();
    server.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});

test('P2-1..P2-4: lock heartbeat updates JSON updatedAt, depth-3 corrupt->LOCK_ORPHAN / alive->LOCK_BUSY, backoff activeConnections===0, URL/chunkSize change rebuilds, CLI SIGTERM verify/repair exits non-zero', async () => {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'biodl-p2-test-'));
  const cliBin = path.resolve(__dirname, '../bin/biodl-fetch.js');
  try {
    // P2-1a: heartbeat refreshes JSON updatedAt
    const hbTarget = path.join(tmpDir, 'hb.bin');
    const hbLock = await acquireFileLock(hbTarget, { heartbeatIntervalMs: 30 });
    const firstJson = JSON.parse(await fsp.readFile(hbLock.lockPath, 'utf8'));
    await new Promise((r) => setTimeout(r, 80));
    const secondJson = JSON.parse(await fsp.readFile(hbLock.lockPath, 'utf8'));
    assert.notEqual(secondJson.updatedAt, firstJson.updatedAt, 'heartbeat must refresh lock JSON updatedAt');
    assert.equal(secondJson.token, firstJson.token);
    await hbLock.release();

    // P2-1b: depth-3 corrupt guard -> LOCK_ORPHAN; depth-3 alive guard -> LOCK_BUSY
    const d3Target = path.join(tmpDir, 'd3.bin');
    const dead1 = 999991, dead2 = 999992, dead3 = 999993;
    const oldTs = new Date(Date.now() - 3600000).toISOString();
    const lockPath = d3Target + '.biodl-lock';
    const g1 = `${lockPath}.reclaim.t0`;
    const g2 = `${g1}.r1`;
    const g3 = `${g2}.r2`;
    await fsp.writeFile(lockPath, JSON.stringify({ token: 't0', pid: dead1, host: os.hostname(), createdAt: oldTs, updatedAt: oldTs }));
    await fsp.writeFile(g1, JSON.stringify({ token: 'r1', pid: dead2, host: os.hostname(), targetToken: 't0', depth: 1 }));
    await fsp.writeFile(g2, JSON.stringify({ token: 'r2', pid: dead3, host: os.hostname(), targetToken: 't0', depth: 2 }));
    await fsp.writeFile(g3, '{corrupt json');
    await assert.rejects(
      acquireFileLock(d3Target, { isPidAlive: (p) => ![dead1, dead2, dead3].includes(p) }),
      (e) => e.code === 'LOCK_ORPHAN'
    );
    await fsp.writeFile(g3, JSON.stringify({ token: 'r3', pid: process.pid, host: os.hostname(), targetToken: 't0', depth: 3 }));
    await assert.rejects(
      acquireFileLock(d3Target, { isPidAlive: (p) => ![dead1, dead2, dead3].includes(p) }),
      (e) => e.code === 'LOCK_BUSY'
    );

    // P2-2 & P2-4: activeConnections===0 during 429 backoff; separate URL change & chunkSize change rebuild cleanly
    const data = crypto.randomBytes(128 * 1024);
    let hits429 = 0;
    const reqs = [];
    const server = http.createServer((req, res) => {
      if (req.url !== '/throttle-active' && req.url !== '/url-A' && req.url !== '/url-B') {
        res.writeHead(404);
        res.end();
        return;
      }
      if (req.url === '/throttle-active') {
        hits429++;
        if (hits429 === 1) {
          res.writeHead(429, { 'Retry-After': '1' });
          res.end('limit');
          return;
        }
        res.writeHead(206, { 'Content-Range': `bytes 0-1023/${data.length}`, 'Content-Length': '1024', 'ETag': '"ta-v1"' });
        res.end(data.subarray(0, 1024));
        return;
      }
      if (req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Length': String(data.length), 'Accept-Ranges': 'bytes', 'ETag': '"id-v1"' });
        res.end();
        return;
      }
      const m = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range || '');
      const s = Number(m[1]), e = Number(m[2]);
      reqs.push({ url: req.url, start: s, end: e });
      res.writeHead(206, { 'Content-Range': `bytes ${s}-${e}/${data.length}`, 'Content-Length': String(e - s + 1), 'ETag': '"id-v1"' });
      res.end(data.subarray(s, e + 1));
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    try {
      let activeNow = 0;
      let activeDuringRetry = -1;
      await fetchRange(`${baseUrl}/throttle-active`, 0, 1023, {
        onActiveChange: (d) => { activeNow += d; },
        onRetry: () => { activeDuringRetry = activeNow; }
      });
      assert.equal(activeDuringRetry, 0, 'activeConnections must be 0 during throttle backoff sleep');
      assert.equal(activeNow, 0);

      // P2-4 Control group (64 KiB): identical url, etag, size, chunkSize & valid disk bytes -> chunk 0 MUST be reused!
      const chunk0Hash64 = crypto.createHash('sha256').update(data.subarray(0, 64 * 1024)).digest('hex');
      const outCtrl64 = path.join(tmpDir, 'ctrl-64k.bin');
      await fsp.writeFile(outCtrl64 + '.part', Buffer.concat([data.subarray(0, 64 * 1024), Buffer.alloc(64 * 1024, 0)]));
      await fsp.writeFile(outCtrl64 + '.biodl-meta.json', JSON.stringify({
        version: 2,
        url: `${baseUrl}/url-A`,
        etag: '"id-v1"',
        size: data.length,
        chunkSize: 64 * 1024,
        completed: [true, false],
        chunkHashes: [chunk0Hash64, null]
      }));
      reqs.length = 0;
      await downloadMultiSegment({ url: `${baseUrl}/url-A`, output: outCtrl64, segments: 2, adaptive: false, chunkSize: 64 * 1024 });
      assert.equal(reqs.some((r) => r.start === 0), false, 'control group (matching identity) MUST reuse valid chunk 0');
      assert.equal(reqs.some((r) => r.start === 64 * 1024), true, 'control group must fetch missing chunk 1');
      assert.deepEqual(await fsp.readFile(outCtrl64), data);

      // P2-4a: Change ONLY url (/url-A -> /url-B) with exact valid chunk-0 bytes & matching hash -> chunk 0 MUST be re-fetched!
      const outUrl = path.join(tmpDir, 'url-change.bin');
      await fsp.writeFile(outUrl + '.part', Buffer.concat([data.subarray(0, 64 * 1024), Buffer.alloc(64 * 1024, 0)]));
      await fsp.writeFile(outUrl + '.biodl-meta.json', JSON.stringify({
        version: 2,
        url: `${baseUrl}/url-A`,
        etag: '"id-v1"',
        size: data.length,
        chunkSize: 64 * 1024,
        completed: [true, false],
        chunkHashes: [chunk0Hash64, null]
      }));
      reqs.length = 0;
      await downloadMultiSegment({ url: `${baseUrl}/url-B`, output: outUrl, segments: 2, adaptive: false, chunkSize: 64 * 1024 });
      assert.ok(reqs.some((r) => r.url === '/url-B' && r.start === 0), 'URL change alone must invalidate checkpoint and re-fetch chunk 0');
      assert.deepEqual(await fsp.readFile(outUrl), data);

      // P2-4 Control group (80 KiB on 128 KiB file -> totalChunks === 2): valid 80 KiB chunk 0 MUST be reused!
      const chunk0Hash80 = crypto.createHash('sha256').update(data.subarray(0, 80 * 1024)).digest('hex');
      const outCtrl80 = path.join(tmpDir, 'ctrl-80k.bin');
      await fsp.writeFile(outCtrl80 + '.part', Buffer.concat([data.subarray(0, 80 * 1024), Buffer.alloc(48 * 1024, 0)]));
      await fsp.writeFile(outCtrl80 + '.biodl-meta.json', JSON.stringify({
        version: 2,
        url: `${baseUrl}/url-A`,
        etag: '"id-v1"',
        size: data.length,
        chunkSize: 80 * 1024,
        completed: [true, false],
        chunkHashes: [chunk0Hash80, null]
      }));
      reqs.length = 0;
      await downloadMultiSegment({ url: `${baseUrl}/url-A`, output: outCtrl80, segments: 2, adaptive: false, chunkSize: 80 * 1024 });
      assert.equal(reqs.some((r) => r.start === 0), false, '80 KiB control group MUST reuse valid chunk 0');
      assert.equal(reqs.some((r) => r.start === 80 * 1024), true);
      assert.deepEqual(await fsp.readFile(outCtrl80), data);

      // P2-4b: Change ONLY meta.chunkSize (64 KiB vs requested 80 KiB) while keeping totalChunks===2 AND valid 80 KiB bytes/hash ->
      //        if candidate.chunkSize === chunkSize were removed, chunk 0 would wrongly be reused!
      const outCs = path.join(tmpDir, 'cs-change.bin');
      await fsp.writeFile(outCs + '.part', Buffer.concat([data.subarray(0, 80 * 1024), Buffer.alloc(48 * 1024, 0)]));
      await fsp.writeFile(outCs + '.biodl-meta.json', JSON.stringify({
        version: 2,
        url: `${baseUrl}/url-A`,
        etag: '"id-v1"',
        size: data.length,
        chunkSize: 64 * 1024,
        completed: [true, false],
        chunkHashes: [chunk0Hash80, null]
      }));
      reqs.length = 0;
      await downloadMultiSegment({ url: `${baseUrl}/url-A`, output: outCs, segments: 2, adaptive: false, chunkSize: 80 * 1024 });
      assert.ok(reqs.some((r) => r.start === 0 && r.end === 80 * 1024 - 1), 'chunkSize change alone must invalidate checkpoint and re-fetch chunk 0');
      assert.deepEqual(await fsp.readFile(outCs), data);
    } finally {
      server.closeAllConnections();
      server.close();
    }

    // Extra regression (--expected-size=0): verifyFile & CLI must distinguish expectedSize=0 from unset!
    const emptyFile = path.join(tmpDir, 'zero.bin');
    const nonEmptyFile = path.join(tmpDir, 'nonzero-size.bin');
    await fsp.writeFile(emptyFile, Buffer.alloc(0));
    await fsp.writeFile(nonEmptyFile, Buffer.from('non-empty-payload'));
    const vZeroOk = await verifyFile(emptyFile, { expectedSize: 0 });
    assert.equal(vZeroOk.ok, true);
    assert.equal(vZeroOk.totalBytes, 0);
    const vZeroBad = await verifyFile(nonEmptyFile, { expectedSize: 0 });
    assert.equal(vZeroBad.ok, false);
    assert.deepEqual(vZeroBad.sizeMismatch, { expected: 0, actual: 17 });
    const cliZeroOk = await execFileAsync(process.execPath, [
      cliBin, 'verify', emptyFile, '--expected-size=0', '--json'
    ], { encoding: 'utf8' });
    assert.equal(JSON.parse(cliZeroOk.stdout).ok, true);
    const cliZeroBad = await execFileAsync(process.execPath, [
      cliBin, 'verify', nonEmptyFile, '--expected-size=0', '--json'
    ], { encoding: 'utf8' }).catch((e) => e);
    assert.equal(cliZeroBad.code, 2, 'CLI verify --expected-size=0 on non-empty file must exit 2');
    const cliZeroBadJson = JSON.parse(cliZeroBad.stdout);
    assert.equal(cliZeroBadJson.ok, false);
    assert.deepEqual(cliZeroBadJson.sizeMismatch, { expected: 0, actual: 17 });

    // P2-3: verifyFile & repairFile honor AbortSignal, and CLI SIGTERM during verify (valid MD5!) & repair (during local initialVerify!)
    //       deterministically exits with code===1, sig===null, stderr JSON code==='PAUSED', and leaves target file untouched!
    const preAborted = new AbortController();
    preAborted.abort();
    await assert.rejects(verifyFile(nonEmptyFile, { signal: preAborted.signal }), (e) => e.code === 'PAUSED');
    await assert.rejects(
      repairFile({ filePath: nonEmptyFile, url: 'http://127.0.0.1:1/never', signal: preAborted.signal }),
      (e) => e.code === 'PAUSED'
    );

    // P2-3a: Synchronized CLI `verify` SIGTERM via POSIX FIFO barrier with EXACT VALID MD5 (ignoring SIGTERM would exit 0!)
    const validStreamBuf = crypto.randomBytes(64 * 1024);
    const validStreamMd5 = crypto.createHash('md5').update(validStreamBuf).digest('hex');
    const validRegular = path.join(tmpDir, 'valid-regular.bin');
    await fsp.writeFile(validRegular, validStreamBuf);
    const verifyCtrl = await execFileAsync(process.execPath, [
      cliBin, 'verify', '--json', '--format=raw', `--md5=${validStreamMd5}`, validRegular
    ], { encoding: 'utf8' });
    assert.equal(JSON.parse(verifyCtrl.stdout).ok, true);

    const fifoPath = path.join(tmpDir, 'verify-sync.fifo');
    const mk = spawnSync('mkfifo', [fifoPath], { encoding: 'utf8' });
    assert.equal(mk.status, 0, mk.stderr);
    const verifyChild = spawn(process.execPath, [
      cliBin, 'verify', '--json', '--format=raw', `--md5=${validStreamMd5}`, fifoPath
    ], { stdio: ['ignore', 'pipe', 'pipe'] });
    let verifyStderr = '';
    verifyChild.stderr.on('data', (d) => { verifyStderr += d.toString('utf8'); });
    let verifyExited = false;
    const verifyExitPromise = new Promise((resolve) => {
      verifyChild.once('close', (code, sig) => {
        verifyExited = true;
        resolve({ code, sig });
      });
    });
    // Opening FIFO O_WRONLY blocks until child enters computeHashes() & opens FIFO O_RDONLY (proving Node & SIGTERM handler are live!)
    const fifoFd = await fsp.open(fifoPath, 'w');
    try {
      await fifoFd.write(validStreamBuf.subarray(0, 32 * 1024));
      verifyChild.kill('SIGTERM');
      // If child wrongly ignored SIGTERM, feed the rest + close so it completes with valid MD5 & exits 0 (failing the test!).
      const fallbackTimer = setTimeout(async () => {
        if (!verifyExited) {
          try { await fifoFd.write(validStreamBuf.subarray(32 * 1024)); } catch (_) {}
          try { await fifoFd.close(); } catch (_) {}
        }
      }, 250);
      const exitInfo = await verifyExitPromise;
      clearTimeout(fallbackTimer);
      assert.equal(exitInfo.code, 1, `CLI verify SIGTERM must exit cleanly with code 1 (got ${JSON.stringify(exitInfo)}, stderr=${verifyStderr})`);
      assert.equal(exitInfo.sig, null, 'CLI verify SIGTERM must be caught, not default signal termination');
      assert.equal(JSON.parse(verifyStderr.trim()).code, 'PAUSED');
    } finally {
      await fifoFd.close().catch(() => {});
    }

    // P2-3b: CLI `repair` SIGTERM strictly AFTER HEAD succeeds and DURING local initialVerify (before any GET Range fetch!)
    const oneBlock = makeBgzfBlock(Buffer.from('ACGT'.repeat(8192))); // 32 KiB uncompressed -> ~81B compressed
    const bgzfParts = [];
    for (let i = 0; i < 10000; i++) bgzfParts.push(oneBlock);
    bgzfParts.push(Buffer.from(BGZF_EOF_HEX, 'hex'));
    const validLargeBam = Buffer.concat(bgzfParts);
    const validLargeBamMd5 = crypto.createHash('md5').update(validLargeBam).digest('hex');
    const corruptLargeBam = Buffer.from(validLargeBam);
    // Corrupt the last data block so an un-interrupted repair would fetch & succeed with exit 0!
    const lastBlockStart = oneBlock.length * 9999;
    corruptLargeBam[lastBlockStart + 22] ^= 0xff;
    const corruptLargePath = path.join(tmpDir, 'large-sigterm.bam');
    await fsp.writeFile(corruptLargePath, corruptLargeBam);

    let repairHeadCount = 0;
    let repairGetCount = 0;
    let repairChildRef = null;
    const fastHeadRepairServer = http.createServer((req, res) => {
      if (req.url !== '/large.bam') {
        res.writeHead(404);
        res.end();
        return;
      }
      if (req.method === 'HEAD') {
        repairHeadCount++;
        res.writeHead(200, {
          'Content-Length': String(validLargeBam.length),
          'Accept-Ranges': 'bytes',
          'ETag': '"rep-sig-v1"'
        });
        res.on('finish', () => {
          // HEAD completed; child enters local initialVerify (~600ms+) within a few ms -> fire SIGTERM squarely inside initialVerify!
          setTimeout(() => {
            try { repairChildRef?.kill('SIGTERM'); } catch (_) {}
          }, 60);
        });
        res.end();
        return;
      }
      repairGetCount++;
      const m = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range || '');
      const s = m ? Number(m[1]) : 0;
      const e = m ? Number(m[2]) : validLargeBam.length - 1;
      const slice = validLargeBam.subarray(s, e + 1);
      res.writeHead(206, {
        'Content-Range': `bytes ${s}-${e}/${validLargeBam.length}`,
        'Content-Length': String(slice.length),
        'Accept-Ranges': 'bytes',
        'ETag': '"rep-sig-v1"'
      });
      res.end(slice);
    });
    await new Promise((r) => fastHeadRepairServer.listen(0, '127.0.0.1', r));
    try {
      const repairChild = spawn(process.execPath, [
        cliBin, 'repair', '--json', corruptLargePath,
        `--url=http://127.0.0.1:${fastHeadRepairServer.address().port}/large.bam`,
        `--md5=${validLargeBamMd5}`
      ], { stdio: ['ignore', 'pipe', 'pipe'] });
      repairChildRef = repairChild;
      let repairStderr = '';
      repairChild.stderr.on('data', (d) => { repairStderr += d.toString('utf8'); });
      const repairExit = await new Promise((resolve) => repairChild.once('close', (code, sig) => resolve({ code, sig })));
      assert.equal(repairHeadCount, 1, 'HEAD probe must have completed before SIGTERM');
      assert.equal(repairGetCount, 0, 'SIGTERM must abort during local initialVerify before any GET Range patch');
      assert.equal(repairExit.code, 1, `CLI repair SIGTERM must exit cleanly with code 1 (got ${JSON.stringify(repairExit)}, stderr=${repairStderr})`);
      assert.equal(repairExit.sig, null, 'CLI repair SIGTERM must be caught, not default signal termination');
      assert.equal(JSON.parse(repairStderr.trim()).code, 'PAUSED');
      assert.equal(fs.existsSync(corruptLargePath + '.biodl-repair-bak'), false, 'no backup file should remain');
      assert.deepEqual(await fsp.readFile(corruptLargePath), corruptLargeBam, 'aborted repair must leave target file untouched');
    } finally {
      fastHeadRepairServer.closeAllConnections();
      fastHeadRepairServer.close();
    }

    // P2-3c: In-process repairFile aborted DURING Range patch fetch rolls back backup cleanly and leaves original bytes intact!
    const smallB1 = makeBgzfBlock(Buffer.from('BAM\x01' + 'Q'.repeat(4000)));
    const smallB2 = makeBgzfBlock(Buffer.from('BLOCK2_' + 'W'.repeat(4000)));
    const smallValidBam = Buffer.concat([smallB1, smallB2, Buffer.from(BGZF_EOF_HEX, 'hex')]);
    const smallCorruptBam = Buffer.from(smallValidBam);
    smallCorruptBam[smallB1.length + 22] ^= 0xff;
    const smallCorruptPath = path.join(tmpDir, 'mid-patch-abort.bam');
    await fsp.writeFile(smallCorruptPath, smallCorruptBam);
    const acPatch = new AbortController();
    const patchAbortServer = http.createServer((req, res) => {
      if (req.url !== '/small.bam') {
        res.writeHead(404);
        res.end();
        return;
      }
      if (req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Length': String(smallValidBam.length), 'Accept-Ranges': 'bytes', 'ETag': '"patch-ab-v1"' });
        res.end();
        return;
      }
      // Abort while GET Range patch is in flight (after backup was created!)
      acPatch.abort();
      const t = setTimeout(() => { res.writeHead(500); res.end(); }, 500);
      res.on('close', () => clearTimeout(t));
    });
    await new Promise((r) => patchAbortServer.listen(0, '127.0.0.1', r));
    try {
      await assert.rejects(
        repairFile({
          filePath: smallCorruptPath,
          url: `http://127.0.0.1:${patchAbortServer.address().port}/small.bam`,
          format: 'bam',
          signal: acPatch.signal
        }),
        (e) => e.code === 'PAUSED'
      );
      assert.equal(fs.existsSync(smallCorruptPath + '.biodl-repair-bak'), false, 'rollback must remove backup file');
      assert.deepEqual(await fsp.readFile(smallCorruptPath), smallCorruptBam, 'rollback must restore exact original bytes');
    } finally {
      patchAbortServer.closeAllConnections();
      patchAbortServer.close();
    }
  } finally {
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});
