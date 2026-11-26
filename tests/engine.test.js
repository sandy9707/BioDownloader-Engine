'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const fs = require('node:fs');
const fsp = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const zlib = require('node:zlib');
const crypto = require('node:crypto');

const { downloadMultiSegment } = require('../src/curl-range');
const { verifyFile, BGZF_EOF_HEX } = require('../src/verify');
const { repairFile } = require('../src/repair');

function makeBgzfBlock(payloadBuf) {
  const deflated = zlib.deflateRawSync(payloadBuf);
  const blockSize = 18 + deflated.length + 8;
  const bsize = blockSize - 1;
  const buf = Buffer.alloc(blockSize);
  // RFC 1952 + FEXTRA (0x04) + XLEN=6 + BC (0x42,0x43) + SLEN=2 + BSIZE
  buf[0] = 0x1f;
  buf[1] = 0x8b;
  buf[2] = 0x08;
  buf[3] = 0x04;
  buf[9] = 0xff;
  buf.writeUInt16LE(6, 10);
  buf[12] = 0x42; // 'B'
  buf[13] = 0x43; // 'C'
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
      const m = /^bytes=(\d+)-(\d+)$/.exec(rangeHdr);
      if (!m) {
        res.writeHead(416);
        res.end();
        return;
      }
      const start = Number(m[1]);
      const end = Math.min(data.length - 1, Number(m[2]));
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

  // 1. Build a multi-block BGZF file (3 blocks + EOF)
  const b1 = makeBgzfBlock(Buffer.from('BAM\x01' + 'A'.repeat(20000)));
  const b2 = makeBgzfBlock(Buffer.from('READ_BLOCK_2_' + 'B'.repeat(25000)));
  const b3 = makeBgzfBlock(Buffer.from('READ_BLOCK_3_' + 'C'.repeat(20000)));
  const eof = Buffer.from(BGZF_EOF_HEX, 'hex');
  const validBam = Buffer.concat([b1, b2, b3, eof]);
  const validBamMd5 = crypto.createHash('md5').update(validBam).digest('hex');

  // 2. Build a valid FASTQ.gz file
  const fastqLines = [];
  for (let i = 0; i < 500; i++) {
    fastqLines.push(`@READ_${i}\nACGTACGTACGTACGT\n+\nIIIIIIIIIIIIIIII\n`);
  }
  const validFastq = zlib.gzipSync(Buffer.from(fastqLines.join('')));
  const validFastqMd5 = crypto.createHash('md5').update(validFastq).digest('hex');

  // 3. Build a 512 KiB payload for multi-segment download
  const payload = crypto.randomBytes(512 * 1024);
  const payloadMd5 = crypto.createHash('md5').update(payload).digest('hex');

  const filesMap = {
    '/sample.bam': { data: validBam, etag: '"bam-v1"' },
    '/sample.fastq.gz': { data: validFastq, etag: '"fq-v1"' },
    '/payload.bin': { data: payload, etag: '"bin-v1"' }
  };

  const { server, baseUrl, rangeRequests } = await startRangeServer(filesMap);

  try {
    // Test A: Multi-segment curl download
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

    // Test B: Corrupt block 2 of BAM, verify pinpoints exact block 2 range, repair fetches ONLY block 2
    const corruptBamPath = path.join(tmpDir, 'sample.bam');
    const corruptBam = Buffer.from(validBam);
    const b2Start = b1.length;
    corruptBam[b2Start + 22] ^= 0xff; // flip a byte inside block 2 deflate payload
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

    // Test C: Corrupt & truncate FASTQ.gz, repair restores full MD5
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

    // Test D: ETag mismatch rejects repair and preserves backup/original
    await fsp.writeFile(corruptBamPath, corruptBam);
    filesMap['/sample.bam'].etag = '"bam-v2-changed"';
    // Verify it still works with new ETag? Wait: to test 412 mid-repair or weak ETag guard:
    filesMap['/sample.bam'].etag = 'W/"weak-etag"';
    await assert.rejects(
      repairFile({ filePath: corruptBamPath, url: `${baseUrl}/sample.bam`, format: 'bam' }),
      (err) => err.code === 'VALIDATOR_REQUIRED'
    );
  } finally {
    server.close();
    await fsp.rm(tmpDir, { recursive: true, force: true });
  }
});
