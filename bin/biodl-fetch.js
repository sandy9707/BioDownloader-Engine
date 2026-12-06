#!/usr/bin/env node
'use strict';

const pkg = require('../package.json');
const { headProbe, downloadMultiSegment } = require('../src/curl-range');
const { verifyFile } = require('../src/verify');
const { repairFile } = require('../src/repair');

function parseArgs(argv) {
  const positional = [];
  const flags = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--version' || a === '-v') {
      flags.version = true;
    } else if (a === '--help' || a === '-h') {
      flags.help = true;
    } else if (a.startsWith('--')) {
      const key = a.slice(2);
      const next = argv[i + 1];
      if (next !== undefined && !next.startsWith('-')) {
        flags[key] = next;
        i++;
      } else {
        flags[key] = true;
      }
    } else if (a === '-o' && argv[i + 1]) {
      flags.output = argv[++i];
    } else {
      positional.push(a);
    }
  }
  return { positional, flags };
}

function printHelp() {
  console.log(`biodl-fetch v${pkg.version} — BioDownloader 专属 CURL 多分段下载与断点修复内核

用法:
  biodl-fetch download <URL> -o <PATH> [--segments 16] [--adaptive|--no-adaptive] [--chunk-size 4194304] [--proxy URL] [--resume] [--json]
  biodl-fetch probe <URL> [--proxy URL] [--json]
  biodl-fetch verify <FILE> [--format auto|bgzf|bam|fastq|gzip|sra] [--md5 HEX] [--expected-size BYTES] [--json]
  biodl-fetch repair <FILE> --url <URL> [--format auto|bgzf|bam|fastq|gzip|sra] [--md5 HEX] [--proxy URL] [--max-patch-bytes 67108864] [--json]
  biodl-fetch --version
`);
}

async function main() {
  const { positional, flags } = parseArgs(process.argv.slice(2));
  if (flags.version) {
    console.log(flags.json ? JSON.stringify({ name: pkg.name, version: pkg.version }) : `biodl-fetch ${pkg.version}`);
    return;
  }
  const cmd = positional[0];
  if (!cmd || flags.help) {
    printHelp();
    return;
  }

  let result;
  if (cmd === 'probe') {
    const url = positional[1];
    if (!url) throw new Error('缺少 URL');
    result = await headProbe(url, { proxy: flags.proxy });
  } else if (cmd === 'download') {
    const url = positional[1];
    const output = flags.output || flags.o;
    if (!url || !output) throw new Error('用法: biodl-fetch download <URL> -o <PATH>');
    result = await downloadMultiSegment({
      url,
      output,
      segments: flags.segments ? Number(flags.segments) : 16,
      adaptive: flags['no-adaptive'] ? false : flags.adaptive !== 'false',
      chunkSize: flags['chunk-size'] ? Number(flags['chunk-size']) : 4 * 1024 * 1024,
      proxy: flags.proxy || null,
      resume: flags.resume !== 'false',
      force: Boolean(flags.force),
      onProgress: (p) => {
        if (!flags.json) {
          const pct = ((p.completedBytes / p.totalBytes) * 100).toFixed(1);
          process.stdout.write(`\r下载进度: ${pct}% (${p.completedBytes}/${p.totalBytes}, conn=${p.connections || 1})`);
        }
      }
    });
    if (!flags.json) process.stdout.write('\n');
  } else if (cmd === 'verify') {
    const file = positional[1];
    if (!file) throw new Error('用法: biodl-fetch verify <FILE>');
    result = await verifyFile(file, {
      format: flags.format || 'auto',
      md5: flags.md5 || null,
      expectedSize: flags['expected-size'] ? Number(flags['expected-size']) : null
    });
  } else if (cmd === 'repair') {
    const file = positional[1];
    const url = flags.url;
    if (!file || !url) throw new Error('用法: biodl-fetch repair <FILE> --url <URL>');
    result = await repairFile({
      filePath: file,
      url,
      format: flags.format || 'auto',
      md5: flags.md5 || null,
      proxy: flags.proxy || null,
      maxPatchBytes: flags['max-patch-bytes'] ? Number(flags['max-patch-bytes']) : 64 * 1024 * 1024,
      backup: flags.backup !== 'false'
    });
  } else {
    throw new Error(`未知子命令: ${cmd}`);
  }

  console.log(JSON.stringify(result, null, 2));
  if (result && result.ok === false) process.exitCode = 2;
}

main().catch((err) => {
  console.error(JSON.stringify({ ok: false, code: err.code || 'ERROR', error: err.message, detail: err.detail || null }));
  process.exit(1);
});
