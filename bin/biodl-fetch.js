#!/usr/bin/env node
'use strict';

const pkg = require('../package.json');
const { EngineError, headProbe, downloadMultiSegment } = require('../src/curl-range');
const { verifyFile } = require('../src/verify');
const { repairFile } = require('../src/repair');

const BOOLEAN_FLAGS = new Set([
  'version',
  'help',
  'json',
  'adaptive',
  'no-adaptive',
  'resume',
  'no-resume',
  'force',
  'ipv4',
  'no-proxy',
  'backup',
  'no-backup'
]);

const VALUE_FLAGS = new Set([
  'segments',
  'chunk-size',
  'proxy',
  'format',
  'md5',
  'expected-size',
  'url',
  'max-patch-bytes',
  'ca-certificate',
  'cacert',
  'output',
  'curl-binary'
]);

const SHORT_BOOLEAN_MAP = {
  '-v': 'version',
  '-h': 'help',
  '-4': 'ipv4'
};

const SHORT_VALUE_MAP = {
  '-o': 'output'
};

function parseArgs(argv) {
  const positional = [];
  const flags = {};
  let afterDoubleDash = false;

  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (afterDoubleDash) {
      positional.push(a);
      continue;
    }
    if (a === '--') {
      afterDoubleDash = true;
      continue;
    }
    if (SHORT_BOOLEAN_MAP[a]) {
      flags[SHORT_BOOLEAN_MAP[a]] = true;
      continue;
    }
    if (SHORT_VALUE_MAP[a]) {
      if (i + 1 >= argv.length) {
        throw new EngineError('INVALID_ARGS', `参数 ${a} 缺少取值`);
      }
      flags[SHORT_VALUE_MAP[a]] = argv[++i];
      continue;
    }
    if (a.startsWith('--')) {
      const eqIdx = a.indexOf('=');
      const key = eqIdx >= 0 ? a.slice(2, eqIdx) : a.slice(2);
      const inlineVal = eqIdx >= 0 ? a.slice(eqIdx + 1) : undefined;
      if (BOOLEAN_FLAGS.has(key)) {
        if (inlineVal !== undefined) {
          if (inlineVal === 'true' || inlineVal === '1') flags[key] = true;
          else if (inlineVal === 'false' || inlineVal === '0') flags[key] = false;
          else throw new EngineError('INVALID_ARGS', `布尔参数 --${key} 取值无效: ${inlineVal}`);
        } else {
          flags[key] = true;
        }
        continue;
      }
      if (VALUE_FLAGS.has(key)) {
        if (inlineVal !== undefined) {
          flags[key] = inlineVal;
        } else {
          if (i + 1 >= argv.length) {
            throw new EngineError('INVALID_ARGS', `参数 --${key} 缺少取值`);
          }
          flags[key] = argv[++i];
        }
        continue;
      }
      throw new EngineError('INVALID_ARGS', `未知参数: --${key}`);
    }
    if (a.startsWith('-') && a.length > 1) {
      throw new EngineError('INVALID_ARGS', `未知短参数: ${a}`);
    }
    positional.push(a);
  }
  return { positional, flags };
}

function printHelp() {
  console.log(`biodl-fetch v${pkg.version} — BioDownloader 专属 CURL 多分段下载与断点修复内核

用法:
  biodl-fetch download <URL> -o <PATH> [--segments 16] [--adaptive|--no-adaptive] [--chunk-size 4194304] [--proxy URL|--no-proxy] [-4|--ipv4] [--ca-certificate PATH] [--resume|--no-resume] [--force] [--json]
  biodl-fetch probe <URL> [--proxy URL|--no-proxy] [-4|--ipv4] [--ca-certificate PATH] [--json]
  biodl-fetch verify <FILE> [--format auto|bgzf|bam|fastq|gzip|sra] [--md5 HEX] [--expected-size BYTES] [--json]
  biodl-fetch repair <FILE> --url <URL> [--format auto|bgzf|bam|fastq|gzip|sra] [--md5 HEX] [--proxy URL|--no-proxy] [-4|--ipv4] [--ca-certificate PATH] [--max-patch-bytes 67108864] [--no-backup] [--json]
  biodl-fetch --version
`);
}

function parsePositiveInt(raw, name, { allowZero = false } = {}) {
  const s = String(raw ?? '').trim();
  if (!/^\d+$/.test(s)) {
    throw new EngineError('INVALID_ARGS', `参数 --${name} 必须为${allowZero ? '非负' : '正'}整数: ${raw}`);
  }
  const n = Number(s);
  if (!Number.isSafeInteger(n) || (allowZero ? n < 0 : n <= 0)) {
    throw new EngineError('INVALID_ARGS', `参数 --${name} 超出安全整数范围: ${raw}`);
  }
  return n;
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

  const controller = new AbortController();
  const onSignal = () => controller.abort();
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);

  const commonNet = {
    proxy: flags['no-proxy'] ? null : (flags.proxy || null),
    ipv4Only: Boolean(flags.ipv4),
    caCertificate: flags['ca-certificate'] || flags.cacert || null,
    curlBinary: flags['curl-binary'] || 'curl',
    signal: controller.signal
  };

  let result;
  try {
    if (cmd === 'probe') {
      const url = positional[1];
      if (!url) throw new EngineError('INVALID_ARGS', '缺少 URL');
      result = await headProbe(url, commonNet);
    } else if (cmd === 'download') {
      const url = positional[1];
      const output = flags.output;
      if (!url || !output) throw new EngineError('INVALID_ARGS', '用法: biodl-fetch download <URL> -o <PATH>');
      const adaptive = flags['no-adaptive'] ? false : flags.adaptive !== false;
      const resume = flags['no-resume'] ? false : flags.resume !== false;
      result = await downloadMultiSegment({
        url,
        output,
        segments: flags.segments !== undefined ? parsePositiveInt(flags.segments, 'segments') : 16,
        adaptive,
        chunkSize: flags['chunk-size'] !== undefined ? parsePositiveInt(flags['chunk-size'], 'chunk-size') : 4 * 1024 * 1024,
        resume,
        force: Boolean(flags.force),
        ...commonNet,
        onProgress: (p) => {
          if (!flags.json && p.totalBytes > 0) {
            const pct = ((p.completedBytes / p.totalBytes) * 100).toFixed(1);
            process.stdout.write(`\r下载进度: ${pct}% (${p.completedBytes}/${p.totalBytes}, conn=${p.connections || 1})`);
          }
        }
      });
      if (!flags.json) process.stdout.write('\n');
    } else if (cmd === 'verify') {
      const file = positional[1];
      if (!file) throw new EngineError('INVALID_ARGS', '用法: biodl-fetch verify <FILE>');
      result = await verifyFile(file, {
        format: flags.format || 'auto',
        md5: flags.md5 || null,
        expectedSize: flags['expected-size'] !== undefined ? parsePositiveInt(flags['expected-size'], 'expected-size', { allowZero: true }) : null,
        signal: controller.signal
      });
    } else if (cmd === 'repair') {
      const file = positional[1];
      const url = flags.url;
      if (!file || !url) throw new EngineError('INVALID_ARGS', '用法: biodl-fetch repair <FILE> --url <URL>');
      const backup = flags['no-backup'] ? false : flags.backup !== false;
      result = await repairFile({
        filePath: file,
        url,
        format: flags.format || 'auto',
        md5: flags.md5 || null,
        maxPatchBytes: flags['max-patch-bytes'] !== undefined ? parsePositiveInt(flags['max-patch-bytes'], 'max-patch-bytes') : 64 * 1024 * 1024,
        backup,
        ...commonNet
      });
    } else {
      throw new EngineError('INVALID_ARGS', `未知子命令: ${cmd}`);
    }
  } finally {
    process.off('SIGINT', onSignal);
    process.off('SIGTERM', onSignal);
  }

  console.log(JSON.stringify(result, null, 2));
  if (result && result.ok === false) process.exitCode = 2;
}

if (require.main === module) {
  main().catch((err) => {
    console.error(JSON.stringify({ ok: false, code: err.code || 'ERROR', error: err.message, detail: err.detail || null }));
    process.exit(1);
  });
}

module.exports = { parseArgs };
