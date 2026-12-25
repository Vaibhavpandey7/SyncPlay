#!/usr/bin/env node
'use strict';

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const dns = require('node:dns').promises;
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const {
  buildDownloadAttempts,
  buildYtdlpArgs
} = require('../lib/youtubeDownloader');

const TEST_VIDEO_ID = 'dQw4w9WgXcQ';
const TEST_VIDEO_URL = `https://www.youtube.com/watch?v=${TEST_VIDEO_ID}`;

function parseNodeMajor(versionStr) {
  const match = String(versionStr || '').match(/^v?(\d+)\./);
  return match ? parseInt(match[1], 10) : 0;
}

function runYtdlp(args, timeoutMs = 15000) {
  return spawnSync('yt-dlp', args, {
    encoding: 'utf-8',
    timeout: timeoutMs
  });
}

async function main() {
  let failed = false;

  console.log('=== SyncPlay yt-dlp & Configuration Verification ===');

  // 1. Check yt-dlp binary & version
  const verRes = runYtdlp(['--version'], 5000);
  if (verRes.error || verRes.status !== 0) {
    console.error('[FAIL] yt-dlp binary check failed:', verRes.error ? verRes.error.message : verRes.stderr.trim());
    process.exit(1);
  }
  const ytdlpVersion = (verRes.stdout || '').trim();
  console.log(`[PASS] yt-dlp version: ${ytdlpVersion}`);

  // 2. Check Node.js version vs yt-dlp >= 22.0.0 requirement (container node:22-slim)
  const nodeVersion = process.version;
  const nodeMajor = parseNodeMajor(nodeVersion);
  if (nodeMajor < 22) {
    console.log(
      `[INFO] Local Node.js is ${nodeVersion} (< 22.0.0). yt-dlp requires Node >= 22.0.0 for EJS runtime; ` +
      'production container uses node:22-slim (verified in Dockerfile). Continuing without failing on local Node version.'
    );
  } else {
    console.log(`[PASS] Node.js version ${nodeVersion} meets yt-dlp >= 22.0.0 requirement.`);
  }

  // Verify Dockerfile baseline
  const dockerfilePath = path.join(__dirname, '..', 'Dockerfile');
  if (fs.existsSync(dockerfilePath)) {
    const dockerfile = fs.readFileSync(dockerfilePath, 'utf-8');
    assert.match(dockerfile, /FROM\s+node:22-slim/i, 'Dockerfile must use node:22-slim');
    if (/yt-dlp/i.test(dockerfile)) {
      assert.match(dockerfile, /curl\s+-fsSL\s+https:\/\/github\.com\/yt-dlp\/yt-dlp\/releases\/latest\/download\/yt-dlp/, 'Dockerfile must fetch latest yt-dlp with curl -fsSL when bundling yt-dlp');
      console.log('[PASS] Dockerfile uses node:22-slim and curl -fsSL latest yt-dlp.');
    } else {
      console.log('[PASS] Dockerfile uses node:22-slim (slimmed for cloud_safe mode without yt-dlp).');
    }
  }

  // 3. Validate buildDownloadAttempts + buildYtdlpArgs matrix against R1/R3 invariants
  const loggerStub = { log() {}, warn() {}, error() {} };
  const matrix = [
    { name: 'authenticated file cookies', input: { hasCookies: true, hasAuthCookies: true, fromBrowser: false } },
    { name: 'browser cookies', input: { hasCookies: false, hasAuthCookies: false, fromBrowser: 'chrome' } },
    { name: 'cookies file lacking auth cookies', input: { hasCookies: true, hasAuthCookies: false, fromBrowser: false } },
    { name: 'unauthenticated default', input: { hasCookies: false, hasAuthCookies: false, fromBrowser: false } }
  ];

  const tmpCookieFile = path.join(os.tmpdir(), `syncplay-verify-cookies-${process.pid}.txt`);
  fs.writeFileSync(tmpCookieFile, '# Netscape HTTP Cookie File\n', 'utf-8');

  try {
    for (const entry of matrix) {
      const attempts = buildDownloadAttempts({ ...entry.input, logger: loggerStub });
      assert.ok(attempts.length > 0, `${entry.name}: must yield at least one attempt`);

      for (const attempt of attempts) {
        const clients = attempt.client.split(',').map(c => c.trim());
        if (clients.includes('android') || clients.includes('ios')) {
          assert.equal(attempt.useCookies, false, `${entry.name}: android/ios must NEVER pair with useCookies=true`);
          assert.equal(Boolean(attempt.fromBrowser), false, `${entry.name}: android/ios must NEVER pair with fromBrowser`);
        }

        const args = buildYtdlpArgs({
          videoId: TEST_VIDEO_ID,
          outTemplate: path.join(os.tmpdir(), 'syncplay-verify-%(id)s.%(ext)s'),
          client: attempt.client,
          cookiesFile: attempt.useCookies && !attempt.fromBrowser ? tmpCookieFile : null,
          fromBrowser: attempt.fromBrowser || false,
          ffmpegBin: '/usr/bin/ffmpeg',
          nodePath: process.execPath
        });

        assert.ok(!args.includes('--no-write-cookies'), 'Generated args must never include invalid --no-write-cookies');
        assert.ok(args.includes('--ffmpeg-location'), 'Generated args must include --ffmpeg-location');
        assert.ok(args.includes('--js-runtimes'), 'Generated args must include --js-runtimes');
        if (attempt.useCookies && !attempt.fromBrowser) {
          assert.ok(args.includes('--cookies'), 'Cookie attempt must include --cookies');
        }
        if (attempt.fromBrowser) {
          assert.ok(args.includes('--cookies-from-browser'), 'Browser attempt must include --cookies-from-browser');
        }
        if (attempt.client !== 'default') {
          assert.ok(args.includes('--extractor-args'), 'Non-default client must include --extractor-args');
        }
      }
    }
    console.log('[PASS] Attempt matrix & CLI argument invariants verified across all cookie/client modes.');

    // Verify yt-dlp binary rejects invalid --no-write-cookies flag
    const badFlagRes = runYtdlp(['--no-write-cookies', '--simulate', '--', TEST_VIDEO_URL], 5000);
    const badFlagStderr = `${badFlagRes.stdout || ''}\n${badFlagRes.stderr || ''}`;
    assert.notEqual(badFlagRes.status, 0, 'yt-dlp should reject --no-write-cookies');
    assert.match(badFlagStderr, /no such option:\s*--no-write-cookies/i, 'Expected yt-dlp to report unknown --no-write-cookies option');
    console.log('[PASS] Confirmed yt-dlp rejects invalid --no-write-cookies flag.');

    // Verify yt-dlp accepts our generated flags without CLI option parsing errors
    const validArgs = buildYtdlpArgs({
      videoId: TEST_VIDEO_ID,
      outTemplate: path.join(os.tmpdir(), 'syncplay-verify-%(id)s.%(ext)s'),
      client: 'web_embedded,tv_downgraded,web',
      cookiesFile: tmpCookieFile,
      fromBrowser: false,
      ffmpegBin: null,
      nodePath: process.execPath
    }).map(arg => (arg === '--no-simulate' ? '--simulate' : arg));
    // Replace --retries 2 with 0 and --socket-timeout 12 with 2 so offline option validation exits quickly
    const retriesIdx = validArgs.indexOf('--retries');
    if (retriesIdx !== -1) validArgs[retriesIdx + 1] = '0';
    const timeoutIdx = validArgs.indexOf('--socket-timeout');
    if (timeoutIdx !== -1) validArgs[timeoutIdx + 1] = '2';

    const flagCheckRes = runYtdlp(validArgs, 15000);
    const flagCheckOutput = `${flagCheckRes.stdout || ''}\n${flagCheckRes.stderr || ''}`;
    if (/no such option:|unrecognized arguments:/i.test(flagCheckOutput)) {
      console.error('[FAIL] yt-dlp rejected generated CLI arguments:\n', flagCheckOutput);
      failed = true;
    } else {
      console.log('[PASS] yt-dlp accepted all generated CLI flags without option errors.');
    }

    // 4. Attempt live yt-dlp --simulate check when external DNS/network is reachable
    let dnsReachable = false;
    try {
      await dns.lookup('www.youtube.com');
      dnsReachable = true;
    } catch (dnsErr) {
      console.log(
        `[INFO] Sandbox DNS/network unavailable (${dnsErr.code || dnsErr.message}); skipping live yt-dlp --simulate check.`
      );
    }

    if (dnsReachable) {
      const cookiesPath = path.join(__dirname, '..', 'cookies.txt');
      const liveArgs = [
        '--no-playlist',
        '--simulate',
        '--socket-timeout', '10',
        '--retries', '1',
        '--js-runtimes', `node:${process.execPath}`,
        '--extractor-args', 'youtube:player_client=web,mweb',
        ...(fs.existsSync(cookiesPath) ? ['--cookies', cookiesPath] : []),
        '--',
        TEST_VIDEO_URL
      ];

      const liveRes = runYtdlp(liveArgs, 20000);
      const liveStderr = (liveRes.stderr || '').trim();
      if (liveRes.status === 0) {
        console.log('[PASS] Live yt-dlp --simulate check succeeded without HTTP 403.');
      } else if (/Temporary failure in name resolution|ENOTFOUND|EAI_AGAIN|Network is unreachable/i.test(liveStderr)) {
        console.log('[INFO] Network unreachable during live yt-dlp --simulate check:', liveStderr.split('\n').pop());
      } else {
        console.error('[FAIL] Live yt-dlp --simulate check failed:\n', liveStderr);
        failed = true;
      }
    }
  } finally {
    try {
      if (fs.existsSync(tmpCookieFile)) fs.unlinkSync(tmpCookieFile);
    } catch (_) {}
  }

  if (failed) {
    process.exit(1);
  }
  console.log('=== Verification Complete ===');
}

main().catch(err => {
  console.error('[FAIL] Verification error:', err);
  process.exit(1);
});
