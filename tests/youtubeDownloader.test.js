'use strict';

const { describe, it, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Readable } = require('node:stream');

const {
  DownloadError,
  syncCookiesFromEnv,
  buildDownloadAttempts,
  buildYtdlpArgs,
  parseYtdlpStderr,
  findCached,
  executeYtdlp,
  downloadViaConverterAPI,
  downloadAudio
} = require('../lib/youtubeDownloader');

function makeSilentLogger() {
  const logs = [];
  const warns = [];
  const errors = [];
  return {
    logs,
    warns,
    errors,
    log: (...args) => logs.push(args.join(' ')),
    warn: (...args) => warns.push(args.join(' ')),
    error: (...args) => errors.push(args.join(' '))
  };
}

function makeMockIo() {
  const events = [];
  return {
    events,
    to(roomId) {
      return {
        emit(event, payload) {
          events.push({ roomId, event, payload });
        }
      };
    }
  };
}

function makeMockProc(handler) {
  return (cmd, args) => {
    const proc = new EventEmitter();
    proc.stdout = new EventEmitter();
    proc.stderr = new EventEmitter();
    proc.kill = () => {};
    queueMicrotask(() => handler(cmd, args, proc));
    return proc;
  };
}

function makeJsonResponse(status, body) {
  const text = typeof body === 'string' ? body : JSON.stringify(body);
  return {
    ok: status >= 200 && status < 300,
    status,
    async text() {
      return text;
    }
  };
}

function buildSampleCookies(authName = 'SAPISID', authVal = 'xyz123auth') {
  let content = [
    '# Netscape HTTP Cookie File',
    `.youtube.com\tTRUE\t/\tTRUE\t1893456000\t${authName}\t${authVal}`,
    '.youtube.com\tTRUE\t/\tTRUE\t1893456000\tPREF\ttz=UTC'
  ].join('\n');
  while (Buffer.byteLength(content, 'utf-8') % 3 !== 0) {
    content += ' ';
  }
  return content;
}

describe('lib/youtubeDownloader', () => {
  let tempDir;

  beforeEach(() => {
    tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'syncplay-ytdl-test-'));
  });

  afterEach(() => {
    fs.rmSync(tempDir, { recursive: true, force: true });
  });

  describe('syncCookiesFromEnv', () => {
    it('writes raw Netscape cookies and detects all supported auth cookie names', () => {
      for (const authCookie of ['SAPISID', '__Secure-3PAPISID', '__Secure-1PAPISID', 'LOGIN_INFO']) {
        const cookiePath = path.join(tempDir, `${authCookie}.txt`);
        const raw = `# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t1893456000\t${authCookie}\tsecret_tok\n`;
        const logger = makeSilentLogger();

        const res = syncCookiesFromEnv(raw, cookiePath, logger);

        assert.equal(res.written, true);
        assert.equal(res.hasAuthCookies, true);
        assert.equal(fs.readFileSync(cookiePath, 'utf-8'), raw.trim());
        assert.equal(logger.warns.length, 0);
      }
    });

    it('decodes single-line unpadded base64 (Iy... without =)', () => {
      const raw = buildSampleCookies('__Secure-3PAPISID', 'abc987token');
      const b64 = Buffer.from(raw, 'utf-8').toString('base64');
      assert.ok(b64.startsWith('Iy'), `Expected base64 starting with Iy, got ${b64.slice(0, 6)}`);
      assert.ok(!b64.includes('='), 'Expected unpadded base64 without "="');

      const cookiePath = path.join(tempDir, 'unpadded.txt');
      const logger = makeSilentLogger();
      const res = syncCookiesFromEnv(b64, cookiePath, logger);

      assert.equal(res.written, true);
      assert.equal(res.hasAuthCookies, true);
      assert.equal(fs.readFileSync(cookiePath, 'utf-8'), raw);
    });

    it('decodes multi-line wrapped base64 cookies', () => {
      const raw = buildSampleCookies('LOGIN_INFO', 'login_tok_value');
      const b64 = Buffer.from(raw, 'utf-8').toString('base64');
      const wrapped = b64.match(/.{1,32}/g).join('\n');

      const cookiePath = path.join(tempDir, 'wrapped.txt');
      const logger = makeSilentLogger();
      const res = syncCookiesFromEnv(wrapped, cookiePath, logger);

      assert.equal(res.written, true);
      assert.equal(res.hasAuthCookies, true);
      assert.equal(fs.readFileSync(cookiePath, 'utf-8'), raw);
    });

    it('marks non-auth-only cookies as hasAuthCookies: false and logs warning', () => {
      const raw = '# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t1893456000\tVISITOR_INFO1_LIVE\tabc\n';
      const cookiePath = path.join(tempDir, 'noauth.txt');
      const logger = makeSilentLogger();

      const res = syncCookiesFromEnv(raw, cookiePath, logger);

      assert.equal(res.written, true);
      assert.equal(res.hasAuthCookies, false);
      assert.equal(res.reason, 'missing_auth_cookies');
      assert.equal(logger.warns.length, 1);
    });

    it('rejects empty/invalid env values without writing a file', () => {
      const cookiePath = path.join(tempDir, 'empty.txt');
      for (const bad of ['', '   \n\t  ', null, undefined]) {
        const res = syncCookiesFromEnv(bad, cookiePath, makeSilentLogger());
        assert.equal(res.written, false);
        assert.equal(res.hasAuthCookies, false);
        assert.equal(fs.existsSync(cookiePath), false);
      }
      const missingPath = syncCookiesFromEnv('abc', null, makeSilentLogger());
      assert.equal(missingPath.written, false);
      assert.equal(missingPath.reason, 'missing_path');
    });
  });

  describe('buildDownloadAttempts', () => {
    it('selects cookie-compatible clients when hasCookies && hasAuthCookies or fromBrowser is set', () => {
      const cases = [
        { opts: { hasCookies: true, hasAuthCookies: true, fromBrowser: false }, expectedBrowser: false },
        { opts: { hasCookies: false, hasAuthCookies: false, fromBrowser: 'chrome' }, expectedBrowser: 'chrome' }
      ];

      for (const tc of cases) {
        const attempts = buildDownloadAttempts({ ...tc.opts, logger: makeSilentLogger() });
        assert.deepEqual(attempts, [
          { client: 'web_embedded,tv_downgraded,web', useCookies: true, fromBrowser: tc.expectedBrowser },
          { client: 'mweb,web_safari', useCookies: true, fromBrowser: tc.expectedBrowser },
          { client: 'default', useCookies: false, fromBrowser: false }
        ]);
      }
    });

    it('warns and falls back to unauthenticated clients when hasCookies && !hasAuthCookies', () => {
      const logger = makeSilentLogger();
      const attempts = buildDownloadAttempts({
        hasCookies: true,
        hasAuthCookies: false,
        fromBrowser: false,
        logger
      });

      assert.equal(logger.warns.length, 1);
      assert.deepEqual(attempts, [
        { client: 'default', useCookies: false, fromBrowser: false },
        { client: 'web,mweb', useCookies: false, fromBrowser: false },
        { client: 'android,ios', useCookies: false, fromBrowser: false }
      ]);
    });

    it('invariant: android and ios are NEVER paired with useCookies: true or fromBrowser', () => {
      const matrix = [
        { hasCookies: false, hasAuthCookies: false, fromBrowser: false },
        { hasCookies: true, hasAuthCookies: false, fromBrowser: false },
        { hasCookies: true, hasAuthCookies: true, fromBrowser: false },
        { hasCookies: false, hasAuthCookies: false, fromBrowser: 'firefox' },
        { hasCookies: true, hasAuthCookies: true, fromBrowser: 'chrome' }
      ];

      for (const input of matrix) {
        const attempts = buildDownloadAttempts({ ...input, logger: makeSilentLogger() });
        for (const attempt of attempts) {
          const clients = attempt.client.split(',').map(s => s.trim());
          if (clients.includes('android') || clients.includes('ios')) {
            assert.equal(attempt.useCookies, false, `Invalid useCookies on ${attempt.client}`);
            assert.equal(Boolean(attempt.fromBrowser), false, `Invalid fromBrowser on ${attempt.client}`);
          }
        }
      }
    });
  });

  describe('buildYtdlpArgs', () => {
    it('includes --ffmpeg-location, --js-runtimes, --cookies / --cookies-from-browser, --extractor-args and omits --no-write-cookies', () => {
      const cookieArgs = buildYtdlpArgs({
        videoId: 'dQw4w9WgXcQ',
        outTemplate: '/tmp/cache/dQw4w9WgXcQ.%(ext)s',
        client: 'web_embedded,tv_downgraded,web',
        cookiesFile: '/tmp/cookies.txt',
        fromBrowser: false,
        ffmpegBin: '/usr/bin/ffmpeg',
        nodePath: '/usr/local/bin/node'
      });

      assert.ok(!cookieArgs.includes('--no-write-cookies'));
      assert.equal(cookieArgs[cookieArgs.indexOf('--ffmpeg-location') + 1], '/usr/bin/ffmpeg');
      assert.equal(cookieArgs[cookieArgs.indexOf('--js-runtimes') + 1], 'node:/usr/local/bin/node');
      assert.equal(cookieArgs[cookieArgs.indexOf('--cookies') + 1], '/tmp/cookies.txt');
      assert.ok(!cookieArgs.includes('--cookies-from-browser'));
      assert.equal(
        cookieArgs[cookieArgs.indexOf('--extractor-args') + 1],
        'youtube:player_client=web_embedded,tv_downgraded,web'
      );
      assert.deepEqual(cookieArgs.slice(-2), ['--', 'https://www.youtube.com/watch?v=dQw4w9WgXcQ']);

      const browserArgs = buildYtdlpArgs({
        videoId: 'dQw4w9WgXcQ',
        outTemplate: '/tmp/cache/dQw4w9WgXcQ.%(ext)s',
        client: 'default',
        cookiesFile: '/tmp/cookies.txt',
        fromBrowser: 'firefox',
        ffmpegBin: null,
        nodePath: ''
      });

      assert.ok(!browserArgs.includes('--no-write-cookies'));
      assert.ok(!browserArgs.includes('--cookies'));
      assert.ok(!browserArgs.includes('--extractor-args'));
      assert.ok(!browserArgs.includes('--js-runtimes'));
      assert.ok(!browserArgs.includes('--ffmpeg-location'));
      assert.equal(browserArgs[browserArgs.indexOf('--cookies-from-browser') + 1], 'firefox');
    });
  });

  describe('findCached', () => {
    it('ignores .part, .ytdl, .tmp, non-audio, and 0-byte files while returning valid non-empty audio', () => {
      const cacheDir = path.join(tempDir, 'cache');
      fs.mkdirSync(cacheDir, { recursive: true });
      const videoId = 'abc12345678';

      fs.writeFileSync(path.join(cacheDir, `${videoId}.webm.part`), 'partial');
      fs.writeFileSync(path.join(cacheDir, `${videoId}.ytdl`), 'meta');
      fs.writeFileSync(path.join(cacheDir, `${videoId}.mp3.tmp`), 'tmp');
      fs.writeFileSync(path.join(cacheDir, `${videoId}.txt`), 'not-audio');
      fs.writeFileSync(path.join(cacheDir, `${videoId}.mp3`), Buffer.alloc(0));

      assert.equal(findCached(videoId, cacheDir), null);

      const validFile = path.join(cacheDir, `${videoId}.m4a`);
      fs.writeFileSync(validFile, Buffer.from('valid-audio-bytes'));

      assert.equal(findCached(videoId, cacheDir), validFile);
    });
  });

  describe('executeYtdlp & downloadAudio success path', () => {
    it('succeeds without 403 using updated cookie-compatible player_client, temp cookie copy cleanup, and findCached', async () => {
      const cacheDir = path.join(tempDir, 'cache');
      const cookiesFile = path.join(tempDir, 'cookies.txt');
      const originalCookies = buildSampleCookies('SAPISID', 'auth_secret_value');
      fs.writeFileSync(cookiesFile, originalCookies, 'utf-8');

      const seenInvocations = [];
      let capturedTempCookiePath = null;
      const io = makeMockIo();
      const logger = makeSilentLogger();

      const spawnFn = makeMockProc((cmd, args, proc) => {
        seenInvocations.push({ cmd, args });
        const cookiesIdx = args.indexOf('--cookies');
        assert.notEqual(cookiesIdx, -1, 'Expected --cookies argument');
        capturedTempCookiePath = args[cookiesIdx + 1];

        assert.notEqual(capturedTempCookiePath, cookiesFile, 'Should pass temp copy, not shared cookiesFile');
        assert.ok(fs.existsSync(capturedTempCookiePath), 'Temp cookie copy should exist during run');

        // Simulate yt-dlp mutating its cookiejar on exit
        fs.appendFileSync(capturedTempCookiePath, '\n# mutated by yt-dlp\n');

        proc.stdout.emit('data', Buffer.from('Test Song Title\n[download]  50.0% of 3.0MiB\n'));
        fs.writeFileSync(path.join(cacheDir, 'vidSuccess1.m4a'), Buffer.from('audio-payload-123'));
        proc.stdout.emit('data', Buffer.from('[download] 100.0% of 3.0MiB\n'));
        proc.emit('close', 0);
      });

      const result = await downloadAudio('vidSuccess1', 'room-1', {
        io,
        cacheDir,
        cookiesFile,
        fromBrowser: false,
        ffmpegBin: '/opt/ffmpeg',
        nodePath: '/usr/bin/node',
        spawnFn,
        logger
      });

      assert.equal(result.title, 'Test Song Title');
      assert.equal(result.filePath, path.join(cacheDir, 'vidSuccess1.m4a'));
      assert.equal(seenInvocations.length, 1);

      const usedArgs = seenInvocations[0].args;
      assert.ok(!usedArgs.includes('--no-write-cookies'));
      assert.equal(usedArgs[usedArgs.indexOf('--ffmpeg-location') + 1], '/opt/ffmpeg');
      assert.equal(usedArgs[usedArgs.indexOf('--js-runtimes') + 1], 'node:/usr/bin/node');
      assert.equal(
        usedArgs[usedArgs.indexOf('--extractor-args') + 1],
        'youtube:player_client=web_embedded,tv_downgraded,web'
      );

      // Original cookies.txt untouched & temp copy cleaned up
      assert.equal(fs.readFileSync(cookiesFile, 'utf-8'), originalCookies);
      assert.equal(fs.existsSync(capturedTempCookiePath), false);
      assert.ok(io.events.some(e => e.event === 'download-progress' && e.payload.status === 'done'));
    });
  });

  describe('parseYtdlpStderr & executeYtdlp 403 handling', () => {
    it('preserves HTTP Error 403: Forbidden across WARNING and ERROR lines and detects skipped client', () => {
      const stderr = [
        'WARNING: [youtube] Skipping client "android" since it does not support cookies',
        'WARNING: [youtube] HTTP Error 403: Forbidden. Retrying (1/2)...',
        'ERROR: unable to download video data: HTTP Error 403: Forbidden'
      ].join('\n');

      const parsed = parseYtdlpStderr(stderr);
      assert.equal(parsed.is403, true);
      assert.equal(parsed.skippedCookieClient, true);
      assert.match(parsed.summary, /HTTP Error 403: Forbidden/);
      assert.equal(parsed.lines.length, 3);
    });

    it('executeYtdlp cleans up partial files and rejects with DownloadError code YTDLP_403', async () => {
      const cacheDir = path.join(tempDir, 'cache');
      fs.mkdirSync(cacheDir, { recursive: true });
      const videoId = 'vid403Fail1';

      const spawnFn = makeMockProc((_cmd, _args, proc) => {
        fs.writeFileSync(path.join(cacheDir, `${videoId}.webm.part`), 'partial-bytes');
        fs.writeFileSync(path.join(cacheDir, `${videoId}.m4a`), Buffer.alloc(0));
        proc.stderr.emit('data', Buffer.from(
          'WARNING: [youtube] HTTP Error 403: Forbidden. Retrying...\n' +
          'ERROR: [youtube] vid403Fail1: HTTP Error 403: Forbidden\n'
        ));
        proc.emit('close', 1);
      });

      await assert.rejects(
        () => executeYtdlp(videoId, 'room-403', { client: 'web,mweb', useCookies: false }, {
          io: makeMockIo(),
          cacheDir,
          spawnFn,
          logger: makeSilentLogger()
        }),
        (err) => {
          assert.ok(err instanceof DownloadError);
          assert.equal(err.code, 'YTDLP_403');
          assert.equal(err.stage, 'yt-dlp');
          assert.equal(err.httpStatus, 403);
          assert.match(err.message, /HTTP Error 403: Forbidden/);
          return true;
        }
      );

      assert.equal(fs.existsSync(path.join(cacheDir, `${videoId}.webm.part`)), false);
      assert.equal(fs.existsSync(path.join(cacheDir, `${videoId}.m4a`)), false);
    });
  });

  describe('downloadViaConverterAPI (loader.to)', () => {
    it('treats success: 0 as in-progress and completes atomic .tmp -> .mp3 rename when download_url arrives', async () => {
      const cacheDir = path.join(tempDir, 'cache');
      let pollCount = 0;

      const fetchFn = async (url) => {
        if (url.includes('/ajax/download.php')) {
          return makeJsonResponse(200, {
            success: true,
            title: 'Fallback Song',
            progress_url: 'https://loader.to/ajax/progress.php?id=123'
          });
        }
        if (url.includes('/ajax/progress.php')) {
          pollCount++;
          if (pollCount < 3) {
            return makeJsonResponse(200, { success: 0, progress: pollCount * 300, text: 'Converting' });
          }
          return makeJsonResponse(200, {
            success: 1,
            progress: 1000,
            download_url: 'https://cdn.loader.to/audio/123.mp3'
          });
        }
        if (url.includes('cdn.loader.to')) {
          return {
            ok: true,
            status: 200,
            body: Readable.from([Buffer.from('mp3-stream-data-ok')])
          };
        }
        throw new Error(`Unexpected URL: ${url}`);
      };

      const res = await downloadViaConverterAPI('vidConvOk1', 'room-c1', {
        io: makeMockIo(),
        cacheDir,
        fetchFn,
        sleepFn: async () => {},
        pollIntervalMs: 1,
        maxPolls: 5,
        logger: makeSilentLogger()
      });

      assert.equal(pollCount, 3);
      assert.equal(res.title, 'Fallback Song');
      assert.equal(res.filePath, path.join(cacheDir, 'vidConvOk1.mp3'));
      assert.equal(fs.existsSync(`${res.filePath}.tmp`), false);
      assert.ok(fs.statSync(res.filePath).size > 0);
    });

    it('fails clearly on fatal HTTP status, explicit error payload, HTML page, and timeout without orphan files', async () => {
      const cacheDir = path.join(tempDir, 'cache');

      const failureCases = [
        {
          name: 'fatal HTTP 403 on poll fails immediately',
          videoId: 'vidFatal403',
          maxPolls: 5,
          expectedCode: 'CONVERTER_FAILED',
          expectedStatus: 403,
          expectedMsg: /HTTP 403/,
          expectedPolls: 1,
          pollResp: () => makeJsonResponse(403, 'Forbidden by origin')
        },
        {
          name: 'fatal HTTP 500 on poll fails immediately',
          videoId: 'vidFatal500',
          maxPolls: 5,
          expectedCode: 'CONVERTER_FAILED',
          expectedStatus: 500,
          expectedMsg: /HTTP 500/,
          expectedPolls: 1,
          pollResp: () => makeJsonResponse(500, 'Internal Server Error')
        },
        {
          name: 'explicit pData.error payload',
          videoId: 'vidErrPayload',
          maxPolls: 5,
          expectedCode: 'CONVERTER_FAILED',
          expectedStatus: 200,
          expectedMsg: /Video unavailable/,
          expectedPolls: 1,
          pollResp: () => makeJsonResponse(200, { success: 0, error: 'Video unavailable' })
        },
        {
          name: 'explicit pData.text Error payload',
          videoId: 'vidTextErr',
          maxPolls: 5,
          expectedCode: 'CONVERTER_FAILED',
          expectedStatus: 200,
          expectedMsg: /Converter failed: Error/,
          expectedPolls: 1,
          pollResp: () => makeJsonResponse(200, { success: 0, text: 'Error' })
        },
        {
          name: 'non-JSON HTML error page',
          videoId: 'vidHtmlErr',
          maxPolls: 5,
          expectedCode: 'CONVERTER_FAILED',
          expectedStatus: 200,
          expectedMsg: /HTML error page.*502 Bad Gateway/,
          expectedPolls: 1,
          pollResp: () => makeJsonResponse(200, '<!DOCTYPE html><html><title>502 Bad Gateway</title></html>')
        },
        {
          name: 'polling timeout when maxPolls exhausted with success: 0',
          videoId: 'vidPollTimeout',
          maxPolls: 2,
          expectedCode: 'CONVERTER_TIMEOUT',
          expectedStatus: null,
          expectedMsg: /timed out after 2 polls/,
          expectedPolls: 2,
          pollResp: () => makeJsonResponse(200, { success: 0, progress: 100, text: 'Processing' })
        }
      ];

      for (const tc of failureCases) {
        let polls = 0;
        const fetchFn = async (url) => {
          if (url.includes('/ajax/download.php')) {
            return makeJsonResponse(200, {
              success: true,
              progress_url: `https://loader.to/ajax/progress.php?id=${tc.videoId}`
            });
          }
          polls++;
          return tc.pollResp();
        };

        await assert.rejects(
          () => downloadViaConverterAPI(tc.videoId, 'room-fail', {
            io: makeMockIo(),
            cacheDir,
            fetchFn,
            sleepFn: async () => {},
            pollIntervalMs: 1,
            maxPolls: tc.maxPolls,
            logger: makeSilentLogger()
          }),
          (err) => {
            assert.ok(err instanceof DownloadError, `${tc.name}: expected DownloadError`);
            assert.equal(err.code, tc.expectedCode, tc.name);
            assert.equal(err.stage, 'loader.to', tc.name);
            assert.equal(err.httpStatus, tc.expectedStatus, tc.name);
            assert.match(err.message, tc.expectedMsg, tc.name);
            return true;
          }
        );

        assert.equal(polls, tc.expectedPolls, `${tc.name}: unexpected poll count`);
        assert.equal(fs.existsSync(path.join(cacheDir, `${tc.videoId}.mp3`)), false);
        assert.equal(fs.existsSync(path.join(cacheDir, `${tc.videoId}.mp3.tmp`)), false);
      }
    });

    it('cleans up .tmp file if audio stream yields 0 bytes or fails mid-stream', async () => {
      const cacheDir = path.join(tempDir, 'cache');
      const fetchFn = async (url) => {
        if (url.includes('/ajax/download.php')) {
          return makeJsonResponse(200, {
            success: true,
            progress_url: 'https://loader.to/ajax/progress.php?id=empty'
          });
        }
        if (url.includes('/ajax/progress.php')) {
          return makeJsonResponse(200, {
            success: 1,
            download_url: 'https://cdn.loader.to/audio/empty.mp3'
          });
        }
        return {
          ok: true,
          status: 200,
          body: Readable.from([])
        };
      };

      await assert.rejects(
        () => downloadViaConverterAPI('vidZeroStream', 'room-z', {
          io: makeMockIo(),
          cacheDir,
          fetchFn,
          sleepFn: async () => {},
          pollIntervalMs: 1,
          logger: makeSilentLogger()
        }),
        (err) => {
          assert.ok(err instanceof DownloadError);
          assert.equal(err.code, 'CONVERTER_FAILED');
          assert.match(err.message, /0-byte/);
          return true;
        }
      );

      assert.equal(fs.existsSync(path.join(cacheDir, 'vidZeroStream.mp3')), false);
      assert.equal(fs.existsSync(path.join(cacheDir, 'vidZeroStream.mp3.tmp')), false);
    });
  });

  describe('downloadAudio combined failure reporting', () => {
    it('preserves both ytdlpError (403) and loader.to fallbackError when both fail or time out', async () => {
      const cacheDir = path.join(tempDir, 'cache');

      const spawnFn = makeMockProc((_cmd, _args, proc) => {
        proc.stderr.emit('data', Buffer.from('ERROR: [youtube] vidCombo1: HTTP Error 403: Forbidden\n'));
        proc.emit('close', 1);
      });

      const fetchFn = async (url) => {
        if (url.includes('/ajax/download.php')) {
          return makeJsonResponse(200, {
            success: true,
            progress_url: 'https://loader.to/ajax/progress.php?id=combo'
          });
        }
        return makeJsonResponse(200, { success: 0, text: 'Converting' });
      };

      await assert.rejects(
        () => downloadAudio('vidCombo1', 'room-combo', {
          io: makeMockIo(),
          cacheDir,
          cookiesFile: null,
          fromBrowser: false,
          spawnFn,
          fetchFn,
          sleepFn: async () => {},
          logger: makeSilentLogger(),
          converterDeps: {
            pollIntervalMs: 1,
            maxPolls: 2
          }
        }),
        (err) => {
          assert.ok(err instanceof DownloadError);
          assert.equal(err.stage, 'combined');
          assert.equal(err.code, 'DOWNLOAD_FAILED');
          assert.match(err.ytdlpError, /HTTP Error 403: Forbidden/);
          assert.match(err.fallbackError, /timed out after 2 polls/);
          assert.match(err.message, /yt-dlp:.*HTTP Error 403: Forbidden/);
          assert.match(err.message, /fallback loader\.to:.*timed out after 2 polls/);
          return true;
        }
      );
    });
  });
});
