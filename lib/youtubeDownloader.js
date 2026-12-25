'use strict';

const fs = require('fs');
const path = require('path');
const os = require('os');
const { spawn } = require('child_process');
const { Readable } = require('stream');
const { pipeline } = require('stream/promises');

const DEFAULT_CACHE = path.join(__dirname, '..', 'cache');
const VALID_AUDIO_EXTS = ['webm', 'm4a', 'opus', 'mp3', 'ogg', 'wav', 'flac', 'aac', 'mp4'];
const VALID_AUDIO_EXT_SET = new Set(VALID_AUDIO_EXTS);
const AUTH_COOKIE_NAMES = new Set([
  'SAPISID',
  '__Secure-3PAPISID',
  '__Secure-1PAPISID',
  'LOGIN_INFO'
]);

class DownloadError extends Error {
  constructor(message, {
    code = 'DOWNLOAD_FAILED',
    stage = 'combined',
    httpStatus = null,
    ytdlpError = null,
    fallbackError = null,
    videoId = null,
    cause = undefined
  } = {}) {
    super(message);
    this.name = 'DownloadError';
    this.code = code;
    this.stage = stage;
    this.httpStatus = httpStatus;
    this.ytdlpError = ytdlpError;
    this.fallbackError = fallbackError;
    this.videoId = videoId;
    if (cause !== undefined) {
      this.cause = cause;
    }
  }
}

function looksLikeNetscapeCookies(text) {
  if (!text || typeof text !== 'string') return false;
  const lines = text.replace(/^\uFEFF/, '').split(/\r?\n/);
  return lines.some(line => {
    const trimmed = line.trim();
    if (!trimmed) return false;
    if (/^#\s*(Netscape|HTTP Cookie File)/i.test(trimmed)) return true;
    if (trimmed.startsWith('#') && !trimmed.startsWith('#HttpOnly_')) return false;
    return line.split('\t').length >= 6;
  });
}

function detectAuthCookies(cookieText) {
  if (!cookieText || typeof cookieText !== 'string') return false;
  const lines = cookieText.replace(/^\uFEFF/, '').split(/\r?\n/);
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    if (trimmed.startsWith('#') && !trimmed.startsWith('#HttpOnly_')) continue;
    const row = trimmed.startsWith('#HttpOnly_') ? line.trimStart().slice('#HttpOnly_'.length) : line;
    const fields = row.split('\t');
    if (fields.length >= 6) {
      const name = (fields[5] || '').trim();
      const value = fields.length >= 7 ? (fields[6] || '').trim() : 'present';
      if (AUTH_COOKIE_NAMES.has(name) && value.length > 0) {
        return true;
      }
    }
  }
  return false;
}

function tryDecodeBase64Cookies(compact) {
  if (!compact || !/^[A-Za-z0-9+/=_-]+$/.test(compact)) {
    return null;
  }
  const normalized = compact.replace(/-/g, '+').replace(/_/g, '/');
  try {
    const decoded = Buffer.from(normalized, 'base64').toString('utf-8').replace(/^\uFEFF/, '');
    if (looksLikeNetscapeCookies(decoded)) {
      return decoded;
    }
  } catch (_) {
    return null;
  }
  return null;
}

function syncCookiesFromEnv(rawEnvValue, cookiesFilePath, logger = console) {
  if (!rawEnvValue || typeof rawEnvValue !== 'string' || !rawEnvValue.trim()) {
    return { written: false, hasAuthCookies: false, reason: 'empty' };
  }
  if (!cookiesFilePath) {
    return { written: false, hasAuthCookies: false, reason: 'missing_path' };
  }

  const trimmed = rawEnvValue.replace(/^\uFEFF/, '').trim().replace(/^\uFEFF/, '');
  let cookieData = trimmed;

  if (!looksLikeNetscapeCookies(trimmed)) {
    const compact = trimmed.replace(/\s+/g, '');
    const decoded = tryDecodeBase64Cookies(compact);
    if (decoded) {
      cookieData = decoded;
    }
  }

  cookieData = cookieData.replace(/^\uFEFF/, '');
  const hasAuthCookies = detectAuthCookies(cookieData);

  try {
    fs.mkdirSync(path.dirname(cookiesFilePath), { recursive: true });
    fs.writeFileSync(cookiesFilePath, cookieData, 'utf-8');
    if (!hasAuthCookies && logger && typeof logger.warn === 'function') {
      logger.warn('[Cookies] Synced cookies file lacks YouTube auth cookies (SAPISID/__Secure-3PAPISID/LOGIN_INFO).');
    } else if (logger && typeof logger.log === 'function') {
      logger.log('[Cookies] Successfully synced YouTube cookies from environment.');
    }
    return {
      written: true,
      hasAuthCookies,
      ...(hasAuthCookies ? {} : { reason: 'missing_auth_cookies' })
    };
  } catch (err) {
    if (logger && typeof logger.warn === 'function') {
      logger.warn('[Cookies] Failed to write cookies file:', err.message);
    }
    return { written: false, hasAuthCookies: false, reason: err.message };
  }
}

function buildDownloadAttempts({
  hasCookies = false,
  hasAuthCookies = false,
  fromBrowser = false,
  logger = console
} = {}) {
  const browserSource = fromBrowser ? String(fromBrowser) : false;

  if (browserSource || (hasCookies && hasAuthCookies)) {
    return [
      { client: 'web_embedded,tv_downgraded,web', useCookies: true, fromBrowser: browserSource },
      { client: 'mweb,web_safari', useCookies: true, fromBrowser: browserSource },
      { client: 'default', useCookies: false, fromBrowser: false }
    ];
  }

  if (hasCookies && !hasAuthCookies && logger && typeof logger.warn === 'function') {
    logger.warn('[Cookies] Cookies file has no valid YouTube auth cookies; using unauthenticated yt-dlp client attempts.');
  }

  return [
    { client: 'default', useCookies: false, fromBrowser: false },
    { client: 'web,mweb', useCookies: false, fromBrowser: false },
    { client: 'android,ios', useCookies: false, fromBrowser: false }
  ];
}

function buildYtdlpArgs({
  videoId,
  outTemplate,
  client,
  cookiesFile,
  fromBrowser,
  ffmpegBin,
  nodePath = process.execPath
}) {
  const args = [
    '--no-playlist',
    '--force-overwrites',
    '--no-continue',
    '--prefer-free-formats',
    '--socket-timeout', '12',
    '--retries', '2',
    '-f', 'ba[abr<=128]/ba[ext=m4a]/ba/b',
    '--output', outTemplate,
    '--newline',
    '--no-simulate',
    '--print', 'before_dl:title'
  ];

  if (nodePath) {
    args.push('--js-runtimes', `node:${nodePath}`);
  }

  if (ffmpegBin) {
    args.push('--ffmpeg-location', ffmpegBin);
  }

  if (client && client !== 'default') {
    args.push('--extractor-args', `youtube:player_client=${client}`);
  }

  if (fromBrowser) {
    args.push('--cookies-from-browser', fromBrowser);
  } else if (cookiesFile) {
    args.push('--cookies', cookiesFile);
  }

  args.push('--', `https://www.youtube.com/watch?v=${videoId}`);
  return args;
}

async function withTempCookiesCopy(cookiesFile, fn) {
  if (!cookiesFile || !fs.existsSync(cookiesFile)) {
    return await fn(null);
  }
  const unique = `${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
  const tempPath = path.join(os.tmpdir(), `syncplay-cookies-${unique}.txt`);
  fs.copyFileSync(cookiesFile, tempPath);
  try {
    try {
      fs.chmodSync(tempPath, 0o600);
    } catch (_) {}
    return await fn(tempPath);
  } finally {
    try {
      if (fs.existsSync(tempPath)) {
        fs.unlinkSync(tempPath);
      }
    } catch (_) {}
  }
}

function parseYtdlpStderr(stderrText) {
  const rawLines = String(stderrText || '')
    .split(/\r?\n/)
    .map(l => l.trim())
    .filter(Boolean);

  const keyWarningPattern = /HTTP Error 403|403:\s*Forbidden|Skipping client|JavaScript runtime|cookies are no longer valid|Sign in/i;
  const lines = [];
  let is403 = false;
  let skippedCookieClient = false;

  for (const line of rawLines) {
    if (/HTTP Error 403|403:\s*Forbidden/i.test(line)) {
      is403 = true;
    }
    if (/Skipping client/i.test(line)) {
      skippedCookieClient = true;
    }
    if (/^ERROR:/i.test(line) || (/^WARNING:/i.test(line) && keyWarningPattern.test(line)) || keyWarningPattern.test(line)) {
      lines.push(line);
    }
  }

  const errorLines = lines
    .filter(l => /^ERROR:/i.test(l))
    .map(l => l.replace(/^ERROR:\s*/i, '').trim())
    .filter(Boolean);
  const warningLines = lines.filter(l => !/^ERROR:/i.test(l));

  let summary = '';
  if (errorLines.length > 0) {
    const primaryErr = errorLines.join(' | ');
    const keyWarn = warningLines.find(
      w => /403|Skipping client|cookies are no longer valid|Sign in/i.test(w) && !primaryErr.includes(w)
    );
    summary = keyWarn ? `${primaryErr} (${keyWarn})` : primaryErr;
  } else if (lines.length > 0) {
    summary = lines.join(' | ');
  } else {
    summary = rawLines.slice(-3).join(' | ');
  }

  return { summary, is403, skippedCookieClient, lines };
}

function isValidCachedAudioFile(filePath) {
  try {
    const lower = filePath.toLowerCase();
    if (lower.endsWith('.part') || lower.endsWith('.ytdl') || lower.endsWith('.tmp')) {
      return false;
    }
    const ext = path.extname(lower).replace(/^\./, '');
    if (!VALID_AUDIO_EXT_SET.has(ext)) {
      return false;
    }
    const stat = fs.statSync(filePath);
    return stat.isFile() && stat.size > 0;
  } catch (_) {
    return false;
  }
}

function findCached(videoId, cacheDir = DEFAULT_CACHE) {
  if (!videoId || !cacheDir || !fs.existsSync(cacheDir)) {
    return null;
  }

  for (const ext of VALID_AUDIO_EXTS) {
    const candidate = path.join(cacheDir, `${videoId}.${ext}`);
    if (isValidCachedAudioFile(candidate)) {
      return candidate;
    }
  }

  try {
    const files = fs.readdirSync(cacheDir);
    for (const file of files) {
      if (!file.startsWith(`${videoId}.`)) continue;
      const candidate = path.join(cacheDir, file);
      if (isValidCachedAudioFile(candidate)) {
        return candidate;
      }
    }
  } catch (_) {}

  return null;
}

function cleanupPartialFiles(cacheDir, videoId) {
  if (!cacheDir || !videoId || !fs.existsSync(cacheDir)) return;
  try {
    const files = fs.readdirSync(cacheDir);
    for (const file of files) {
      if (!file.startsWith(`${videoId}.`)) continue;
      const fullPath = path.join(cacheDir, file);
      const lower = file.toLowerCase();
      let shouldRemove = lower.endsWith('.part') || lower.endsWith('.ytdl') || lower.endsWith('.tmp');
      if (!shouldRemove) {
        try {
          const stat = fs.statSync(fullPath);
          if (stat.isFile() && stat.size === 0) {
            shouldRemove = true;
          }
        } catch (_) {}
      }
      if (shouldRemove) {
        try {
          fs.unlinkSync(fullPath);
        } catch (_) {}
      }
    }
  } catch (_) {}
}

function emitProgress(io, roomId, payload) {
  if (io && roomId && typeof io.to === 'function') {
    io.to(roomId).emit('download-progress', payload);
  }
}

function executeYtdlp(videoId, roomId, attempt, deps = {}) {
  const {
    io,
    cacheDir = DEFAULT_CACHE,
    cookiesFile = null,
    ffmpegBin = null,
    nodePath = process.execPath,
    spawnFn = spawn,
    timeoutMs = 22000,
    logger = console,
    onTitle = null
  } = deps;

  fs.mkdirSync(cacheDir, { recursive: true });
  const outTemplate = path.join(cacheDir, `${videoId}.%(ext)s`);

  const runWithCookies = (activeCookiesFile) => new Promise((resolve, reject) => {
    const args = buildYtdlpArgs({
      videoId,
      outTemplate,
      client: attempt?.client,
      cookiesFile: activeCookiesFile,
      fromBrowser: attempt?.fromBrowser || false,
      ffmpegBin,
      nodePath
    });

    const proc = spawnFn('yt-dlp', args);
    let title = videoId;
    let titleCaptured = false;
    let stdoutBuffer = '';
    let stderrBuffer = '';
    let settled = false;

    const handleStdoutLine = (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;

      if (!titleCaptured && !trimmed.startsWith('[')) {
        title = trimmed;
        titleCaptured = true;
        return;
      }

      const pctMatch = trimmed.match(/\[download\]\s+([\d.]+)%/);
      if (pctMatch) {
        const percent = parseFloat(pctMatch[1]);
        if (!Number.isNaN(percent)) {
          emitProgress(io, roomId, {
            percent: Math.round(percent * 0.85),
            status: 'downloading'
          });
        }
      }

      if (trimmed.includes('[ExtractAudio]') || trimmed.includes('Destination:')) {
        emitProgress(io, roomId, { percent: 90, status: 'converting' });
      }
    };

    const killTimer = setTimeout(() => {
      if (settled) return;
      settled = true;
      try {
        proc.kill('SIGKILL');
      } catch (_) {}
      cleanupPartialFiles(cacheDir, videoId);
      const parsed = parseYtdlpStderr(stderrBuffer);
      const msg = parsed.summary
        ? `yt-dlp timed out after ${Math.round(timeoutMs / 1000)}s (${parsed.summary})`
        : `yt-dlp timed out after ${Math.round(timeoutMs / 1000)}s`;
      reject(new DownloadError(msg, {
        code: 'YTDLP_TIMEOUT',
        stage: 'yt-dlp',
        httpStatus: parsed.is403 ? 403 : null,
        ytdlpError: msg,
        videoId
      }));
    }, timeoutMs);

    if (proc.stdout && typeof proc.stdout.on === 'function') {
      proc.stdout.on('data', chunk => {
        stdoutBuffer += chunk.toString();
        const parts = stdoutBuffer.split(/\r?\n/);
        stdoutBuffer = parts.pop() || '';
        for (const line of parts) {
          handleStdoutLine(line);
        }
      });
    }

    if (proc.stderr && typeof proc.stderr.on === 'function') {
      proc.stderr.on('data', chunk => {
        stderrBuffer += chunk.toString();
      });
    }

    proc.on('close', async code => {
      clearTimeout(killTimer);
      if (settled) return;
      settled = true;

      if (stdoutBuffer.trim()) {
        handleStdoutLine(stdoutBuffer);
      }

      const stderrInfo = parseYtdlpStderr(stderrBuffer);
      if (stderrInfo.lines.length > 0 && logger && typeof logger.warn === 'function') {
        logger.warn(`[yt-dlp stderr] ${stderrInfo.lines.join(' | ')}`);
      }

      if (code !== 0) {
        cleanupPartialFiles(cacheDir, videoId);
        const msg = stderrInfo.summary || `yt-dlp exited with code ${code}`;
        return reject(new DownloadError(msg, {
          code: stderrInfo.is403 ? 'YTDLP_403' : 'YTDLP_FAILED',
          stage: 'yt-dlp',
          httpStatus: stderrInfo.is403 ? 403 : null,
          ytdlpError: msg,
          videoId
        }));
      }

      let found = null;
      for (let i = 0; i < 5; i++) {
        found = findCached(videoId, cacheDir);
        if (found) break;
        await new Promise(r => setTimeout(r, 50));
      }

      if (found) {
        if (title && title !== videoId && typeof onTitle === 'function') {
          try {
            onTitle(videoId, title);
          } catch (_) {}
        }
        emitProgress(io, roomId, { percent: 100, status: 'done' });
        resolve({ filePath: found, title });
      } else {
        cleanupPartialFiles(cacheDir, videoId);
        const msg = stderrInfo.summary || 'Output file not found or empty after download';
        reject(new DownloadError(msg, {
          code: stderrInfo.is403 ? 'YTDLP_403' : 'YTDLP_FAILED',
          stage: 'yt-dlp',
          httpStatus: stderrInfo.is403 ? 403 : null,
          ytdlpError: msg,
          videoId
        }));
      }
    });

    proc.on('error', err => {
      clearTimeout(killTimer);
      if (settled) return;
      settled = true;
      cleanupPartialFiles(cacheDir, videoId);
      const msg = err.code === 'ENOENT' ? 'yt-dlp not found. Please install it.' : err.message;
      reject(new DownloadError(msg, {
        code: 'YTDLP_FAILED',
        stage: 'yt-dlp',
        ytdlpError: msg,
        videoId,
        cause: err
      }));
    });
  });

  if (attempt && attempt.useCookies && !attempt.fromBrowser && cookiesFile) {
    return withTempCookiesCopy(cookiesFile, (tempPath) => runWithCookies(tempPath));
  }

  return runWithCookies(null);
}

async function readJsonSafe(res) {
  const text = await res.text();
  try {
    return { ok: true, data: JSON.parse(text), text, snippet: '' };
  } catch (_) {
    const snippet = text.replace(/\s+/g, ' ').trim().slice(0, 120);
    return { ok: false, data: null, text, snippet };
  }
}

function isHtmlPayload(text) {
  return /<\s*(?:!doctype|html|head|body|title|script)\b/i.test(String(text || ''));
}

function isFatalConverterHttpStatus(status) {
  return status === 401 || status === 403 || status === 404 || status === 410 || status >= 500;
}

async function downloadViaConverterAPI(videoId, roomId, deps = {}) {
  const {
    io,
    cacheDir = DEFAULT_CACHE,
    fetchFn = fetch,
    sleepFn = (ms) => new Promise(r => setTimeout(r, ms)),
    pollIntervalMs = 1500,
    maxPolls = 18,
    startTimeoutMs = 12000,
    pollTimeoutMs = 8000,
    streamTimeoutMs = 30000,
    totalTimeoutMs = null,
    logger = console
  } = deps;

  const startTime = Date.now();
  const remainingMs = () => (typeof totalTimeoutMs === 'number' ? totalTimeoutMs - (Date.now() - startTime) : Infinity);

  if (logger && typeof logger.log === 'function') {
    logger.log(`[Converter API] Starting fallback conversion for ${videoId}`);
  }
  emitProgress(io, roomId, { percent: 15, status: 'connecting' });

  const headers = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
    'Accept': 'application/json, text/plain, */*'
  };

  const effStartTimeout = Math.max(100, Math.min(startTimeoutMs, remainingMs()));
  let startRes;
  try {
    startRes = await fetchFn(
      `https://loader.to/ajax/download.php?format=mp3&url=https://www.youtube.com/watch?v=${videoId}`,
      { headers, signal: AbortSignal.timeout(effStartTimeout) }
    );
  } catch (err) {
    const isTimeout = err.name === 'TimeoutError' || err.name === 'AbortError';
    const msg = isTimeout ? `Converter start timed out (${err.message})` : `Converter start request failed: ${err.message}`;
    throw new DownloadError(msg, {
      code: isTimeout ? 'CONVERTER_TIMEOUT' : 'CONVERTER_FAILED',
      stage: 'loader.to',
      fallbackError: msg,
      videoId,
      cause: err
    });
  }

  const startParsed = await readJsonSafe(startRes);
  if (!startRes.ok) {
    const detail = startParsed.snippet ? `: ${startParsed.snippet}` : '';
    const msg = `Converter service returned HTTP ${startRes.status}${detail}`;
    throw new DownloadError(msg, {
      code: 'CONVERTER_FAILED',
      stage: 'loader.to',
      httpStatus: startRes.status,
      fallbackError: msg,
      videoId
    });
  }

  if (!startParsed.ok) {
    const msg = `Converter start returned non-JSON response (HTTP ${startRes.status}): ${startParsed.snippet || '<empty>'}`;
    throw new DownloadError(msg, {
      code: 'CONVERTER_FAILED',
      stage: 'loader.to',
      httpStatus: startRes.status,
      fallbackError: msg,
      videoId
    });
  }

  const startData = startParsed.data;
  if (!startData || startData.error || !startData.success || !startData.progress_url) {
    const reason = startData?.error || startData?.message || 'Converter service could not initiate stream';
    throw new DownloadError(String(reason), {
      code: 'CONVERTER_FAILED',
      stage: 'loader.to',
      httpStatus: startRes.status,
      fallbackError: String(reason),
      videoId
    });
  }

  const progressUrl = startData.progress_url;
  let downloadUrl = null;
  const title = startData.title || startData.info?.title || videoId;
  let consecutiveTransientErrors = 0;
  let lastTransientMsg = '';

  for (let i = 0; i < maxPolls; i++) {
    const remBeforeSleep = remainingMs();
    if (remBeforeSleep <= 0) {
      const msg = 'Converter timed out before completing conversion';
      throw new DownloadError(msg, {
        code: 'CONVERTER_TIMEOUT',
        stage: 'loader.to',
        fallbackError: msg,
        videoId
      });
    }

    await sleepFn(Math.min(pollIntervalMs, remBeforeSleep));

    if (remainingMs() <= 0) {
      const msg = 'Converter timed out waiting for audio conversion';
      throw new DownloadError(msg, {
        code: 'CONVERTER_TIMEOUT',
        stage: 'loader.to',
        fallbackError: msg,
        videoId
      });
    }

    emitProgress(io, roomId, {
      percent: Math.min(25 + i * 2, 85),
      status: 'converting'
    });

    const effPollTimeout = Math.max(100, Math.min(pollTimeoutMs, remainingMs()));
    let pRes;
    try {
      pRes = await fetchFn(progressUrl, {
        headers,
        signal: AbortSignal.timeout(effPollTimeout)
      });
    } catch (err) {
      consecutiveTransientErrors++;
      const isTimeout = err.name === 'TimeoutError' || err.name === 'AbortError';
      lastTransientMsg = err.message || 'request failed';
      if (consecutiveTransientErrors >= 3) {
        const msg = `Converter polling failed after ${consecutiveTransientErrors} consecutive errors: ${lastTransientMsg}`;
        throw new DownloadError(msg, {
          code: isTimeout ? 'CONVERTER_TIMEOUT' : 'CONVERTER_FAILED',
          stage: 'loader.to',
          fallbackError: msg,
          videoId,
          cause: err
        });
      }
      continue;
    }

    if (!pRes.ok) {
      const errBody = await pRes.text().catch(() => '');
      const snippet = errBody.replace(/\s+/g, ' ').trim().slice(0, 120);
      if (isFatalConverterHttpStatus(pRes.status)) {
        const msg = `Converter polling returned fatal HTTP ${pRes.status}${snippet ? `: ${snippet}` : ''}`;
        throw new DownloadError(msg, {
          code: 'CONVERTER_FAILED',
          stage: 'loader.to',
          httpStatus: pRes.status,
          fallbackError: msg,
          videoId
        });
      }
      consecutiveTransientErrors++;
      lastTransientMsg = `HTTP ${pRes.status}${snippet ? `: ${snippet}` : ''}`;
      if (consecutiveTransientErrors >= 3) {
        const msg = `Converter polling failed after ${consecutiveTransientErrors} consecutive errors: ${lastTransientMsg}`;
        throw new DownloadError(msg, {
          code: 'CONVERTER_FAILED',
          stage: 'loader.to',
          httpStatus: pRes.status,
          fallbackError: msg,
          videoId
        });
      }
      continue;
    }

    const pParsed = await readJsonSafe(pRes);
    if (!pParsed.ok) {
      if (isHtmlPayload(pParsed.text)) {
        const msg = `Converter polling returned HTML error page (HTTP ${pRes.status}): ${pParsed.snippet || '<html response>'}`;
        throw new DownloadError(msg, {
          code: 'CONVERTER_FAILED',
          stage: 'loader.to',
          httpStatus: pRes.status,
          fallbackError: msg,
          videoId
        });
      }
      consecutiveTransientErrors++;
      lastTransientMsg = `non-JSON response (HTTP ${pRes.status}): ${pParsed.snippet || '<empty>'}`;
      if (consecutiveTransientErrors >= 3) {
        const msg = `Converter polling failed after ${consecutiveTransientErrors} consecutive errors: ${lastTransientMsg}`;
        throw new DownloadError(msg, {
          code: 'CONVERTER_FAILED',
          stage: 'loader.to',
          httpStatus: pRes.status,
          fallbackError: msg,
          videoId
        });
      }
      continue;
    }

    consecutiveTransientErrors = 0;
    const pData = pParsed.data;
    if (!pData || typeof pData !== 'object') {
      continue;
    }

    if (pData.error) {
      const msg = `Converter reported error: ${typeof pData.error === 'string' ? pData.error : JSON.stringify(pData.error)}`;
      throw new DownloadError(msg, {
        code: 'CONVERTER_FAILED',
        stage: 'loader.to',
        httpStatus: pRes.status,
        fallbackError: msg,
        videoId
      });
    }

    if (/error|fail/i.test(String(pData.text || ''))) {
      const msg = `Converter failed: ${pData.text}`;
      throw new DownloadError(msg, {
        code: 'CONVERTER_FAILED',
        stage: 'loader.to',
        httpStatus: pRes.status,
        fallbackError: msg,
        videoId
      });
    }

    if ((pData.success === 1 || pData.success === true) && !pData.download_url) {
      const msg = 'Converter reported completion without download_url';
      throw new DownloadError(msg, {
        code: 'CONVERTER_FAILED',
        stage: 'loader.to',
        httpStatus: pRes.status,
        fallbackError: msg,
        videoId
      });
    }

    if (pData.download_url) {
      downloadUrl = pData.download_url;
      break;
    }
    // Note: pData.success === 0 indicates conversion is still in progress; keep polling.
  }

  if (!downloadUrl) {
    const msg = `Converter timed out after ${maxPolls} polls waiting for audio conversion`;
    throw new DownloadError(msg, {
      code: 'CONVERTER_TIMEOUT',
      stage: 'loader.to',
      fallbackError: msg,
      videoId
    });
  }

  if (logger && typeof logger.log === 'function') {
    logger.log(`[Converter API] Downloading audio stream for ${videoId}...`);
  }
  emitProgress(io, roomId, { percent: 90, status: 'downloading' });

  const effStreamTimeout = Math.max(100, Math.min(streamTimeoutMs, remainingMs()));
  let audioRes;
  try {
    audioRes = await fetchFn(downloadUrl, {
      headers,
      signal: AbortSignal.timeout(effStreamTimeout)
    });
  } catch (err) {
    const isTimeout = err.name === 'TimeoutError' || err.name === 'AbortError';
    const msg = isTimeout ? `Converter audio stream timed out (${err.message})` : `Converter audio stream failed: ${err.message}`;
    throw new DownloadError(msg, {
      code: isTimeout ? 'CONVERTER_TIMEOUT' : 'CONVERTER_FAILED',
      stage: 'loader.to',
      fallbackError: msg,
      videoId,
      cause: err
    });
  }

  if (!audioRes.ok) {
    const msg = `Audio download failed with HTTP ${audioRes.status}`;
    throw new DownloadError(msg, {
      code: 'CONVERTER_FAILED',
      stage: 'loader.to',
      httpStatus: audioRes.status,
      fallbackError: msg,
      videoId
    });
  }

  if (!audioRes.body) {
    const msg = 'Audio download response had an empty body';
    throw new DownloadError(msg, {
      code: 'CONVERTER_FAILED',
      stage: 'loader.to',
      httpStatus: audioRes.status,
      fallbackError: msg,
      videoId
    });
  }

  fs.mkdirSync(cacheDir, { recursive: true });
  const outPath = path.join(cacheDir, `${videoId}.mp3`);
  const tmpPath = `${outPath}.tmp`;

  try {
    const readable = typeof audioRes.body.getReader === 'function'
      ? Readable.fromWeb(audioRes.body)
      : audioRes.body;
    await pipeline(readable, fs.createWriteStream(tmpPath));

    const stat = fs.statSync(tmpPath);
    if (!stat.isFile() || stat.size <= 0) {
      throw new DownloadError('Converter produced an empty 0-byte audio file', {
        code: 'CONVERTER_FAILED',
        stage: 'loader.to',
        fallbackError: 'Converter produced an empty 0-byte audio file',
        videoId
      });
    }

    fs.renameSync(tmpPath, outPath);
  } catch (err) {
    try {
      if (fs.existsSync(tmpPath)) fs.unlinkSync(tmpPath);
    } catch (_) {}
    try {
      if (fs.existsSync(outPath) && fs.statSync(outPath).size === 0) fs.unlinkSync(outPath);
    } catch (_) {}
    if (err instanceof DownloadError) throw err;
    const msg = `Failed writing converter audio stream: ${err.message}`;
    throw new DownloadError(msg, {
      code: 'CONVERTER_FAILED',
      stage: 'loader.to',
      fallbackError: msg,
      videoId,
      cause: err
    });
  }

  emitProgress(io, roomId, { percent: 100, status: 'done' });
  if (logger && typeof logger.log === 'function') {
    logger.log(`[Converter API] Successfully saved ${videoId}.mp3 (${fs.statSync(outPath).size} bytes)`);
  }
  return { filePath: outPath, title };
}

async function downloadAudio(videoId, roomId, deps = {}) {
  const {
    io,
    cacheDir = DEFAULT_CACHE,
    cookiesFile = null,
    fromBrowser = process.env.YTDLP_COOKIES_BROWSER || false,
    ffmpegBin = null,
    nodePath = process.execPath,
    spawnFn = spawn,
    fetchFn = fetch,
    sleepFn,
    totalTimeoutMs = 95000,
    attemptTimeoutMs = 22000,
    logger = console,
    onTitle = null,
    converterDeps = {}
  } = deps;

  const deadline = Date.now() + totalTimeoutMs;

  let hasCookies = false;
  let hasAuthCookies = false;
  if (cookiesFile && fs.existsSync(cookiesFile)) {
    hasCookies = true;
    try {
      const raw = fs.readFileSync(cookiesFile, 'utf-8');
      hasAuthCookies = detectAuthCookies(raw);
    } catch (_) {
      hasAuthCookies = false;
    }
  }

  const attempts = buildDownloadAttempts({
    hasCookies,
    hasAuthCookies,
    fromBrowser,
    logger
  });

  let lastYtdlpError = null;

  for (let i = 0; i < attempts.length; i++) {
    const attempt = attempts[i];
    const remaining = deadline - Date.now();
    if (remaining <= 500) {
      if (!lastYtdlpError) {
        lastYtdlpError = new DownloadError('yt-dlp attempts exceeded total download timeout budget', {
          code: 'YTDLP_TIMEOUT',
          stage: 'yt-dlp',
          videoId
        });
      }
      break;
    }

    const stepTimeout = Math.min(attemptTimeoutMs, remaining);
    try {
      if (logger && typeof logger.log === 'function') {
        logger.log(
          `[yt-dlp] Attempt ${i + 1}/${attempts.length} for ${videoId} (client: ${attempt.client}, cookies: ${Boolean(attempt.useCookies)})`
        );
      }
      return await executeYtdlp(videoId, roomId, attempt, {
        io,
        cacheDir,
        cookiesFile,
        ffmpegBin,
        nodePath,
        spawnFn,
        timeoutMs: stepTimeout,
        logger,
        onTitle
      });
    } catch (err) {
      lastYtdlpError = err instanceof DownloadError
        ? err
        : new DownloadError(err.message || 'yt-dlp failed', {
            code: 'YTDLP_FAILED',
            stage: 'yt-dlp',
            ytdlpError: err.message,
            videoId,
            cause: err
          });
      if (logger && typeof logger.warn === 'function') {
        logger.warn(`[yt-dlp] Attempt ${i + 1} failed for ${videoId}: ${lastYtdlpError.message}`);
      }
    }
  }

  const ytdlpMsg = lastYtdlpError ? lastYtdlpError.message : 'yt-dlp failed';
  if (logger && typeof logger.log === 'function') {
    logger.log(`[downloadAudio] yt-dlp attempts failed for ${videoId} (${ytdlpMsg}). Trying fallback converter...`);
  }

  const remainingForFallback = deadline - Date.now();
  if (remainingForFallback <= 500) {
    const fallbackMsg = 'Total download timeout budget exhausted before fallback converter could run';
    throw new DownloadError(
      `YouTube download failed (yt-dlp: ${ytdlpMsg}; fallback loader.to: ${fallbackMsg})`,
      {
        code: 'CONVERTER_TIMEOUT',
        stage: 'combined',
        httpStatus: lastYtdlpError?.httpStatus ?? null,
        ytdlpError: ytdlpMsg,
        fallbackError: fallbackMsg,
        videoId
      }
    );
  }

  try {
    return await downloadViaConverterAPI(videoId, roomId, {
      io,
      cacheDir,
      fetchFn,
      sleepFn,
      logger,
      ...converterDeps,
      totalTimeoutMs: remainingForFallback
    });
  } catch (converterErr) {
    const fallbackMsg = converterErr?.message || 'Converter failed';
    if (logger && typeof logger.error === 'function') {
      logger.error(`[downloadAudio] Fallback converter failed for ${videoId}: ${fallbackMsg}`);
    }
    throw new DownloadError(
      `YouTube download failed (yt-dlp: ${ytdlpMsg}; fallback loader.to: ${fallbackMsg})`,
      {
        code: 'DOWNLOAD_FAILED',
        stage: 'combined',
        httpStatus: converterErr?.httpStatus ?? lastYtdlpError?.httpStatus ?? null,
        ytdlpError: ytdlpMsg,
        fallbackError: fallbackMsg,
        videoId,
        cause: converterErr
      }
    );
  }
}

module.exports = {
  DEFAULT_CACHE,
  VALID_AUDIO_EXTS,
  DownloadError,
  syncCookiesFromEnv,
  buildDownloadAttempts,
  buildYtdlpArgs,
  withTempCookiesCopy,
  parseYtdlpStderr,
  findCached,
  executeYtdlp,
  downloadViaConverterAPI,
  downloadAudio
};
