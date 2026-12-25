console.log(`[SyncPlay] Booting server process (pid: ${process.pid}, node: ${process.version})...`);
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const multer = require('multer');
const fs = require('fs');
const {
  syncCookiesFromEnv,
  findCached,
  downloadAudio,
  withTempCookiesCopy,
  parseYtdlpStderr
} = require('./lib/youtubeDownloader');
const { execFile, spawn } = require('child_process');
const compression = require('compression');

const app = express();
app.set('trust proxy', 1);
const server = http.createServer(app);
const backgroundIntervals = [];

function trackInterval(fn, ms) {
  const timer = setInterval(fn, ms);
  if (typeof timer.unref === 'function') {
    timer.unref();
  }
  backgroundIntervals.push(timer);
  return timer;
}
const io = new Server(server, {
  cors: { origin: '*' },
  pingTimeout: 20000,   // 20s heartbeat timeout for quick detection of dead sockets on mobile/flaky networks
  pingInterval: 10000,  // 10s ping interval for rapid health checks
  connectTimeout: 30000,
  transports: ['websocket', 'polling'],
  // Compress WebSocket frames >1KB — reduces bandwidth for sync-pulse payloads by ~60%
  perMessageDeflate: {
    threshold: 1024,
    zlibDeflateOptions: { level: 6 },
    clientNoContextTakeover: true,
    serverNoContextTakeover: true
  }
});

const PORT = process.env.PORT || 3000;
const SYNC_DELAY = 600; // ms — buffering cushion for high-precision WebAudio alignment
const MAX_ROOM = 4;
const RECONNECT_GRACE_MS = 60000; // 60-second grace window for seamless user reconnection
const VALID_PLAYBACK_MODES = new Set(['cloud_safe', 'hybrid', 'legacy']);
const UPLOADS = path.join(__dirname, 'uploads');
const CACHE = path.join(__dirname, 'cache');

function getPlaybackMode() {
  const raw = app.locals.playbackMode || process.env.PLAYBACK_MODE || 'cloud_safe';
  const normalized = String(raw).trim().toLowerCase();
  return VALID_PLAYBACK_MODES.has(normalized) ? normalized : 'cloud_safe';
}

function isSearchAvailable() {
  if (getPlaybackMode() === 'cloud_safe') {
    return Boolean(process.env.YOUTUBE_API_KEY && process.env.YOUTUBE_API_KEY.trim());
  }
  return true;
}

function getMaxUploadsDiskBytes() {
  const mb = parseFloat(process.env.MAX_UPLOADS_DISK_MB || '250');
  const safeMb = Number.isFinite(mb) && mb > 0 ? mb : 250;
  return Math.floor(safeMb * 1024 * 1024);
}

function getFetchFn() {
  return typeof app.locals.fetchFn === 'function' ? app.locals.fetchFn : fetch;
}

[UPLOADS, CACHE].forEach(d => { if (!fs.existsSync(d)) fs.mkdirSync(d); });

// ─── Multer (file upload) ─────────────────────────────────────────────────────
const AUDIO_EXTS = /\.(mp3|m4a|aac|wav|ogg|opus|flac|webm|mp4|wma)$/i;

const storage = multer.diskStorage({
  destination: UPLOADS,
  filename: (req, file, cb) => {
    const ext = path.extname(file.originalname) || '.mp3';
    const safeRoomId = (req.params.roomId || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 10) || 'ROOM';
    const uid = Math.random().toString(36).substring(2, 8);
    cb(null, `${safeRoomId}_${Date.now()}_${uid}${ext}`);
  }
});
const upload = multer({
  storage,
  limits: { fileSize: 50 * 1024 * 1024 },
  fileFilter: (_, file, cb) => {
    const isAudioMime = !file.mimetype || /audio\/|video\/mp4|application\/octet-stream/.test(file.mimetype);
    const isAudioExt = AUDIO_EXTS.test(file.originalname);
    if (isAudioMime || isAudioExt) {
      cb(null, true);
    } else {
      cb(new Error('Only audio files (MP3, M4A, AAC, WAV, OGG, OPUS, FLAC) are supported.'));
    }
  }
});

// ─── Room state ───────────────────────────────────────────────────────────────
const rooms = new Map();

function sanitizeUserName(name, fallback = 'Guest') {
  if (!name || typeof name !== 'string') return fallback;
  const clean = name.replace(/[\u{1F300}-\u{1FAFF}]|[\u{1F600}-\u{1F64F}]|[\u{1F680}-\u{1F6FF}]|[\u{2600}-\u{27BF}]/gu, '')
                    .replace(/[^\w\s.-]/g, '')
                    .replace(/\s+/g, ' ')
                    .trim()
                    .slice(0, 20);
  return clean || fallback;
}

function makeRoom(id, hostSocketId, hostName, hostToken) {
  const token = hostToken || hostSocketId;
  const cleanHostName = sanitizeUserName(hostName, 'Host');
  return {
    id,
    creatorToken: token,
    hostId: hostSocketId,
    hostToken: token,
    playlist: [],          // array of { id, sourceType, videoId, audioFile, trackName, addedBy, thumbnail }
    currentTrackIndex: -1,
    sourceType: null, videoId: null,
    audioFile: null, trackName: null, thumbnail: null,
    isPlaying: false, position: 0,
    serverTimeAtUpdate: Date.now(),
    lastHostPulseTime: 0,  // Timestamp of latest host real-time pulse for pulse de-duplication
    positionHistory: [],   // Server-side rolling 5-sample buffer for jitter-free room sync
    hostHardwareLatency: 0, // Hardware audio output latency of Host device
    downloading: false,
    allOfflineSince: 0,    // Timestamp when all users went offline (0 = at least one user is online)
    createdAt: Date.now(), // Room creation timestamp for stale-room reaping
    users: new Map([[token, { name: cleanHostName, isHost: true, socketId: hostSocketId, userToken: token, offline: false, isUploading: false, disconnectTimer: null }]])
  };
}

function resolveTrackSourceType(track) {
  if (!track) return null;
  if (track.sourceType === 'youtube_iframe' || track.sourceType === 'upload') {
    return track.sourceType;
  }
  return track.videoId ? 'youtube_iframe' : 'upload';
}

function sanitizeTrackForClient(track) {
  if (!track) return null;
  const sourceType = resolveTrackSourceType(track);
  return {
    id: track.id,
    sourceType,
    videoId: sourceType === 'youtube_iframe' ? (track.videoId || null) : null,
    trackName: track.trackName,
    thumbnail: track.thumbnail || null,
    addedBy: track.addedBy || 'Someone'
  };
}

function sanitizePlaylist(playlist) {
  if (!Array.isArray(playlist)) return [];
  return playlist.map(sanitizeTrackForClient).filter(Boolean);
}

function publicRoom(room) {
  const sourceType = room.sourceType || (room.videoId ? 'youtube_iframe' : (room.audioFile ? 'upload' : null));
  const hasTrack = !!(room.audioFile || room.videoId);
  return {
    id: room.id,
    playlist: sanitizePlaylist(room.playlist),
    currentTrackIndex: room.currentTrackIndex,
    sourceType,
    videoId: sourceType === 'youtube_iframe' ? (room.videoId || null) : null,
    audioUrl: sourceType === 'upload' ? getAudioUrl(room.id, room) : null,
    trackName: room.trackName,
    thumbnail: room.thumbnail || null,
    hasTrack,
    hasAudio: hasTrack,
    playbackMode: getPlaybackMode(),
    downloading: room.downloading,
    isPlaying: room.isPlaying,
    position: room.position,
    serverTimeAtUpdate: room.serverTimeAtUpdate,
    users: [...room.users.entries()].map(([token, u]) => ({
      id: u.socketId,
      userToken: token,
      name: u.name,
      isHost: u.isHost,
      offline: !!u.offline
    })),
    maxSize: MAX_ROOM
  };
}

function addTrackToRoom(room, trackInput, legacyFilePath = null, legacyUserName = 'Someone', legacyThumbnail = null) {
  const opts = (trackInput && typeof trackInput === 'object')
    ? trackInput
    : {
        trackName: trackInput,
        sourceType: 'upload',
        videoId: null,
        audioFile: legacyFilePath,
        addedBy: legacyUserName,
        thumbnail: legacyThumbnail
      };

  const sourceType = opts.sourceType === 'youtube_iframe' ? 'youtube_iframe' : 'upload';
  const videoId = sourceType === 'youtube_iframe' ? (opts.videoId || null) : null;
  const audioFile = sourceType === 'upload' ? (opts.audioFile || null) : null;
  const trackName = opts.trackName;
  const userName = sanitizeUserName(opts.addedBy, 'Someone');
  const thumbnail = opts.thumbnail || null;

  let idx = room.playlist.findIndex(t => {
    const tType = resolveTrackSourceType(t);
    if (sourceType === 'youtube_iframe') {
      return tType === 'youtube_iframe' && t.videoId === videoId;
    }
    return tType === 'upload' && audioFile && t.audioFile === audioFile;
  });

  let isNew = false;
  if (idx === -1) {
    const trackObj = {
      id: 'tr_' + Math.random().toString(36).substring(2, 8),
      sourceType,
      videoId,
      audioFile,
      trackName,
      addedBy: userName,
      thumbnail
    };
    room.playlist.push(trackObj);
    idx = room.playlist.length - 1;
    isNew = true;
  }

  // Activate track immediately ONLY IF room has no active song
  const activated = (room.currentTrackIndex === -1 || (!room.audioFile && !room.videoId));

  if (activated) {
    room.currentTrackIndex = idx;
    room.sourceType = sourceType;
    room.videoId = videoId;
    room.audioFile = audioFile;
    room.trackName = trackName;
    room.thumbnail = thumbnail || (room.playlist[idx] && room.playlist[idx].thumbnail) || null;
    room.isPlaying = false;
    room.position = 0;
    room.positionHistory = [];
    room.serverTimeAtUpdate = Date.now();
  }

  return { idx, isNew, activated, track: room.playlist[idx] };
}

function notifyTrackAdded(roomId, room, trackInput, legacyFilePath = null, legacyUserName = 'Someone', legacyThumbnail = null) {
  const { activated, track } = addTrackToRoom(room, trackInput, legacyFilePath, legacyUserName, legacyThumbnail);
  const trackName = track?.trackName || (typeof trackInput === 'object' ? trackInput.trackName : trackInput);
  const userName = track?.addedBy || (typeof trackInput === 'object' ? trackInput.addedBy : legacyUserName) || 'Someone';

  if (activated) {
    const now = Date.now();
    const autoPlay = true;
    room.isPlaying = autoPlay;
    const playAt = now + 1000;
    room.playAt = playAt;
    room.serverTimeAtUpdate = playAt;

    io.to(roomId).emit('track-loaded', {
      sourceType: room.sourceType,
      videoId: room.sourceType === 'youtube_iframe' ? room.videoId : null,
      trackName,
      thumbnail: room.thumbnail,
      audioUrl: room.sourceType === 'upload' ? getAudioUrl(roomId, room) : null,
      playlist: sanitizePlaylist(room.playlist),
      currentTrackIndex: room.currentTrackIndex,
      autoPlay,
      playAt
    });
  } else {
    // Add to queue without interrupting current song!
    io.to(roomId).emit('playlist-updated', {
      playlist: sanitizePlaylist(room.playlist),
      currentTrackIndex: room.currentTrackIndex,
      addedTrackName: trackName,
      addedBy: userName
    });
  }

  return { activated, track };
}

function getActiveUploadPaths() {
  const activeFiles = new Set();
  rooms.forEach(room => {
    room.playlist.forEach(track => {
      if (track.audioFile) {
        activeFiles.add(path.resolve(track.audioFile));
      }
    });
  });
  return activeFiles;
}

function isInsideDir(targetPath, dirPath) {
  if (!targetPath || !dirPath) return false;
  const resolvedTarget = path.resolve(targetPath);
  const resolvedDir = path.resolve(dirPath) + path.sep;
  return resolvedTarget.startsWith(resolvedDir);
}

function cleanupRoom(roomId) {
  const room = rooms.get(roomId);
  if (!room || room.users.size > 0) return;

  const candidateUploads = room.playlist
    .filter(track => resolveTrackSourceType(track) === 'upload' && isInsideDir(track.audioFile, UPLOADS))
    .map(track => path.resolve(track.audioFile));

  rooms.delete(roomId);
  console.log(`[Room ${roomId}] Deleted`);

  // Immediately unlink unreferenced upload files belonging to the deleted room
  if (candidateUploads.length > 0) {
    const activeFiles = getActiveUploadPaths();
    for (const filePath of candidateUploads) {
      if (activeFiles.has(filePath)) continue;
      try {
        if (fs.existsSync(filePath)) {
          fs.unlinkSync(filePath);
          console.log(`[Cleanup] Removed upload from deleted room ${roomId}: ${path.basename(filePath)}`);
        }
      } catch (_) {}
    }
  }

  cleanOrphanFiles();
}

function enforceUploadsDiskCap(maxBytes = getMaxUploadsDiskBytes()) {
  if (!fs.existsSync(UPLOADS)) return { evicted: 0, totalBytes: 0 };
  const activeFiles = getActiveUploadPaths();
  let entries = [];
  let totalBytes = 0;

  try {
    for (const file of fs.readdirSync(UPLOADS)) {
      const filePath = path.join(UPLOADS, file);
      const resolvedPath = path.resolve(filePath);
      try {
        const stats = fs.statSync(filePath);
        if (!stats.isFile()) continue;
        totalBytes += stats.size;
        entries.push({
          file,
          filePath,
          resolvedPath,
          size: stats.size,
          mtimeMs: stats.mtimeMs,
          active: activeFiles.has(resolvedPath)
        });
      } catch (_) {}
    }
  } catch (err) {
    console.error('[Cleanup Error]', err.message);
    return { evicted: 0, totalBytes };
  }

  if (totalBytes <= maxBytes) return { evicted: 0, totalBytes };

  // Evict oldest unreferenced uploads first (LRU by mtimeMs)
  const evictable = entries.filter(e => !e.active).sort((a, b) => a.mtimeMs - b.mtimeMs);
  let evicted = 0;
  for (const item of evictable) {
    if (totalBytes <= maxBytes) break;
    try {
      fs.unlinkSync(item.filePath);
      totalBytes -= item.size;
      evicted++;
      console.log(`[Cleanup] Evicted upload to enforce disk cap: ${item.file}`);
    } catch (_) {}
  }

  return { evicted, totalBytes };
}

// Clean up old temporary files in uploads and cache directories and enforce uploads disk cap
function cleanOrphanFiles() {
  const activeFiles = getActiveUploadPaths();

  const now = Date.now();
  const MAX_CACHE_AGE_MS = 24 * 60 * 60 * 1000; // 24 hours
  const MAX_UPLOAD_AGE_MS = 6 * 60 * 60 * 1000;  // 6 hours

  [CACHE, UPLOADS].forEach(dir => {
    if (!fs.existsSync(dir)) return;
    try {
      const files = fs.readdirSync(dir);
      files.forEach(file => {
        if (dir === CACHE && file === 'titles.json') return;
        const filePath = path.join(dir, file);
        const resolvedPath = path.resolve(filePath);
        if (activeFiles.has(resolvedPath)) return; // Keep files in active use

        try {
          const stats = fs.statSync(filePath);
          const age = now - stats.mtimeMs;
          const maxAge = dir === CACHE ? MAX_CACHE_AGE_MS : MAX_UPLOAD_AGE_MS;
          if (age > maxAge) {
            fs.unlinkSync(filePath);
            console.log(`[Cleanup] Deleted expired file (${Math.round(age / 3600000)}h old): ${file}`);
          }
        } catch (_) { }
      });
    } catch (err) {
      console.error('[Cleanup Error]', err.message);
    }
  });

  enforceUploadsDiskCap();
}

// Run orphan cleanup every 1 hour (do not wipe active cache on boot)
trackInterval(cleanOrphanFiles, 60 * 60 * 1000);

const TITLES_CACHE_FILE = path.join(CACHE, 'titles.json');
const titleCache = new Map();
try {
  if (fs.existsSync(TITLES_CACHE_FILE)) {
    const data = JSON.parse(fs.readFileSync(TITLES_CACHE_FILE, 'utf8'));
    Object.entries(data).forEach(([k, v]) => titleCache.set(k, v));
  }
} catch (_) {}

function saveTitleCache() {
  try {
    const obj = Object.fromEntries(titleCache);
    fs.writeFileSync(TITLES_CACHE_FILE, JSON.stringify(obj), 'utf8');
  } catch (_) {}
}

function getAudioUrl(roomId, room) {
  if (!room || room.sourceType === 'youtube_iframe' || !room.audioFile) return null;
  const track = room.playlist[room.currentTrackIndex];
  const trackId = track?.id || path.basename(room.audioFile);
  return `/audio/${roomId}?idx=${room.currentTrackIndex}&t=${encodeURIComponent(trackId)}`;
}

function genId() {
  return Math.random().toString(36).substring(2, 8).toUpperCase();
}

// ─── YouTube helpers ──────────────────────────────────────────────────────────
const YOUTUBE_ID_REGEX = /^[a-zA-Z0-9_-]{11}$/;

function extractVideoId(input) {
  if (!input || typeof input !== 'string') return null;
  input = input.trim();
  if (YOUTUBE_ID_REGEX.test(input)) return input;

  let urlStr = input;
  if (!/^https?:\/\//i.test(urlStr)) {
    urlStr = 'https://' + urlStr;
  }

  try {
    const u = new URL(urlStr);
    let candidate = null;
    if (u.hostname.includes('youtu.be')) {
      candidate = u.pathname.slice(1).split('/')[0].split('?')[0];
    } else if (u.pathname.startsWith('/shorts/')) {
      candidate = u.pathname.split('/shorts/')[1].split('/')[0].split('?')[0];
    } else if (u.pathname.startsWith('/live/')) {
      candidate = u.pathname.split('/live/')[1].split('/')[0].split('?')[0];
    } else if (u.pathname.startsWith('/embed/')) {
      candidate = u.pathname.split('/embed/')[1].split('/')[0].split('?')[0];
    } else {
      candidate = u.searchParams.get('v');
    }
    if (candidate && YOUTUBE_ID_REGEX.test(candidate)) {
      return candidate;
    }
  } catch { }
  return null;
}

let FFMPEG_BIN = 'ffmpeg';
try {
  const localFfmpeg = path.join(__dirname, 'ffmpeg');
  if (fs.existsSync(localFfmpeg)) {
    fs.accessSync(localFfmpeg, fs.constants.X_OK);
    FFMPEG_BIN = localFfmpeg;
  }
} catch (_) {
  FFMPEG_BIN = 'ffmpeg';
}

// Compress large audio files (e.g. WAV, FLAC, or high-bitrate MP3) to lightweight 96k MP3 for fast mobile streaming
async function compressAudioIfLarge(filePath) {
  if (!filePath || !fs.existsSync(filePath)) return filePath;
  try {
    const stats = fs.statSync(filePath);
    // If file is already smaller than 2.5 MB, don't re-encode
    if (stats.size <= 2.5 * 1024 * 1024) return filePath;

    const outPath = filePath.replace(/\.[^/.]+$/, '') + '_opt.mp3';
    return await new Promise(resolve => {
      const proc = spawn(FFMPEG_BIN, [
        '-y',
        '-threads', '1',
        '-i', filePath,
        '-vn',
        '-codec:a', 'libmp3lame',
        '-b:a', '96k',
        '-ar', '44100',
        outPath
      ]);

      const timer = setTimeout(() => {
        try { proc.kill('SIGKILL'); } catch (_) {}
        resolve(filePath);
      }, 25000);

      proc.on('error', () => {
        clearTimeout(timer);
        resolve(filePath);
      });

      proc.on('close', code => {
        clearTimeout(timer);
        if (code === 0 && fs.existsSync(outPath) && fs.statSync(outPath).size > 10000) {
          const optSize = fs.statSync(outPath).size;
          console.log(`[Audio Compression] ${path.basename(filePath)} (${(stats.size/1024/1024).toFixed(1)}MB) → ${(optSize/1024/1024).toFixed(1)}MB (-${Math.round((1 - optSize/stats.size)*100)}%)`);
          try { fs.unlinkSync(filePath); } catch (_) {}
          resolve(outPath);
        } else {
          resolve(filePath);
        }
      });
    });
  } catch (err) {
    console.warn('[Audio Compression] Skipped due to:', err.message);
    return filePath;
  }
}

const COOKIES_FILE = path.join(__dirname, 'cookies.txt');

function defaultSyncCookiesFromEnv(rawValue = process.env.YOUTUBE_COOKIES) {
  return syncCookiesFromEnv(rawValue, COOKIES_FILE, console);
}

function defaultFindCached(videoId) {
  return findCached(videoId, CACHE);
}

function defaultDownloadAudio(videoId, roomId) {
  return downloadAudio(videoId, roomId, {
    io,
    cacheDir: CACHE,
    cookiesFile: COOKIES_FILE,
    fromBrowser: process.env.YTDLP_COOKIES_BROWSER || false,
    ffmpegBin: fs.existsSync(FFMPEG_BIN) ? FFMPEG_BIN : null,
    nodePath: process.execPath,
    onTitle: (vid, title) => {
      if (title && title !== vid) {
        titleCache.set(vid, title);
        saveTitleCache();
      }
    }
  });
}

// ─── HTTP Routes ──────────────────────────────────────────────────────────────

// Gzip/Brotli compression for all HTTP responses — biggest single perf win
// Skips already-compressed audio streams (content-type audio/*) automatically
app.use(compression({
  level: 6,   // balanced speed vs ratio (6 is zlib default)
  threshold: 512, // don't bother compressing responses smaller than 512 bytes
  filter: (req, res) => {
    // Skip audio streams — they're already compressed MP3/Opus/AAC
    if (res.getHeader('Content-Type') && /^audio\//.test(res.getHeader('Content-Type'))) {
      return false;
    }
    return compression.filter(req, res);
  }
}));

app.use(express.json());

// Static files with smart cache headers:
// • HTML/JS/CSS: revalidate via ETag so deployed client/server contracts never skew
app.use(express.static(path.join(__dirname, 'public'), {
  maxAge: '7d',
  etag: true,
  lastModified: true,
  setHeaders: (res, filePath) => {
    if (filePath.endsWith('.html') || filePath.endsWith('.js') || filePath.endsWith('.css')) {
      res.setHeader('Cache-Control', 'no-cache, must-revalidate');
    }
  }
}));

// ─── Simple per-IP rate limiter for expensive endpoints ──────────────────────
const rateLimitMap = new Map();
function rateLimit(maxRequests, windowMs, bucket = 'default') {
  return (req, res, next) => {
    const ip = req.ip || req.connection.remoteAddress || 'unknown';
    const key = `${bucket}:${ip}`;
    const now = Date.now();
    const entry = rateLimitMap.get(key);
    if (!entry || now - entry.windowStart > windowMs) {
      rateLimitMap.set(key, { count: 1, windowStart: now, windowMs });
      return next();
    }
    entry.count++;
    if (entry.count > maxRequests) {
      res.setHeader('Retry-After', Math.ceil(windowMs / 1000));
      return res.status(429).json({ error: 'Too many requests. Please slow down.' });
    }
    next();
  };
}
// Prune stale rate-limit entries every 5 minutes to prevent memory leak
trackInterval(() => {
  const now = Date.now();
  for (const [key, entry] of rateLimitMap.entries()) {
    if (now - entry.windowStart > (entry.windowMs || 60000)) rateLimitMap.delete(key);
  }
}, 5 * 60 * 1000);

// Health check endpoints for Railway / Render container monitors
app.get(['/health', '/healthz'], (_, res) => res.status(200).send('OK'));
app.get('/ping', (_, res) => res.status(200).json({
  status: 'ok',
  serverTime: Date.now(),
  playbackMode: getPlaybackMode(),
  searchAvailable: isSearchAvailable()
}));

app.get(['/api/room/:id', '/room/:id'], (req, res, next) => {
  const acceptsHtml = req.accepts(['json', 'html']) === 'html';
  if (req.path.startsWith('/room/') && acceptsHtml && !req.xhr && !req.headers['x-requested-with']) {
    return res.sendFile(path.join(__dirname, 'public', 'index.html'));
  }
  const id = (req.params.id || '').toUpperCase();
  const room = rooms.get(id);
  if (!room) return res.status(404).json({ error: 'Room not found' });
  // Short public cache — safe for edge CDNs; room state changes quickly
  res.setHeader('Cache-Control', 'public, max-age=5, stale-while-revalidate=2');
  res.json({ exists: true, userCount: room.users.size, maxSize: MAX_ROOM });
});

// ─── Instant YouTube Search API ───────────────────────────────────────────────
// Cache entry: { results: [], cachedAt: timestamp }
const searchCache = new Map();
const SEARCH_CACHE_TTL_MS = 10 * 60 * 1000; // 10-minute TTL — stale results are nearly always identical

function parseIsoDuration(iso) {
  if (!iso || typeof iso !== 'string') return '';
  const match = iso.match(/^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$/);
  if (!match) return '';
  const hours = parseInt(match[1] || '0', 10);
  const mins = parseInt(match[2] || '0', 10);
  const secs = parseInt(match[3] || '0', 10);
  if (hours > 0) {
    return `${hours}:${String(mins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
  }
  return `${mins}:${String(secs).padStart(2, '0')}`;
}

async function searchViaYouTubeDataApi(query, apiKey) {
  const fetchFn = getFetchFn();
  const searchUrl = `https://www.googleapis.com/youtube/v3/search?part=snippet&type=video&videoEmbeddable=true&maxResults=5&q=${encodeURIComponent(query)}&key=${encodeURIComponent(apiKey)}`;
  const searchRes = await fetchFn(searchUrl, { signal: AbortSignal.timeout(5000) });
  if (!searchRes.ok) {
    throw new Error(`YouTube Data API returned HTTP ${searchRes.status}`);
  }
  const searchData = await searchRes.json();
  const items = Array.isArray(searchData?.items) ? searchData.items : [];

  const baseResults = [];
  for (const item of items) {
    const id = item?.id?.videoId;
    const title = item?.snippet?.title;
    if (!id || !YOUTUBE_ID_REGEX.test(id) || !title) continue;
    const thumbnail = item?.snippet?.thumbnails?.medium?.url
      || item?.snippet?.thumbnails?.default?.url
      || `https://i.ytimg.com/vi/${id}/mqdefault.jpg`;
    baseResults.push({
      id,
      title,
      duration: '',
      url: `https://www.youtube.com/watch?v=${id}`,
      thumbnail
    });
  }

  if (baseResults.length === 0) return [];

  // Optional 1-quota-unit duration enrichment
  try {
    const ids = baseResults.map(r => r.id).join(',');
    const detailsUrl = `https://www.googleapis.com/youtube/v3/videos?part=contentDetails&id=${encodeURIComponent(ids)}&key=${encodeURIComponent(apiKey)}`;
    const detailsRes = await fetchFn(detailsUrl, { signal: AbortSignal.timeout(4000) });
    if (detailsRes.ok) {
      const detailsData = await detailsRes.json();
      const durMap = new Map();
      for (const item of (detailsData?.items || [])) {
        if (item?.id && item?.contentDetails?.duration) {
          durMap.set(item.id, parseIsoDuration(item.contentDetails.duration));
        }
      }
      baseResults.forEach(r => {
        if (durMap.has(r.id)) r.duration = durMap.get(r.id);
      });
    }
  } catch (_) {}

  return baseResults;
}

app.get('/api/search', rateLimit(20, 60000, 'search'), async (req, res) => {
  const query = (req.query.q || '').trim();
  const mode = getPlaybackMode();
  const apiKey = (process.env.YOUTUBE_API_KEY || '').trim();

  if (mode === 'cloud_safe' && !apiKey) {
    return res.json({
      results: [],
      searchAvailable: false,
      reason: 'Search requires YOUTUBE_API_KEY; paste a direct YouTube URL or upload an audio file.'
    });
  }

  if (!query || query.length < 2) {
    return res.json({ results: [], searchAvailable: true });
  }

  const cacheKey = query.toLowerCase();
  if (searchCache.has(cacheKey)) {
    const hit = searchCache.get(cacheKey);
    // Serve from cache if results are fresh (< 10 minutes old)
    if (Date.now() - hit.cachedAt < SEARCH_CACHE_TTL_MS) {
      res.setHeader('X-Cache', 'HIT');
      return res.json({ results: hit.results, searchAvailable: true });
    }
    // Stale — evict and re-fetch
    searchCache.delete(cacheKey);
  }

  if (mode === 'cloud_safe' || apiKey) {
    try {
      const results = await searchViaYouTubeDataApi(query, apiKey);
      if (results.length > 0) {
        if (searchCache.size >= 100) {
          const oldestKey = searchCache.keys().next().value;
          searchCache.delete(oldestKey);
        }
        searchCache.set(cacheKey, { results, cachedAt: Date.now() });
      }
      return res.json({ results, searchAvailable: true });
    } catch (err) {
      console.warn(`[Search] YouTube Data API search failed for "${query}": ${err.message}`);
      return res.json({ results: [], searchAvailable: true, error: 'Search temporarily unavailable.' });
    }
  }

  try {
    const args = [
      '--no-playlist',
      '--flat-playlist',
      '--no-check-certificates',
      '--socket-timeout', '6',
      '--print', '%(id)s\t%(title)s\t%(duration_string)s'
    ];
    if (process.execPath) {
      args.push('--js-runtimes', `node:${process.execPath}`);
    }
    args.push('--', `ytsearch4:${query}`);

    const proc = spawn('yt-dlp', args);
    let output = '';
    let stderrOutput = '';
    let timedOut = false;

    const killTimer = setTimeout(() => {
      timedOut = true;
      try { proc.kill('SIGKILL'); } catch (_) {}
    }, 7000);

    proc.stdout.on('data', chunk => { output += chunk.toString(); });
    proc.stderr.on('data', chunk => { stderrOutput += chunk.toString(); });

    proc.on('close', code => {
      clearTimeout(killTimer);
      if (code !== 0 || timedOut) {
        const parsed = parseYtdlpStderr(stderrOutput);
        const detail = parsed.summary || stderrOutput.trim() || (timedOut ? 'timed out' : `exit code ${code}`);
        console.warn(`[Search] yt-dlp search failed for "${query}" (code=${code}): ${detail}`);
      }

      const lines = output.split('\n').filter(Boolean);
      const results = [];

      for (const line of lines) {
        const parts = line.split('\t');
        if (parts.length >= 2) {
          const id = parts[0].trim();
          const title = parts[1].trim();
          const duration = parts[2] ? parts[2].trim() : '';
          if (id && /^[a-zA-Z0-9_-]{11}$/.test(id)) {
            results.push({
              id,
              title,
              duration,
              url: `https://www.youtube.com/watch?v=${id}`,
              thumbnail: `https://i.ytimg.com/vi/${id}/mqdefault.jpg`
            });
          }
        }
      }

      if (results.length > 0) {
        // Evict oldest entries when cache exceeds 100 entries
        if (searchCache.size >= 100) {
          const oldestKey = searchCache.keys().next().value;
          searchCache.delete(oldestKey);
        }
        searchCache.set(cacheKey, { results, cachedAt: Date.now() });
      }

      if (!res.headersSent) res.json({ results, searchAvailable: true });
    });

    proc.on('error', err => {
      clearTimeout(killTimer);
      console.error(`[Search] yt-dlp spawn error for "${query}": ${err.message}`);
      if (!res.headersSent) res.json({ results: [], searchAvailable: true });
    });
  } catch (err) {
    console.error(`[Search] Unexpected error for "${query}":`, err.message);
    if (!res.headersSent) res.json({ results: [], searchAvailable: true });
  }
});

async function getVideoTitle(videoId, { allowYtdlp = (getPlaybackMode() !== 'cloud_safe') } = {}) {
  if (titleCache.has(videoId)) {
    return titleCache.get(videoId);
  }

  const fetchFn = getFetchFn();

  try {
    const res = await fetchFn(`https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v=${videoId}&format=json`, {
      signal: AbortSignal.timeout(2500)
    });
    if (res.ok) {
      const data = await res.json();
      if (data.title) {
        titleCache.set(videoId, data.title);
        saveTitleCache();
        return data.title;
      }
    }
  } catch (_) {}

  const apiKey = (process.env.YOUTUBE_API_KEY || '').trim();
  if (apiKey) {
    try {
      const res = await fetchFn(
        `https://www.googleapis.com/youtube/v3/videos?part=snippet&id=${encodeURIComponent(videoId)}&key=${encodeURIComponent(apiKey)}`,
        { signal: AbortSignal.timeout(3000) }
      );
      if (res.ok) {
        const data = await res.json();
        const apiTitle = data?.items?.[0]?.snippet?.title;
        if (apiTitle) {
          titleCache.set(videoId, apiTitle);
          saveTitleCache();
          return apiTitle;
        }
      }
    } catch (_) {}
  }

  if (!allowYtdlp) {
    return videoId;
  }

  const cookiesArgFile = fs.existsSync(COOKIES_FILE) ? COOKIES_FILE : null;
  return withTempCookiesCopy(cookiesArgFile, tempCookiesPath => new Promise(resolve => {
    const execArgs = [
      '--no-playlist',
      '--no-check-certificates',
      '--socket-timeout', '4',
      '--retries', '1',
      '--no-download',
      '--get-title'
    ];
    if (process.execPath) {
      execArgs.push('--js-runtimes', `node:${process.execPath}`);
    }
    if (tempCookiesPath) {
      execArgs.push('--cookies', tempCookiesPath);
    }
    if (fs.existsSync(FFMPEG_BIN)) {
      execArgs.push('--ffmpeg-location', FFMPEG_BIN);
    }
    execArgs.push('--', `https://www.youtube.com/watch?v=${videoId}`);

    execFile('yt-dlp', execArgs, { timeout: 4500 }, (err, stdout, stderr) => {
      if (err && stderr) {
        const parsed = parseYtdlpStderr(stderr);
        if (parsed.summary) {
          console.warn(`[getVideoTitle] yt-dlp failed for ${videoId}: ${parsed.summary}`);
        }
      }
      const title = (stdout || '').trim();
      const resolved = title || videoId;
      if (title) {
        titleCache.set(videoId, title);
        saveTitleCache();
      }
      resolve(resolved);
    });
  }));
}

const DEFAULT_DOWNLOADER = {
  downloadAudio: defaultDownloadAudio,
  findCached: defaultFindCached,
  getVideoTitle,
  syncCookiesFromEnv: defaultSyncCookiesFromEnv
};

app.locals.downloader = { ...DEFAULT_DOWNLOADER };

function setDownloaderOverrides(overrides = null) {
  if (!overrides) {
    app.locals.downloader = { ...DEFAULT_DOWNLOADER };
    return app.locals.downloader;
  }
  app.locals.downloader = {
    ...DEFAULT_DOWNLOADER,
    ...overrides
  };
  return app.locals.downloader;
}

function setPlaybackMode(mode = null) {
  if (!mode) {
    delete app.locals.playbackMode;
    return getPlaybackMode();
  }
  app.locals.playbackMode = mode;
  return getPlaybackMode();
}

const ROOM_ID_VALIDATOR = /^[A-Z0-9]{4,10}$/;

function resolveRequestUserName(req) {
  const { userName: bodyUserName } = req.body || {};
  let headerUserName = req.headers['x-user-name'];
  if (headerUserName) {
    try { headerUserName = decodeURIComponent(headerUserName); } catch (_) {}
  }
  return sanitizeUserName(bodyUserName || headerUserName, 'Host');
}

function resolveRequestUserToken(req) {
  let raw = req.headers['x-user-token'] || req.query.token || (req.body && req.body.userToken) || '';
  if (typeof raw !== 'string') return '';
  try { raw = decodeURIComponent(raw); } catch (_) {}
  return raw.trim();
}

function isRoomMember(req, room) {
  const token = resolveRequestUserToken(req);
  if (!token || !room || !room.users) return false;
  if (room.users.has(token)) return true;
  for (const u of room.users.values()) {
    if (u.userToken === token) return true;
  }
  return false;
}

// ── Cloud-safe YouTube IFrame endpoint ────────────────────────────────────────
async function handleAddYouTubeTrack(req, res) {
  const roomId = (req.params.roomId || '').toUpperCase();
  if (!ROOM_ID_VALIDATOR.test(roomId)) return res.status(400).json({ error: 'Invalid room ID' });

  const room = rooms.get(roomId);
  if (!room) return res.status(404).json({ error: 'Room not found' });
  if (!isRoomMember(req, room)) return res.status(403).json({ error: 'You must join the room before adding songs' });

  const userName = resolveRequestUserName(req);
  const videoId = extractVideoId((req.body && req.body.url) || '');
  if (!videoId) return res.status(400).json({ error: 'Invalid YouTube URL or Video ID' });

  const thumbnail = `https://i.ytimg.com/vi/${videoId}/mqdefault.jpg`;
  const downloader = app.locals.downloader || DEFAULT_DOWNLOADER;

  let resolvedTitle = null;
  try {
    resolvedTitle = await downloader.getVideoTitle(videoId, { allowYtdlp: false });
  } catch (err) {
    console.warn(`[YouTube IFrame] Title lookup failed for ${videoId}: ${err.message}`);
  }
  const bodyTitle = (req.body && typeof req.body.title === 'string') ? req.body.title.trim().slice(0, 140) : '';
  const trackName = (typeof resolvedTitle === 'string' && resolvedTitle.trim() && resolvedTitle !== videoId)
    ? resolvedTitle.trim()
    : (bodyTitle || videoId);

  notifyTrackAdded(roomId, room, {
    sourceType: 'youtube_iframe',
    videoId,
    audioFile: null,
    trackName,
    addedBy: userName,
    thumbnail
  });
  console.log(`[Room ${roomId}] YouTube IFrame track added: ${trackName} (${videoId})`);

  return res.json({
    success: true,
    mode: 'youtube_iframe',
    sourceType: 'youtube_iframe',
    videoId,
    trackName,
    thumbnail
  });
}

app.post('/room/:roomId/youtube', rateLimit(30, 60000, 'yt'), handleAddYouTubeTrack);

// ── YouTube download endpoint (cloud_safe delegates to YouTube IFrame) ────────
app.post('/download/:roomId', rateLimit(30, 60000, 'download'), async (req, res) => {
  if (getPlaybackMode() === 'cloud_safe') {
    return handleAddYouTubeTrack(req, res);
  }

  const roomId = (req.params.roomId || '').toUpperCase();
  if (!ROOM_ID_VALIDATOR.test(roomId)) return res.status(400).json({ error: 'Invalid room ID' });

  const room = rooms.get(roomId);
  if (!room) return res.status(404).json({ error: 'Room not found' });
  if (!isRoomMember(req, room)) return res.status(403).json({ error: 'You must join the room before adding songs' });
  if (room.downloading) return res.status(409).json({ error: 'Already downloading' });

  const userName = resolveRequestUserName(req);

  const videoId = extractVideoId((req.body && req.body.url) || '');
  if (!videoId) return res.status(400).json({ error: 'Invalid YouTube URL or Video ID' });

  const thumbnail = `https://i.ytimg.com/vi/${videoId}/mqdefault.jpg`;

  // Respond immediately — progress comes via socket
  res.json({ success: true, mode: 'audio_download', videoId, thumbnail });

  const downloader = app.locals.downloader || DEFAULT_DOWNLOADER;

  try {
    // Cache hit — serve instantly
    const cachedFile = downloader.findCached(videoId);
    if (cachedFile) {
      console.log(`[Cache HIT] ${videoId} → ${cachedFile}`);
      io.to(roomId).emit('download-progress', { percent: 100, status: 'done' });
      let resolvedTitle = null;
      try {
        resolvedTitle = await downloader.getVideoTitle(videoId);
      } catch (titleErr) {
        console.warn(`[Cache HIT] Title lookup failed for ${videoId}: ${titleErr.message}`);
      }
      const trackName = (typeof resolvedTitle === 'string' && resolvedTitle.trim()) ? resolvedTitle : videoId;
      notifyTrackAdded(roomId, room, {
        sourceType: 'upload',
        videoId: null,
        audioFile: cachedFile,
        trackName,
        addedBy: userName,
        thumbnail
      });
      return;
    }

    // Cache miss — download
    console.log(`[Cache MISS] Downloading ${videoId} for room ${roomId}`);
    room.downloading = true;
    io.to(roomId).emit('download-start', { videoId, thumbnail });

    const { filePath, title } = await downloader.downloadAudio(videoId, roomId);
    const finalPath = await compressAudioIfLarge(filePath);

    // Fetch clean title if yt-dlp didn't provide one
    const trackName = (typeof title === 'string' && title.trim() && title !== videoId) ? title : videoId;
    notifyTrackAdded(roomId, room, {
      sourceType: 'upload',
      videoId: null,
      audioFile: finalPath,
      trackName,
      addedBy: userName,
      thumbnail
    });
    room.downloading = false;
    console.log(`[Room ${roomId}] Track loaded: ${trackName}`);
  } catch (err) {
    room.downloading = false;
    console.error(`[Room ${roomId}] Download error [${err.code || 'ERROR'}]: ${err.message}`);
    io.to(roomId).emit('download-error', {
      message: err.message,
      code: err.code || 'DOWNLOAD_FAILED',
      ytdlpError: err.ytdlpError || null,
      fallbackError: err.fallbackError || null,
      videoId
    });
  }
});

// ── File upload endpoint ──────────────────────────────────────────────────────
app.post('/upload/:roomId', rateLimit(10, 60000, 'upload'), (req, res) => {
  const roomId = (req.params.roomId || '').toUpperCase();
  if (!ROOM_ID_VALIDATOR.test(roomId)) return res.status(400).json({ error: 'Invalid room ID' });

  req.setTimeout(300000); // 5 minutes for mobile uploads
  res.setTimeout(300000);

  const room = rooms.get(roomId);
  if (!room) return res.status(404).json({ error: 'Room not found' });
  if (!isRoomMember(req, room)) return res.status(403).json({ error: 'You must join the room before uploading files' });
  const userToken = resolveRequestUserToken(req);
  let rawName = req.headers['x-user-name'] || req.query.userName || 'Host';
  if (rawName) {
    try { rawName = decodeURIComponent(rawName); } catch (_) {}
  }

  // Mark user as actively uploading so they are protected from disconnect / host-transfer
  let uploadingUser = null;
  if (room) {
    if (userToken) uploadingUser = room.users.get(userToken);
    if (!uploadingUser) {
      for (const u of room.users.values()) {
        if (u.name === rawName || (u.isHost && !uploadingUser)) uploadingUser = u;
      }
    }
    if (uploadingUser) {
      uploadingUser.isUploading = true;
      if (uploadingUser.disconnectTimer) {
        clearTimeout(uploadingUser.disconnectTimer);
        uploadingUser.disconnectTimer = null;
      }
    }
  }

  upload.single('audio')(req, res, err => {
    if (uploadingUser) {
      uploadingUser.isUploading = false;
      // Fix 3a: If user went offline during upload, start the disconnect grace timer now
      if (uploadingUser.offline && !uploadingUser.disconnectTimer && room) {
        const userToken = uploadingUser.userToken;
        console.log(`[Room ${roomId}] Upload finished but user ${uploadingUser.name} is offline — starting grace timer`);
        uploadingUser.disconnectTimer = setTimeout(() => {
          const curRoom = rooms.get(roomId);
          if (!curRoom) return;
          let curUserKey = null;
          let curUser = null;
          for (const [k, u] of curRoom.users.entries()) {
            if (u.userToken === userToken) { curUserKey = k; curUser = u; break; }
          }
          if (!curUser || !curUser.offline || curUser.isUploading) return;
          const wasHost = curUser.isHost;
          curRoom.users.delete(curUserKey);
          console.log(`[Room ${roomId}] ${curUser.name} post-upload grace expired -> removed`);
          if (curRoom.users.size === 0) { cleanupRoom(roomId); return; }
          if (wasHost) {
            const remaining = [...curRoom.users.values()];
            const creator = curRoom.creatorToken ? curRoom.users.get(curRoom.creatorToken) : null;
            const nextHost = (creator && !creator.offline) ? creator : (remaining.find(u => !u.offline) || remaining[0]);
            if (nextHost) {
              nextHost.isHost = true;
              curRoom.hostId = nextHost.socketId;
              curRoom.hostToken = nextHost.userToken;
            }
          }
          io.to(roomId).emit('user-left', { userId: curUser.socketId, name: curUser.name, users: publicRoom(curRoom).users, newHostId: curRoom.hostId });
        }, RECONNECT_GRACE_MS);
      }
    }

    if (err) {
      if (err.code === 'LIMIT_FILE_SIZE') {
        return res.status(400).json({ error: 'File is too large. Max 50 MB.' });
      }
      if (err.message === 'Request aborted' || err.code === 'ECONNRESET') {
        console.log(`[Upload] Client aborted upload for room ${roomId}`);
        return;
      }
      return res.status(400).json({ error: err.message || 'Upload failed' });
    }

    if (!room) return res.status(404).json({ error: 'Room not found' });
    if (!req.file) return res.status(400).json({ error: 'No valid audio file received' });

    const finalUserName = (req.body && req.body.userName) || rawName || 'Host';
    const trackName = req.file.originalname.replace(/\.[^/.]+$/, '');

    // Optimize large uploads for fast mobile downloading on slow networks
    compressAudioIfLarge(req.file.path).then(finalPath => {
      notifyTrackAdded(roomId, room, {
        sourceType: 'upload',
        videoId: null,
        audioFile: finalPath,
        trackName,
        addedBy: finalUserName,
        thumbnail: null
      });
      enforceUploadsDiskCap();
      console.log(`[Room ${roomId}] File ready: ${trackName}`);
      res.json({ success: true, trackName });
    }).catch(compErr => {
      console.warn(`[Room ${roomId}] Compression fallback:`, compErr.message);
      notifyTrackAdded(roomId, room, {
        sourceType: 'upload',
        videoId: null,
        audioFile: req.file.path,
        trackName,
        addedBy: finalUserName,
        thumbnail: null
      });
      enforceUploadsDiskCap();
      res.json({ success: true, trackName });
    });
  });
});

// ── Stream audio ──────────────────────────────────────────────────────────────
app.get('/audio/:roomId', (req, res) => {
  const roomId = req.params.roomId.toUpperCase();
  const room = rooms.get(roomId);
  if (!room) return res.status(404).json({ error: 'Room not found' });

  let filePath = room.audioFile;
  let targetTrack = null;
  if (req.query.idx !== undefined) {
    const idx = parseInt(req.query.idx, 10);
    targetTrack = room.playlist[idx] || null;
    if (targetTrack && resolveTrackSourceType(targetTrack) === 'youtube_iframe') {
      return res.status(404).json({ error: 'No audio stream for YouTube IFrame track' });
    }
    if (targetTrack && targetTrack.audioFile && fs.existsSync(targetTrack.audioFile)) {
      filePath = targetTrack.audioFile;
    }
  } else if (room.sourceType === 'youtube_iframe') {
    return res.status(404).json({ error: 'No audio stream for YouTube IFrame track' });
  }

  // If path is missing or doesn't exist on disk, attempt fallback resolution from CACHE
  if (!filePath || !fs.existsSync(filePath)) {
    if (room.trackName) {
      const vid = extractVideoId(room.trackName) || extractVideoId(room.audioFile || '');
      if (vid) {
        try {
          const cached = (app.locals.downloader?.findCached || defaultFindCached)(vid);
          if (cached) filePath = cached;
        } catch (err) {
          console.warn(`[Audio 404] Cache lookup failed for ${vid}: ${err.message}`);
        }
      }
    }
  }

  if (!filePath || !fs.existsSync(filePath)) {
    console.warn(`[Audio 404] File not found for room ${roomId}: ${filePath}`);
    return res.status(404).json({ error: 'No audio available' });
  }

  const stats = fs.statSync(filePath);
  const fileSize = stats.size;
  const range = req.headers.range;
  const etag = `"${fileSize.toString(16)}-${Math.floor(stats.mtimeMs).toString(16)}"`;

  // Detect correct content type from file extension
  const ext = path.extname(filePath).toLowerCase();
  const MIME = {
    '.mp3': 'audio/mpeg',
    '.webm': 'audio/webm',
    '.m4a': 'audio/mp4',
    '.mp4': 'audio/mp4',
    '.opus': 'audio/ogg',
    '.ogg': 'audio/ogg',
    '.wav': 'audio/wav',
    '.flac': 'audio/flac',
    '.aac': 'audio/aac',
    '.wma': 'audio/x-ms-wma',
  };
  const contentType = MIME[ext] || 'audio/mpeg';

  res.setHeader('ETag', etag);
  res.setHeader('Cache-Control', 'public, max-age=86400'); // Cache for 24 hours

  if (req.headers['if-none-match'] === etag) {
    return res.status(304).end();
  }

  if (range) {
    const match = /^bytes=(\d*)-(\d*)$/.exec(String(range).trim());
    if (!match || (!match[1] && !match[2])) {
      res.setHeader('Content-Range', `bytes */${fileSize}`);
      return res.status(416).end();
    }
    let start;
    let end;
    if (!match[1]) {
      const suffixLen = parseInt(match[2], 10);
      start = Math.max(0, fileSize - suffixLen);
      end = fileSize - 1;
    } else {
      start = parseInt(match[1], 10);
      end = match[2] ? Math.min(parseInt(match[2], 10), fileSize - 1) : fileSize - 1;
    }
    if (!Number.isInteger(start) || !Number.isInteger(end) || start < 0 || start >= fileSize || start > end) {
      res.setHeader('Content-Range', `bytes */${fileSize}`);
      return res.status(416).end();
    }
    res.writeHead(206, {
      'Content-Range': `bytes ${start}-${end}/${fileSize}`,
      'Accept-Ranges': 'bytes',
      'Content-Length': end - start + 1,
      'Content-Type': contentType,
      'Cache-Control': 'public, max-age=86400',
    });
    fs.createReadStream(filePath, { start, end }).pipe(res);
  } else {
    res.writeHead(200, {
      'Content-Length': fileSize,
      'Content-Type': contentType,
      'Accept-Ranges': 'bytes',
      'Cache-Control': 'public, max-age=86400',
    });
    fs.createReadStream(filePath).pipe(res);
  }
});

// ─── Socket.io ────────────────────────────────────────────────────────────────
io.on('connection', socket => {
  console.log(`[Socket] +${socket.id}`);

  socket.on('ping', () => socket.emit('pong', { serverTime: Date.now() }));
  socket.on('ping-clock', cb => { if (typeof cb === 'function') cb({ serverTime: Date.now() }); });

  // Live floating emoji reaction burst
  socket.on('send-reaction', ({ roomId, emoji, userName }) => {
    if (!roomId || !emoji) return;
    const safeEmoji = String(emoji).slice(0, 10);
    const safeName = String(userName || 'Someone').slice(0, 25);
    io.to(roomId.toUpperCase()).emit('reaction', {
      emoji: safeEmoji,
      userName: safeName,
      userId: socket.id,
      timestamp: Date.now()
    });
  });

  // Create room
  socket.on('create-room', ({ userName, userToken }, cb) => {
    const id = genId();
    const token = userToken || socket.id;
    const cleanName = sanitizeUserName(userName, 'Host');
    const room = makeRoom(id, socket.id, cleanName, token);
    rooms.set(id, room);
    socket.join(id);
    socket.data.roomId = id;
    socket.data.userToken = token;
    console.log(`[Room ${id}] Created by ${cleanName} (token: ${token})`);
    if (typeof cb === 'function') {
      cb({ success: true, isHost: true, room: publicRoom(room) });
    }
  });

  // Join or Rejoin room
  socket.on('join-room', ({ roomId, userName, userToken }, cb) => {
    if (!roomId) return typeof cb === 'function' && cb({ error: 'Room ID required' });
    const id = roomId.toUpperCase();
    const room = rooms.get(id);
    if (!room) return typeof cb === 'function' && cb({ error: 'Room not found' });

    const token = userToken || socket.id;
    const cleanName = sanitizeUserName(userName, 'Guest');
    let user = room.users.get(token);

    // 1. If not found by map key, look up by stored userToken
    if (!user) {
      for (const [k, u] of room.users.entries()) {
        if (u.userToken === token || k === token) {
          user = u;
          if (k !== token) {
            room.users.delete(k);
            room.users.set(token, user);
          }
          break;
        }
      }
    }

    // 2. If still not found, check if there is an offline user with the same name to reclaim
    if (!user && cleanName) {
      for (const [k, u] of room.users.entries()) {
        if (u.offline && u.name.trim().toLowerCase() === cleanName.toLowerCase()) {
          user = u;
          room.users.delete(k);
          room.users.set(token, user);
          break;
        }
      }
    }

    if (user) {
      // Rejoining existing session!
      if (user.disconnectTimer) {
        clearTimeout(user.disconnectTimer);
        user.disconnectTimer = null;
      }
      user.socketId = socket.id;
      user.userToken = token;
      user.offline = false;
      user.isUploading = false;
      if (cleanName) user.name = cleanName;

      // BUG FIX 1: Reset allOfflineSince — user is back online, cancel GC reaper countdown.
      // Previously this was not reset here, so the GC reaper would still delete the room
      // even if a user successfully reconnected within the grace window.
      room.allOfflineSince = 0;

      // If user was creator or host, or only online user, restore host status!
      if (token === room.creatorToken || token === room.hostToken || user.isHost || [...room.users.values()].filter(u => !u.offline).length <= 1) {
        if (token === room.creatorToken) {
          for (const u of room.users.values()) {
            if (u !== user) u.isHost = false;
          }
        }
        user.isHost = true;
        room.hostId = socket.id;
        room.hostToken = token;
      }

      socket.join(id);
      socket.data.roomId = id;
      socket.data.userToken = token;

      io.to(id).emit('user-status-changed', {
        users: publicRoom(room).users,
        reconnectedName: user.name
      });
      console.log(`[Room ${id}] ${user.name} reconnected (token: ${token}, socket: ${socket.id}, isHost: ${user.isHost})`);
    } else {
      // New user joining
      if (room.users.size >= MAX_ROOM) return typeof cb === 'function' && cb({ error: 'Room is full (max 4)' });

      user = { name: cleanName, isHost: false, socketId: socket.id, userToken: token, offline: false, disconnectTimer: null };
      room.users.set(token, user);
      socket.join(id);
      socket.data.roomId = id;
      socket.data.userToken = token;

      // BUG FIX 1 (new join path): A new guest joining also means the room has at least one
      // online user — reset allOfflineSince to cancel any pending GC reaper countdown.
      room.allOfflineSince = 0;

      // io.to() (not socket.to()) so the joiner themselves also receives
      // the updated user list and can render it immediately.
      io.to(id).emit('user-joined', {
        userId: socket.id, name: cleanName,
        users: publicRoom(room).users
      });
      console.log(`[Room ${id}] ${cleanName} joined`);
    }

    // Compute exact synced position for the joiner
    let syncPos = room.position;
    let syncPlayAt = null;
    if (room.isPlaying) {
      const now = Date.now();
      if (now >= room.serverTimeAtUpdate) {
        const elapsed = (now - room.serverTimeAtUpdate) / 1000;
        syncPos = Math.max(0, room.position + elapsed);
      }
      syncPlayAt = now + SYNC_DELAY;
    }

    if (typeof cb === 'function') {
      cb({
        success: true,
        isHost: user.isHost,
        room: {
          ...publicRoom(room),
          position: syncPos,
          joinedAt: Date.now(),
          serverTimeAtUpdate: Date.now(),
          playAt: syncPlayAt
        }
      });
    }
  });

  function canControlRoom(room, sock) {
    const token = sock.data.userToken;
    const isHostOrCreator = (sock.id === room.hostId || token === room.hostToken || token === room.creatorToken);
    if (isHostOrCreator) return true;
    const onlineUsers = [...room.users.values()].filter(u => !u.offline);
    return onlineUsers.length <= 1;
  }

  // Playback events — host/creator (or solo listener) only
  socket.on('play', ({ position } = {}) => {
    const room = rooms.get(socket.data.roomId);
    if (!room) return;
    if (!canControlRoom(room, socket)) {
      return socket.emit('error-msg', { message: 'Only the host can control playback' });
    }
    // Fix 2b: Validate position input
    const pos = (typeof position === 'number' && Number.isFinite(position) && position >= 0) ? position : 0;
    const now = Date.now();
    const playAt = now + SYNC_DELAY; // scheduled future start time
    room.isPlaying = true;
    room.position = pos;
    room.positionHistory = [];
    room.serverTimeAtUpdate = playAt; // Position is valid starting at playAt
    room.playAt = playAt;
    room.allOfflineSince = 0; // Reset: at least one user is driving playback
    io.to(room.id).emit('play', { position: pos, playAt });
  });

  // Host real-time playback position pulse relay with server-side moving average smoothing
  socket.on('host-pulse', ({ position, serverTime, hardwareLatency } = {}) => {
    const room = rooms.get(socket.data.roomId);
    if (!room) return;
    const user = room.users.get(socket.data.userToken);
    if (!user || !user.isHost) return;

    // Fix 2b: Validate position and serverTime inputs
    if (typeof position !== 'number' || !Number.isFinite(position) || position < 0) return;
    if (typeof serverTime !== 'number' || !Number.isFinite(serverTime)) return;

    // Fix 2c: Reject stale host-pulses (>10s old) — e.g. buffered frames flushed after phone wake
    const now = Date.now();
    if (Math.abs(now - serverTime) > 10000) {
      console.log(`[Room ${room.id}] Rejected stale host-pulse (age: ${Math.abs(now - serverTime)}ms)`);
      return;
    }

    if (typeof hardwareLatency === 'number' && Number.isFinite(hardwareLatency)) {
      room.hostHardwareLatency = hardwareLatency;
    }

    // Maintain 5-sample rolling history on server. Each entry stores position as-of its capture time.
    room.positionHistory.push({ pos: position, capturedAt: serverTime });
    if (room.positionHistory.length > 5) room.positionHistory.shift();

    // Server calculates smoothed average: advance each sample to 'now' and average them
    const avgPos = room.positionHistory.reduce((sum, s) => {
      const sElapsedSec = (now - s.capturedAt) / 1000;
      return sum + (s.pos + sElapsedSec);
    }, 0) / room.positionHistory.length;

    room.position = avgPos;
    room.serverTimeAtUpdate = now;
    room.lastHostPulseTime = now;

    socket.to(room.id).emit('sync-pulse', {
      position: avgPos,
      serverTime: now,
      isPlaying: room.isPlaying,
      hostHardwareLatency: room.hostHardwareLatency || 0
    });
  });

  socket.on('pause', ({ position } = {}) => {
    const room = rooms.get(socket.data.roomId);
    if (!room) return;
    if (!canControlRoom(room, socket)) {
      return socket.emit('error-msg', { message: 'Only the host can control playback' });
    }
    // Fix 2b: Validate position input
    const pos = (typeof position === 'number' && Number.isFinite(position) && position >= 0) ? position : room.position;
    room.isPlaying = false;
    room.position = pos;
    room.positionHistory = [];
    room.serverTimeAtUpdate = Date.now();
    io.to(room.id).emit('pause', { position: room.position });
  });

  socket.on('seek', ({ position } = {}) => {
    const room = rooms.get(socket.data.roomId);
    if (!room) return;
    if (!canControlRoom(room, socket)) {
      return socket.emit('error-msg', { message: 'Only the host can control playback' });
    }
    // Fix 2b: Validate position input
    const pos = (typeof position === 'number' && Number.isFinite(position) && position >= 0) ? position : 0;
    const now = Date.now();
    const playAt = room.isPlaying ? now + SYNC_DELAY : null;
    room.position = pos;
    room.positionHistory = [];
    room.serverTimeAtUpdate = playAt || now;
    if (playAt) room.playAt = playAt;
    io.to(room.id).emit('seek', { position: pos, playAt, isPlaying: room.isPlaying });
  });

  // Playlist track selection (Host or Creator)
  socket.on('select-track', ({ index, autoPlay } = {}) => {
    const room = rooms.get(socket.data.roomId);
    if (!room || index < 0 || index >= room.playlist.length) return;

    const token = socket.data.userToken;
    if (!canControlRoom(room, socket)) {
      return socket.emit('error-msg', { message: 'Only the host can switch songs' });
    }

    // If creator is switching, ensure creator has host role
    if (token === room.creatorToken && !room.users.get(token)?.isHost) {
      for (const u of room.users.values()) u.isHost = (u.userToken === token);
      room.hostId = socket.id;
      room.hostToken = token;
      io.to(room.id).emit('user-status-changed', { users: publicRoom(room).users });
    }

    const shouldAutoPlay = autoPlay !== false;
    const now = Date.now();
    const track = room.playlist[index];
    const sourceType = resolveTrackSourceType(track);
    const playAt = shouldAutoPlay ? now + 1000 : null;

    room.currentTrackIndex = index;
    room.sourceType = sourceType;
    room.videoId = sourceType === 'youtube_iframe' ? (track.videoId || null) : null;
    room.audioFile = sourceType === 'upload' ? (track.audioFile || null) : null;
    room.trackName = track.trackName;
    room.thumbnail = track.thumbnail || null;
    room.isPlaying = shouldAutoPlay;
    room.position = 0;
    room.positionHistory = [];
    room.serverTimeAtUpdate = playAt || now;
    room.playAt = playAt;

    io.to(room.id).emit('track-loaded', {
      sourceType: room.sourceType,
      videoId: room.videoId,
      trackName: track.trackName,
      thumbnail: room.thumbnail,
      audioUrl: sourceType === 'upload' ? getAudioUrl(room.id, room) : null,
      playlist: sanitizePlaylist(room.playlist),
      currentTrackIndex: room.currentTrackIndex,
      autoPlay: shouldAutoPlay,
      playAt
    });
    console.log(`[Room ${room.id}] Switched to track #${index} (${sourceType}): ${track.trackName} (autoPlay: ${shouldAutoPlay})`);
  });

  // Transfer host privileges to another user in the room (Host only)
  socket.on('make-host', ({ targetUserToken }, cb) => {
    const room = rooms.get(socket.data.roomId);
    if (!room) return;

    if (socket.id !== room.hostId && socket.data.userToken !== room.hostToken) {
      return socket.emit('error-msg', { message: 'Only the current host can transfer host permissions' });
    }

    const newHost = room.users.get(targetUserToken);
    if (!newHost || newHost.offline) {
      return socket.emit('error-msg', { message: 'Target user is not available in room' });
    }

    // Reset host status for all users in room
    room.users.forEach(u => u.isHost = false);
    newHost.isHost = true;
    room.hostId = newHost.socketId;
    room.hostToken = targetUserToken;

    io.to(room.id).emit('user-status-changed', {
      users: publicRoom(room).users,
      newHostName: newHost.name,
      newHostToken: targetUserToken
    });

    console.log(`[Room ${room.id}] Host transferred to ${newHost.name} (token: ${targetUserToken})`);
    if (typeof cb === 'function') cb({ success: true });
  });

  // Playlist track deletion (Host only)
  socket.on('remove-track', ({ index }) => {
    const room = rooms.get(socket.data.roomId);
    if (!room || index < 0 || index >= room.playlist.length) return;

    if (socket.id !== room.hostId && socket.data.userToken !== room.hostToken) {
      return socket.emit('error-msg', { message: 'Only the host can remove songs' });
    }

    const [removed] = room.playlist.splice(index, 1);
    console.log(`[Room ${room.id}] Host removed track #${index}: ${removed.trackName}`);

    if (resolveTrackSourceType(removed) === 'upload' && isInsideDir(removed.audioFile, UPLOADS) && fs.existsSync(removed.audioFile)) {
      const stillInPlaylist = room.playlist.some(t => t.audioFile === removed.audioFile);
      if (!stillInPlaylist) try { fs.unlinkSync(removed.audioFile); } catch (_) { }
    }

    if (room.playlist.length === 0) {
      room.currentTrackIndex = -1;
      room.sourceType = null;
      room.videoId = null;
      room.audioFile = null;
      room.trackName = null;
      room.thumbnail = null;
      room.isPlaying = false;
      room.position = 0;
      room.positionHistory = [];
      io.to(room.id).emit('room-cleared', {});
      return;
    }

    if (index === room.currentTrackIndex) {
      const newIdx = Math.min(index, room.playlist.length - 1);
      const nextTrack = room.playlist[newIdx];
      const nextSourceType = resolveTrackSourceType(nextTrack);
      room.currentTrackIndex = newIdx;
      room.sourceType = nextSourceType;
      room.videoId = nextSourceType === 'youtube_iframe' ? (nextTrack.videoId || null) : null;
      room.audioFile = nextSourceType === 'upload' ? (nextTrack.audioFile || null) : null;
      room.trackName = nextTrack.trackName;
      room.thumbnail = nextTrack.thumbnail || null;
      room.isPlaying = false;
      room.position = 0;
      room.positionHistory = [];
      room.serverTimeAtUpdate = Date.now();

      io.to(room.id).emit('track-loaded', {
        sourceType: room.sourceType,
        videoId: room.videoId,
        trackName: nextTrack.trackName,
        thumbnail: room.thumbnail,
        audioUrl: nextSourceType === 'upload' ? getAudioUrl(room.id, room) : null,
        playlist: sanitizePlaylist(room.playlist),
        currentTrackIndex: room.currentTrackIndex
      });
    } else {
      if (index < room.currentTrackIndex) {
        room.currentTrackIndex--;
      }
      io.to(room.id).emit('playlist-updated', {
        playlist: sanitizePlaylist(room.playlist),
        currentTrackIndex: room.currentTrackIndex
      });
    }
  });

  // Explicit room leave (when user clicks "Leave Room")
  socket.on('leave-room', () => {
    const roomId = socket.data.roomId;
    const userToken = socket.data.userToken;
    const room = rooms.get(roomId);
    if (!room) return;

    let userKey = userToken;
    let user = room.users.get(userKey);
    if (!user) {
      for (const [k, u] of room.users.entries()) {
        if (u.socketId === socket.id || u.userToken === userToken) {
          userKey = k;
          user = u;
          break;
        }
      }
    }
    if (!user) return;

    if (user.disconnectTimer) clearTimeout(user.disconnectTimer);

    const wasHost = user.isHost;
    room.users.delete(userKey);
    socket.leave(roomId);
    delete socket.data.roomId;
    delete socket.data.userToken;

    console.log(`[Room ${roomId}] ${user.name} left explicitly`);

    const remainingUsers = [...room.users.values()];
    if (remainingUsers.length === 0) {
      cleanupRoom(roomId);
      return;
    }

    let newHostId = room.hostId;
    if (wasHost) {
      const nextOnlineUser = remainingUsers.find(u => !u.offline) || remainingUsers[0];
      if (nextOnlineUser) {
        nextOnlineUser.isHost = true;
        room.hostId = nextOnlineUser.socketId;
        for (const [t, u] of room.users.entries()) {
          if (u === nextOnlineUser) { room.hostToken = t; break; }
        }
        newHostId = nextOnlineUser.socketId;
      }
    }

    // Pause room playback if host leaves or no online users remain
    const activeOnline = remainingUsers.filter(u => !u.offline);
    if (activeOnline.length === 0 || wasHost) {
      room.isPlaying = false;
      io.to(roomId).emit('pause', { position: room.position });
    }

    io.to(roomId).emit('user-left', {
      userId: socket.id,
      name: user.name,
      users: publicRoom(room).users,
      newHostId
    });
  });

  // Disconnect with grace window for reconnection
  socket.on('disconnect', (reason) => {
    const roomId = socket.data.roomId;
    const userToken = socket.data.userToken;
    console.log(`[Socket] -${socket.id} disconnected (${reason})`);
    if (!roomId) return;
    const room = rooms.get(roomId);
    if (!room) return;

    let userKey = userToken;
    let user = room.users.get(userKey);
    if (!user) {
      for (const [k, u] of room.users.entries()) {
        if (u.socketId === socket.id || u.userToken === userToken) {
          userKey = k;
          user = u;
          break;
        }
      }
    }
    if (!user) return;

    // CRITICAL: If user is actively uploading a file, do not mark offline or start removal
    if (user.isUploading) {
      console.log(`[Room ${roomId}] User ${user.name} socket dropped during active upload — preserving active session.`);
      return;
    }

    const wasHost = user.isHost;
    user.offline = true;
    console.log(`[Room ${roomId}] ${user.name} went offline (${RECONNECT_GRACE_MS / 1000}s grace window started)`);

    // Fix 1d: If the host disconnects, immediately pause the room for all remaining clients
    if (wasHost && room.isPlaying) {
      const now = Date.now();
      const elapsed = (now - room.serverTimeAtUpdate) / 1000;
      room.position = room.position + (elapsed > 0 ? elapsed : 0);
      room.isPlaying = false;
      room.positionHistory = [];
      room.serverTimeAtUpdate = now;
      console.log(`[Room ${roomId}] Host disconnected — auto-paused at position ${room.position.toFixed(2)}s`);
      io.to(roomId).emit('pause', { position: room.position });
    }

    // Fix 1a: If ALL users are now offline, auto-pause the room
    const allOffline = [...room.users.values()].every(u => u.offline);
    if (allOffline) {
      if (room.isPlaying) {
        const now = Date.now();
        const elapsed = (now - room.serverTimeAtUpdate) / 1000;
        room.position = room.position + (elapsed > 0 ? elapsed : 0);
        room.isPlaying = false;
        room.positionHistory = [];
        room.serverTimeAtUpdate = now;
        console.log(`[Room ${roomId}] All users offline — auto-paused at position ${room.position.toFixed(2)}s`);
      }
      room.allOfflineSince = room.allOfflineSince || Date.now();
      console.log(`[Room ${roomId}] All users offline — room marked for GC reaper`);
    } else {
      room.allOfflineSince = 0;
    }

    io.to(roomId).emit('user-status-changed', {
      users: publicRoom(room).users
    });

    if (user.disconnectTimer) clearTimeout(user.disconnectTimer);

    // Fix 1c: Capture the userToken (stable) instead of relying on userKey which may be stale after re-keying
    const disconnectingUserToken = user.userToken;

    // Grace period before officially removing user / reassigning host
    user.disconnectTimer = setTimeout(() => {
      // Re-verify room and user status before taking destructive action
      const curRoom = rooms.get(roomId);
      if (!curRoom) return;

      // Fix 1c: Search by userToken (stable identifier) instead of stale userKey
      let curUserKey = null;
      let curUser = null;
      for (const [k, u] of curRoom.users.entries()) {
        if (u.userToken === disconnectingUserToken) {
          curUserKey = k;
          curUser = u;
          break;
        }
      }

      // If user is no longer offline or is actively uploading, do nothing!
      if (!curUser || !curUser.offline || curUser.isUploading) {
        console.log(`[Room ${roomId}] User ${user.name} is active/uploading/reconnected — canceling removal.`);
        return;
      }

      const wasHostAtExpiry = curUser.isHost;
      curRoom.users.delete(curUserKey);
      console.log(`[Room ${roomId}] ${curUser.name} grace period expired -> removed`);

      const remainingUsers = [...curRoom.users.values()];
      if (remainingUsers.length === 0) {
        cleanupRoom(roomId);
        return;
      }

      let newHostId = curRoom.hostId;
      if (wasHostAtExpiry) {
        // Fix 3b: Prefer room creator for host transfer, then first online user
        const creator = curRoom.creatorToken ? curRoom.users.get(curRoom.creatorToken) : null;
        const nextHost = (creator && !creator.offline) ? creator : (remainingUsers.find(u => !u.offline) || remainingUsers[0]);
        if (nextHost) {
          remainingUsers.forEach(u => u.isHost = false);
          nextHost.isHost = true;
          curRoom.hostId = nextHost.socketId;
          curRoom.hostToken = nextHost.userToken;
          newHostId = nextHost.socketId;
        }
      }

      // Update allOfflineSince after user removal
      const anyOnline = [...curRoom.users.values()].some(u => !u.offline);
      curRoom.allOfflineSince = anyOnline ? 0 : (curRoom.allOfflineSince || Date.now());

      io.to(roomId).emit('user-left', {
        userId: curUser.socketId || socket.id,
        name: curUser.name,
        users: publicRoom(curRoom).users,
        newHostId
      });
    }, RECONNECT_GRACE_MS);
  });
});

// ─── Continuous Room Sync Pulse (2.5-second fallback heartbeat) ───────────────
trackInterval(() => {
  const now = Date.now();
  rooms.forEach(room => {
    // If room is playing, has users, and host is not actively sending fresh pulses
    if (room.isPlaying && room.users.size > 0) {
      // Fix 2a: Skip heartbeat if host is offline — position math will be wrong
      const hostUser = room.hostToken ? room.users.get(room.hostToken) : null;
      if (hostUser && hostUser.offline) {
        return; // Host is offline, don't broadcast phantom sync-pulses
      }

      // Fix 1a: Skip heartbeat if ALL users are offline
      const anyOnline = [...room.users.values()].some(u => !u.offline);
      if (!anyOnline) return;

      if (now - (room.lastHostPulseTime || 0) < 4000) {
        return; // Suppress duplicate heartbeat when host pulse is active
      }
      if (now < room.serverTimeAtUpdate) return; // Skip while still in buffering delay
      const elapsed = (now - room.serverTimeAtUpdate) / 1000;
      const currentPosition = room.position + elapsed;
      io.to(room.id).emit('sync-pulse', {
        position: currentPosition,
        serverTime: now,
        isPlaying: true,
        hostHardwareLatency: room.hostHardwareLatency || 0
      });
    }
  });
}, 2500);

// ─── Fix 1b: Periodic Stale Room Reaper (30-second GC sweep) ─────────────────
trackInterval(() => {
  const now = Date.now();
  const EMPTY_ROOM_MAX_AGE = 5 * 60 * 1000; // 5 minutes for empty rooms with no content

  rooms.forEach((room, roomId) => {
    // Condition 1: Room has 0 users → delete immediately
    if (room.users.size === 0) {
      console.log(`[GC Reaper] Room ${roomId} has 0 users — deleting`);
      cleanupRoom(roomId);
      return;
    }

    // Condition 2: ALL users offline longer than grace period → force cleanup
    if (room.allOfflineSince > 0 && (now - room.allOfflineSince) > RECONNECT_GRACE_MS + 5000) {
      // BUG FIX 2: Verify users are *actually* still all offline before destroying the room.
      // allOfflineSince can be stale if a user reconnected but allOfflineSince wasn't reset
      // (e.g. via a code path that didn't call the join-room handler). This is the last
      // safety net against false-positive room deletion.
      const anyOnlineNow = [...room.users.values()].some(u => !u.offline);
      if (anyOnlineNow) {
        console.log(`[GC Reaper] Room ${roomId} has allOfflineSince set but a live user was found — resetting stale flag.`);
        room.allOfflineSince = 0;
        return;
      }

      console.log(`[GC Reaper] Room ${roomId} all users offline for ${Math.round((now - room.allOfflineSince) / 1000)}s — force-cleaning`);
      // Clear all disconnect timers
      for (const u of room.users.values()) {
        if (u.disconnectTimer) clearTimeout(u.disconnectTimer);
      }
      room.users.clear();
      cleanupRoom(roomId);
      return;
    }

    // Condition 3: Empty room (no playlist, no audio, no YouTube video) older than 5 minutes
    if (room.playlist.length === 0 && !room.audioFile && !room.videoId && !room.downloading) {
      if (room.createdAt && (now - room.createdAt) > EMPTY_ROOM_MAX_AGE) {
        const allOffline = [...room.users.values()].every(u => u.offline);
        if (allOffline) {
          console.log(`[GC Reaper] Room ${roomId} is empty/abandoned for ${Math.round((now - room.createdAt) / 1000)}s — deleting`);
          for (const u of room.users.values()) {
            if (u.disconnectTimer) clearTimeout(u.disconnectTimer);
          }
          room.users.clear();
          cleanupRoom(roomId);
        }
      }
    }
  });
}, 30000);

// Catch-all route to serve index.html for SPA page reloads / custom URLs
app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// Express Error Handler
app.use((err, req, res, next) => {
  if (err.message === 'Request aborted' || err.code === 'ECONNRESET') {
    console.log('[HTTP] Client aborted request');
    return;
  }
  console.error('[HTTP Error]', err.message);
  res.status(500).json({ error: err.message || 'Internal server error' });
});

// ─── Start ────────────────────────────────────────────────────────────────────
server.timeout = 300000; // 5 minutes
server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;

function startServer(port = PORT, host = '0.0.0.0') {
  if (getPlaybackMode() !== 'cloud_safe') {
    defaultSyncCookiesFromEnv();
  }
  return new Promise((resolve, reject) => {
    const onError = err => {
      server.off('listening', onListening);
      reject(err);
    };
    const onListening = () => {
      server.off('error', onError);
      const os = require('os');
      const interfaces = os.networkInterfaces();
      const addresses = [];
      for (const name of Object.keys(interfaces)) {
        for (const iface of interfaces[name]) {
          if (iface.family === 'IPv4' && !iface.internal) {
            addresses.push(iface.address);
          }
        }
      }
      const addr = server.address();
      const actualPort = typeof addr === 'object' && addr ? addr.port : port;
      console.log(`\n🎵 SyncPlay running at:`);
      console.log(`   ➜ Local:   http://localhost:${actualPort}`);
      addresses.forEach(ip => {
        console.log(`   ➜ Network (Phone/Wi-Fi): http://${ip}:${actualPort}`);
      });
      console.log(`   ➜ Healthcheck: http://localhost:${actualPort}/health\n`);
      resolve(server);
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(port, host);
  });
}

async function shutdown() {
  for (const timer of backgroundIntervals) {
    clearInterval(timer);
  }
  backgroundIntervals.length = 0;

  for (const room of rooms.values()) {
    for (const u of room.users.values()) {
      if (u.disconnectTimer) {
        clearTimeout(u.disconnectTimer);
        u.disconnectTimer = null;
      }
    }
  }

  if (typeof server.closeAllConnections === 'function') {
    try { server.closeAllConnections(); } catch (_) {}
  }

  await new Promise(resolve => {
    try {
      io.close(() => resolve());
    } catch (_) {
      resolve();
    }
  });

  if (server.listening) {
    await new Promise(resolve => {
      server.close(() => resolve());
    });
  }
}

if (require.main === module) {
  process.on('uncaughtException', err => {
    console.error('[UNCAUGHT EXCEPTION]', err);
  });
  process.on('unhandledRejection', reason => {
    console.error('[UNHANDLED REJECTION]', reason);
  });

  const handleSignal = signal => {
    console.log(`[SyncPlay] ${signal} received. Closing HTTP server gracefully...`);
    shutdown().then(() => process.exit(0));
  };
  process.on('SIGTERM', () => handleSignal('SIGTERM'));
  process.on('SIGINT', () => handleSignal('SIGINT'));

  startServer().catch(err => {
    console.error('[SyncPlay] Failed to start server:', err);
    process.exit(1);
  });
}

module.exports = {
  app,
  server,
  io,
  rooms,
  startServer,
  setDownloaderOverrides,
  setPlaybackMode,
  getPlaybackMode,
  enforceUploadsDiskCap,
  sanitizePlaylist,
  parseIsoDuration,
  shutdown
};

