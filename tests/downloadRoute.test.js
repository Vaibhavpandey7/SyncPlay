'use strict';

const { describe, it, before, after, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const {
  DownloadError,
  downloadAudio: realDownloadAudio,
  findCached: realFindCached
} = require('../lib/youtubeDownloader');

const {
  app,
  server,
  io,
  rooms,
  startServer,
  setDownloaderOverrides,
  setPlaybackMode,
  shutdown
} = require('../server');

function createTestRoom(roomId, overrides = {}) {
  const room = {
    id: roomId,
    creatorToken: 'tok-host',
    hostId: 'sock-host',
    hostToken: 'tok-host',
    playlist: [],
    currentTrackIndex: -1,
    audioFile: null,
    trackName: null,
    thumbnail: null,
    isPlaying: false,
    position: 0,
    serverTimeAtUpdate: Date.now(),
    lastHostPulseTime: 0,
    positionHistory: [],
    hostHardwareLatency: 0,
    downloading: false,
    allOfflineSince: 0,
    createdAt: Date.now(),
    users: new Map([
      ['tok-host', {
        name: 'Host',
        isHost: true,
        socketId: 'sock-host',
        userToken: 'tok-host',
        offline: false,
        isUploading: false,
        disconnectTimer: null
      }]
    ]),
    ...overrides
  };
  rooms.set(roomId, room);
  return room;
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

async function waitForEvent(events, roomId, eventName, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const found = events.find(e => e.roomId === roomId && e.event === eventName);
    if (found) return found;
    await new Promise(r => setTimeout(r, 15));
  }
  throw new Error(`Timed out waiting for socket event "${eventName}" in room ${roomId}`);
}

describe('HTTP download & audio routes (server.js)', () => {
  let baseUrl = '';
  let tempDir = '';
  let emittedEvents = [];
  let origIoTo = null;
  let origCookiesEnv = undefined;

  before(async () => {
    origCookiesEnv = process.env.YOUTUBE_COOKIES;
    delete process.env.YOUTUBE_COOKIES;
    setPlaybackMode('legacy');

    assert.equal(typeof app.locals.downloader?.downloadAudio, 'function');
    assert.equal(typeof app.locals.downloader?.findCached, 'function');
    assert.equal(typeof app.locals.downloader?.getVideoTitle, 'function');
    assert.equal(typeof app.locals.downloader?.syncCookiesFromEnv, 'function');

    await startServer(0, '127.0.0.1');
    const addr = server.address();
    baseUrl = `http://127.0.0.1:${addr.port}`;
  });

  after(async () => {
    setDownloaderOverrides(null);
    setPlaybackMode(null);
    if (origCookiesEnv !== undefined) {
      process.env.YOUTUBE_COOKIES = origCookiesEnv;
    } else {
      delete process.env.YOUTUBE_COOKIES;
    }
    await shutdown();
  });

  beforeEach(() => {
    tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'syncplay-route-test-'));
    emittedEvents = [];
    origIoTo = io.to.bind(io);
    io.to = (targetRoomId) => {
      const broadcaster = origIoTo(targetRoomId);
      const origEmit = broadcaster.emit.bind(broadcaster);
      broadcaster.emit = (event, payload) => {
        emittedEvents.push({ roomId: targetRoomId, event, payload });
        return origEmit(event, payload);
      };
      return broadcaster;
    };
  });

  afterEach(() => {
    if (origIoTo) {
      io.to = origIoTo;
      origIoTo = null;
    }
    setDownloaderOverrides(null);
    rooms.clear();
    fs.rmSync(tempDir, { recursive: true, force: true });
  });

  it('POST /download/:roomId succeeds without 403, emits track-loaded, and clears room.downloading', async () => {
    const roomId = 'ROOMOK';
    const videoId = 'dQw4w9WgXcQ';
    const room = createTestRoom(roomId);
    const cacheDir = path.join(tempDir, 'cache');
    const cookiesFile = path.join(tempDir, 'cookies.txt');
    fs.mkdirSync(cacheDir, { recursive: true });
    fs.writeFileSync(
      cookiesFile,
      '# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t1893456000\tSAPISID\tauth_tok\n',
      'utf-8'
    );

    let capturedArgs = null;
    const spawnFn = makeMockProc((_cmd, args, proc) => {
      capturedArgs = args;
      proc.stdout.emit('data', Buffer.from('Verified Non-403 Song\n'));
      fs.writeFileSync(path.join(cacheDir, `${videoId}.m4a`), Buffer.from('valid-audio-stream'));
      proc.stdout.emit('data', Buffer.from('[download] 100.0% of 1.0MiB\n'));
      proc.emit('close', 0);
    });

    setDownloaderOverrides({
      findCached: () => null,
      downloadAudio: (vid, rId) => realDownloadAudio(vid, rId, {
        io,
        cacheDir,
        cookiesFile,
        fromBrowser: false,
        ffmpegBin: null,
        nodePath: process.execPath,
        spawnFn,
        logger: { log() {}, warn() {}, error() {} }
      })
    });

    const res = await fetch(`${baseUrl}/download/${roomId}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-user-token': 'tok-host' },
      body: JSON.stringify({
        url: `https://www.youtube.com/watch?v=${videoId}`,
        userName: 'Host'
      })
    });

    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.success, true);
    assert.equal(body.videoId, videoId);

    const loadedEvent = await waitForEvent(emittedEvents, roomId, 'track-loaded');
    assert.equal(loadedEvent.payload.trackName, 'Verified Non-403 Song');
    assert.equal(loadedEvent.payload.currentTrackIndex, 0);
    assert.equal(loadedEvent.payload.autoPlay, true);
    assert.match(loadedEvent.payload.audioUrl, new RegExp(`^/audio/${roomId}\\?idx=0&`));
    assert.equal(room.downloading, false);

    assert.ok(Array.isArray(capturedArgs));
    assert.equal(
      capturedArgs[capturedArgs.indexOf('--extractor-args') + 1],
      'youtube:player_client=web_embedded,tv_downgraded,web'
    );
    assert.ok(capturedArgs.includes('--cookies'));
    assert.ok(!capturedArgs.includes('--no-write-cookies'));
  });

  it('POST /download/:roomId emits structured download-error with both ytdlpError (403) and fallbackError and clears room.downloading', async () => {
    const roomId = 'ROOMER';
    const videoId = 'abc12345678';
    const room = createTestRoom(roomId);

    setDownloaderOverrides({
      findCached: () => null,
      downloadAudio: async (vid) => {
        throw new DownloadError(
          'YouTube download failed (yt-dlp: HTTP Error 403: Forbidden; fallback loader.to: Converter timed out after 18 polls)',
          {
            code: 'DOWNLOAD_FAILED',
            stage: 'combined',
            ytdlpError: 'HTTP Error 403: Forbidden',
            fallbackError: 'Converter timed out after 18 polls',
            videoId: vid
          }
        );
      }
    });

    const res = await fetch(`${baseUrl}/download/${roomId}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-user-token': 'tok-host' },
      body: JSON.stringify({ url: videoId, userName: 'Host' })
    });

    assert.equal(res.status, 200);
    const errEvent = await waitForEvent(emittedEvents, roomId, 'download-error');
    assert.equal(room.downloading, false);
    assert.deepEqual(Object.keys(errEvent.payload).sort(), [
      'code',
      'fallbackError',
      'message',
      'videoId',
      'ytdlpError'
    ]);
    assert.equal(errEvent.payload.code, 'DOWNLOAD_FAILED');
    assert.equal(errEvent.payload.videoId, videoId);
    assert.match(errEvent.payload.ytdlpError, /HTTP Error 403: Forbidden/);
    assert.match(errEvent.payload.fallbackError, /Converter timed out/);
    assert.match(errEvent.payload.message, /HTTP Error 403: Forbidden/);
    assert.match(errEvent.payload.message, /Converter timed out/);
  });

  it('POST /download/:roomId rejects concurrent downloads with 409 and invalid YouTube URLs with 400', async () => {
    const busyRoomId = 'BUSY01';
    createTestRoom(busyRoomId, { downloading: true });

    const conflictRes = await fetch(`${baseUrl}/download/${busyRoomId}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-user-token': 'tok-host' },
      body: JSON.stringify({ url: 'dQw4w9WgXcQ' })
    });
    assert.equal(conflictRes.status, 409);
    const conflictBody = await conflictRes.json();
    assert.match(conflictBody.error, /Already downloading/i);

    const idleRoomId = 'IDLE01';
    createTestRoom(idleRoomId, { downloading: false });
    setDownloaderOverrides({ findCached: () => null });

    for (const badUrl of ['', 'not-a-youtube-url', 'https://www.youtube.com/watch?v=short', 'https://www.youtube.com/channel/UC123']) {
      const badRes = await fetch(`${baseUrl}/download/${idleRoomId}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-user-token': 'tok-host' },
        body: JSON.stringify({ url: badUrl })
      });
      assert.equal(badRes.status, 400);
      const badBody = await badRes.json();
      assert.match(badBody.error, /Invalid YouTube URL/i);
    }
  });

  it('GET /audio/:roomId serves cached audio via app.locals.downloader.findCached and rejects missing/partial cache with 404', async () => {
    const roomId = 'AUD001';
    const videoId = 'vidCache001';
    const cacheDir = path.join(tempDir, 'audio-cache');
    fs.mkdirSync(cacheDir, { recursive: true });

    // Only partial and 0-byte files exist initially
    fs.writeFileSync(path.join(cacheDir, `${videoId}.webm.part`), 'partial-bytes');
    fs.writeFileSync(path.join(cacheDir, `${videoId}.mp3`), Buffer.alloc(0));

    createTestRoom(roomId, {
      audioFile: path.join(tempDir, 'missing', `${videoId}.m4a`),
      trackName: videoId
    });

    let findCachedCalls = 0;
    setDownloaderOverrides({
      findCached: (vid) => {
        findCachedCalls++;
        return realFindCached(vid, cacheDir);
      }
    });

    // Missing / partial cache -> 404
    const missRes = await fetch(`${baseUrl}/audio/${roomId}`);
    assert.equal(missRes.status, 404);
    assert.equal(findCachedCalls, 1);
    const missBody = await missRes.json();
    assert.match(missBody.error, /No audio available/i);

    // Valid cached audio -> 200 + bytes
    const validPath = path.join(cacheDir, `${videoId}.m4a`);
    const payload = Buffer.from('0123456789abcdef-audio');
    fs.writeFileSync(validPath, payload);

    const hitRes = await fetch(`${baseUrl}/audio/${roomId}`);
    assert.equal(hitRes.status, 200);
    assert.equal(findCachedCalls, 2);
    assert.equal(hitRes.headers.get('content-type'), 'audio/mp4');
    const received = Buffer.from(await hitRes.arrayBuffer());
    assert.deepEqual(received, payload);

    // Range request -> 206
    const rangeRes = await fetch(`${baseUrl}/audio/${roomId}`, {
      headers: { Range: 'bytes=0-3' }
    });
    assert.equal(rangeRes.status, 206);
    assert.equal(rangeRes.headers.get('content-range'), `bytes 0-3/${payload.length}`);
    assert.deepEqual(Buffer.from(await rangeRes.arrayBuffer()), payload.subarray(0, 4));
  });

  it('setDownloaderOverrides(null) restores defaults and shutdown() closes cleanly without hanging', async () => {
    const defaultDownloader = { ...app.locals.downloader };
    const customDownload = async () => ({ filePath: '/tmp/fake.m4a', title: 'fake' });
    setDownloaderOverrides({ downloadAudio: customDownload });
    assert.equal(app.locals.downloader.downloadAudio, customDownload);

    setDownloaderOverrides(null);
    assert.equal(app.locals.downloader.downloadAudio, defaultDownloader.downloadAudio);
    assert.equal(app.locals.downloader.findCached, defaultDownloader.findCached);
    assert.equal(app.locals.downloader.getVideoTitle, defaultDownloader.getVideoTitle);
    assert.equal(app.locals.downloader.syncCookiesFromEnv, defaultDownloader.syncCookiesFromEnv);

    assert.equal(server.listening, true);
    await shutdown();
    assert.equal(server.listening, false);
  });
});
