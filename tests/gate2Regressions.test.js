'use strict';

const { describe, it, before, after, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const { syncCookiesFromEnv } = require('../lib/youtubeDownloader');
const {
  server,
  io,
  rooms,
  startServer,
  setDownloaderOverrides,
  setPlaybackMode,
  shutdown
} = require('../server');

describe('Gate 2 regression tests for uncovered edge-case bugs', () => {
  let tempDir;

  beforeEach(() => {
    tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'syncplay-gate2-reg-'));
  });

  afterEach(() => {
    fs.rmSync(tempDir, { recursive: true, force: true });
  });

  it('recognizes #HttpOnly_ Netscape auth cookie lines (e.g. LOGIN_INFO) in raw and base64 cookies', () => {
    const logger = { log() {}, warn() {}, error() {} };

    // Case 1: Netscape header + #HttpOnly_ LOGIN_INFO
    const rawWithHeader = [
      '# Netscape HTTP Cookie File',
      '#HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t1893456000\tLOGIN_INFO\tAFmmF2swRQIhALfakeToken123'
    ].join('\n');
    const p1 = path.join(tempDir, 'httponly_header.txt');
    const res1 = syncCookiesFromEnv(rawWithHeader, p1, logger);
    assert.equal(res1.written, true);
    assert.equal(res1.hasAuthCookies, true);

    // Case 2: Base64-encoded #HttpOnly_ cookie line without # Netscape header
    const rawNoHeader = '#HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t1893456000\tLOGIN_INFO\tAFmmF2swRQIhALfakeToken123\n';
    const b64NoHeader = Buffer.from(rawNoHeader, 'utf-8').toString('base64');
    const p2 = path.join(tempDir, 'httponly_b64.txt');
    const res2 = syncCookiesFromEnv(b64NoHeader, p2, logger);
    assert.equal(res2.written, true);
    assert.equal(res2.hasAuthCookies, true);
    assert.equal(fs.readFileSync(p2, 'utf-8').trim(), rawNoHeader.trim());
  });

  it('strips UTF-8 BOM from base64-decoded Netscape cookies before writing cookies.txt', () => {
    const logger = { log() {}, warn() {}, error() {} };
    const rawWithBom = '\uFEFF# Netscape HTTP Cookie File\r\n.youtube.com\tTRUE\t/\tTRUE\t1893456000\tSAPISID\tabc123\r\n';
    const b64WithBom = Buffer.from(rawWithBom, 'utf-8').toString('base64');
    const cookiePath = path.join(tempDir, 'bom_b64.txt');

    const res = syncCookiesFromEnv(b64WithBom, cookiePath, logger);
    assert.equal(res.written, true);
    assert.equal(res.hasAuthCookies, true);
    const written = fs.readFileSync(cookiePath, 'utf-8');
    assert.equal(written.startsWith('\uFEFF'), false, 'cookies.txt must not start with UTF-8 BOM');
  });

  describe('POST /download/:roomId cache-hit getVideoTitle failure/null handling', () => {
    let baseUrl = '';
    let origIoTo = null;
    let emittedEvents = [];

    before(async () => {
      setPlaybackMode('legacy');
      await startServer(0, '127.0.0.1');
      baseUrl = `http://127.0.0.1:${server.address().port}`;
    });

    after(async () => {
      setDownloaderOverrides(null);
      setPlaybackMode(null);
      await shutdown();
    });

    beforeEach(() => {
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
    });

    const makeRoomState = (roomId) => ({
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
      ])
    });

    it('falls back to videoId when cache-hit getVideoTitle returns null', async () => {
      const roomId = 'G2NULL';
      const videoId = 'dQw4w9WgXcQ';
      const fakeAudio = path.join(tempDir, `${videoId}.m4a`);
      fs.writeFileSync(fakeAudio, Buffer.from('cached-audio'));

      rooms.set(roomId, makeRoomState(roomId));
      setDownloaderOverrides({
        findCached: () => fakeAudio,
        getVideoTitle: async () => null
      });

      const res = await fetch(`${baseUrl}/download/${roomId}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-user-token': 'tok-host' },
        body: JSON.stringify({ url: videoId, userName: 'Host' })
      });
      assert.equal(res.status, 200);
      await new Promise(r => setTimeout(r, 40));
      assert.equal(rooms.get(roomId).trackName, videoId);
    });

    it('handles cache-hit getVideoTitle rejection without unhandledRejection', async () => {
      const roomId = 'G2REJ1';
      const videoId = 'dQw4w9WgXcQ';
      const fakeAudio = path.join(tempDir, `${videoId}.m4a`);
      fs.writeFileSync(fakeAudio, Buffer.from('cached-audio'));

      let unhandled = null;
      const onUnhandled = (err) => { unhandled = err; };
      process.once('unhandledRejection', onUnhandled);

      rooms.set(roomId, makeRoomState(roomId));
      setDownloaderOverrides({
        findCached: () => fakeAudio,
        getVideoTitle: async () => { throw new Error('getVideoTitle boom'); }
      });

      const res = await fetch(`${baseUrl}/download/${roomId}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-user-token': 'tok-host' },
        body: JSON.stringify({ url: videoId, userName: 'Host' })
      });
      assert.equal(res.status, 200);
      await new Promise(r => setTimeout(r, 50));
      process.removeListener('unhandledRejection', onUnhandled);

      assert.equal(unhandled, null, `Unexpected unhandledRejection: ${unhandled?.message}`);
    });
  });
});
