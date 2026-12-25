'use strict';

const { describe, it, before, after, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const {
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
} = require('../server');

const {
  YT_STATE,
  getYouTubeErrorMessage,
  pickDiscreteRate,
  IFrameSyncAdapter,
  PlaybackController
} = require('../public/playbackController');

function createTestRoom(roomId, overrides = {}) {
  const room = {
    id: roomId,
    creatorToken: 'tok-host',
    hostId: 'sock-host',
    hostToken: 'tok-host',
    playlist: [],
    currentTrackIndex: -1,
    sourceType: null,
    videoId: null,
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

describe('Cloud-safe YouTube IFrame playback (server.js)', () => {
  let baseUrl = '';
  let emittedEvents = [];
  let origIoTo = null;
  let origApiKey = undefined;
  let origFetch = undefined;

  before(async () => {
    origApiKey = process.env.YOUTUBE_API_KEY;
    origFetch = app.locals.fetchFn;
    delete process.env.YOUTUBE_API_KEY;
    setPlaybackMode(null); // confirm default is cloud_safe
    assert.equal(getPlaybackMode(), 'cloud_safe');

    await startServer(0, '127.0.0.1');
    baseUrl = `http://127.0.0.1:${server.address().port}`;
  });

  after(async () => {
    setDownloaderOverrides(null);
    setPlaybackMode(null);
    if (origApiKey !== undefined) {
      process.env.YOUTUBE_API_KEY = origApiKey;
    } else {
      delete process.env.YOUTUBE_API_KEY;
    }
    app.locals.fetchFn = origFetch;
    await shutdown();
  });

  beforeEach(() => {
    emittedEvents = [];
    delete process.env.YOUTUBE_API_KEY;
    app.locals.fetchFn = undefined;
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

  it('defaults to cloud_safe mode and exposes playbackMode + searchAvailable on /ping', async () => {
    const res = await fetch(`${baseUrl}/ping`);
    assert.equal(res.status, 200);
    const data = await res.json();
    assert.equal(data.status, 'ok');
    assert.equal(data.playbackMode, 'cloud_safe');
    assert.equal(data.searchAvailable, false);
  });

  it('POST /room/:roomId/youtube adds youtube_iframe track without calling downloadAudio and strips audioFile', async () => {
    const roomId = 'CSROOM';
    const videoId = '78iVnV4HU9Y';
    createTestRoom(roomId);

    let downloadCalled = false;
    setDownloaderOverrides({
      downloadAudio: async () => {
        downloadCalled = true;
        throw new Error('downloadAudio must never run in cloud_safe mode');
      },
      getVideoTitle: async (vid, opts) => {
        assert.equal(vid, videoId);
        assert.equal(opts?.allowYtdlp, false);
        return 'Straight Up - Karan Aujla';
      }
    });

    const res = await fetch(`${baseUrl}/room/${roomId}/youtube`, {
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
    assert.equal(body.mode, 'youtube_iframe');
    assert.equal(body.videoId, videoId);
    assert.equal(body.trackName, 'Straight Up - Karan Aujla');
    assert.equal(downloadCalled, false);

    const loaded = emittedEvents.find(e => e.roomId === roomId && e.event === 'track-loaded');
    assert.ok(loaded, 'expected track-loaded event');
    assert.equal(loaded.payload.sourceType, 'youtube_iframe');
    assert.equal(loaded.payload.videoId, videoId);
    assert.equal(loaded.payload.audioUrl, null);
    assert.equal(loaded.payload.playlist.length, 1);
    assert.equal('audioFile' in loaded.payload.playlist[0], false);
    // Fix #5: serverTimeAtUpdate must align with playAt (not 1s early)
    assert.equal(rooms.get(roomId).serverTimeAtUpdate, loaded.payload.playAt);

    // GET /audio/:roomId returns 404 for youtube_iframe tracks
    const audioRes = await fetch(`${baseUrl}/audio/${roomId}?idx=0`);
    assert.equal(audioRes.status, 404);
  });

  it('POST /download/:roomId delegates to youtube_iframe in cloud_safe mode', async () => {
    const roomId = 'CSDELEG';
    const videoId = 'dcrEEGRzyWw';
    createTestRoom(roomId);

    setDownloaderOverrides({
      downloadAudio: async () => {
        throw new Error('should not invoke yt-dlp in cloud_safe mode');
      },
      getVideoTitle: async () => 'Straight Up'
    });

    const res = await fetch(`${baseUrl}/download/${roomId}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-user-token': 'tok-host' },
      body: JSON.stringify({ url: videoId, userName: 'Host' })
    });

    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.mode, 'youtube_iframe');
    assert.equal(body.sourceType, 'youtube_iframe');
    assert.equal(body.videoId, videoId);
  });

  it('rejects non-members with 403 on track/upload endpoints, validates Range with 416, and enables trust proxy', async () => {
    assert.equal(app.get('trust proxy'), 1);

    const roomId = 'AUTH01';
    const uploadsDir = path.join(__dirname, '..', 'uploads');
    fs.mkdirSync(uploadsDir, { recursive: true });
    const sampleFile = path.join(uploadsDir, `range_test_${Date.now()}.mp3`);
    fs.writeFileSync(sampleFile, Buffer.from('0123456789'));

    createTestRoom(roomId, {
      sourceType: 'upload',
      audioFile: sampleFile,
      playlist: [{ id: 'r1', sourceType: 'upload', audioFile: sampleFile, trackName: 'Sample', addedBy: 'Host' }],
      currentTrackIndex: 0
    });

    try {
      const noTokenRes = await fetch(`${baseUrl}/room/${roomId}/youtube`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ url: '78iVnV4HU9Y' })
      });
      assert.equal(noTokenRes.status, 403);

      const uploadNoTokenRes = await fetch(`${baseUrl}/upload/${roomId}`, { method: 'POST' });
      assert.equal(uploadNoTokenRes.status, 403);

      // Malformed / out-of-bounds Range headers return 416 instead of throwing RangeError
      for (const badRange of ['bytes=abc-def', 'bytes=999-1000', 'bytes=5-2', 'bytes=-']) {
        const rangeRes = await fetch(`${baseUrl}/audio/${roomId}`, { headers: { Range: badRange } });
        assert.equal(rangeRes.status, 416, `expected 416 for ${badRange}`);
      }
      // Valid suffix Range works cleanly
      const suffixRes = await fetch(`${baseUrl}/audio/${roomId}`, { headers: { Range: 'bytes=-4' } });
      assert.equal(suffixRes.status, 206);
      assert.equal(await suffixRes.text(), '6789');
    } finally {
      try { if (fs.existsSync(sampleFile)) fs.unlinkSync(sampleFile); } catch (_) {}
    }
  });

  it('socket handlers enforce host-only play/pause/seek, align select-track serverTimeAtUpdate, and reject NaN host-pulse', () => {
    const roomId = 'SOCK01';
    const room = createTestRoom(roomId, {
      playlist: [{ id: 't1', sourceType: 'youtube_iframe', videoId: '78iVnV4HU9Y', audioFile: null, trackName: 'Song', addedBy: 'Host' }],
      currentTrackIndex: 0
    });
    room.users.set('tok-guest', {
      name: 'Guest',
      isHost: false,
      socketId: 'sock-guest',
      userToken: 'tok-guest',
      offline: false,
      isUploading: false,
      disconnectTimer: null
    });

    const makeFakeSocket = (id, userToken) => {
      const s = new EventEmitter();
      s.id = id;
      s.data = { roomId, userToken };
      s.emitted = [];
      s.join = () => {};
      s.leave = () => {};
      s.to = () => ({ emit: () => {} });
      const rawEmit = s.emit.bind(s);
      s.fire = (evt, ...args) => rawEmit(evt, ...args);
      s.emit = (evt, payload) => { s.emitted.push({ evt, payload }); };
      EventEmitter.prototype.emit.call(io.sockets, 'connection', s);
      return s;
    };

    const hostSock = makeFakeSocket('sock-host', 'tok-host');
    const guestSock = makeFakeSocket('sock-guest', 'tok-guest');

    // Fix #7: guest play/pause/seek rejected
    guestSock.fire('play', { position: 10 });
    guestSock.fire('pause', { position: 10 });
    guestSock.fire('seek', { position: 20 });
    assert.equal(room.isPlaying, false);
    assert.equal(guestSock.emitted.filter(e => e.evt === 'error-msg').length, 3);

    // Fix #5: select-track aligns serverTimeAtUpdate with playAt
    hostSock.fire('select-track', { index: 0, autoPlay: true });
    assert.equal(room.isPlaying, true);
    assert.equal(room.serverTimeAtUpdate, room.playAt);

    // Fix #6: missing / NaN serverTime in host-pulse must not poison room.position
    room.position = 12;
    hostSock.fire('host-pulse', { position: 15 });
    hostSock.fire('host-pulse', { position: 15, serverTime: NaN });
    assert.equal(room.position, 12);

    // Valid host-pulse updates position cleanly
    hostSock.fire('host-pulse', { position: 15, serverTime: Date.now() });
    assert.ok(Number.isFinite(room.position) && room.position >= 15);
  });

  it('GET /api/search returns searchAvailable:false cleanly when YOUTUBE_API_KEY is unset', async () => {
    const t0 = Date.now();
    const res = await fetch(`${baseUrl}/api/search?q=straight+up`);
    const elapsed = Date.now() - t0;
    assert.equal(res.status, 200);
    const data = await res.json();
    assert.deepEqual(data.results, []);
    assert.equal(data.searchAvailable, false);
    assert.match(data.reason, /YOUTUBE_API_KEY/);
    assert.ok(elapsed < 200, `expected fast return without spawning yt-dlp, got ${elapsed}ms`);
  });

  it('GET /api/search queries YouTube Data API v3 with videoEmbeddable=true when YOUTUBE_API_KEY is set', async () => {
    process.env.YOUTUBE_API_KEY = 'fake-test-key';
    const requestedUrls = [];
    app.locals.fetchFn = async (url) => {
      requestedUrls.push(String(url));
      if (String(url).includes('/search?')) {
        return new Response(JSON.stringify({
          items: [{
            id: { videoId: '78iVnV4HU9Y' },
            snippet: {
              title: 'Straight Up (Official Video)',
              thumbnails: { medium: { url: 'https://i.ytimg.com/vi/78iVnV4HU9Y/mqdefault.jpg' } }
            }
          }]
        }), { status: 200, headers: { 'Content-Type': 'application/json' } });
      }
      if (String(url).includes('/videos?')) {
        return new Response(JSON.stringify({
          items: [{
            id: '78iVnV4HU9Y',
            contentDetails: { duration: 'PT3M18S' }
          }]
        }), { status: 200, headers: { 'Content-Type': 'application/json' } });
      }
      return new Response('{}', { status: 404 });
    };

    const res = await fetch(`${baseUrl}/api/search?q=straight+up+api+test`);
    assert.equal(res.status, 200);
    const data = await res.json();
    assert.equal(data.searchAvailable, true);
    assert.equal(data.results.length, 1);
    assert.equal(data.results[0].id, '78iVnV4HU9Y');
    assert.equal(data.results[0].duration, '3:18');
    assert.ok(requestedUrls[0].includes('videoEmbeddable=true'));
    assert.ok(requestedUrls[1].includes('part=contentDetails'));

    // Cached repeat hit
    const cachedRes = await fetch(`${baseUrl}/api/search?q=straight+up+api+test`);
    assert.equal(cachedRes.headers.get('x-cache'), 'HIT');
    assert.equal(requestedUrls.length, 2);
  });

  it('parseIsoDuration formats hours, minutes, and seconds cleanly', () => {
    assert.equal(parseIsoDuration('PT3M4S'), '3:04');
    assert.equal(parseIsoDuration('PT1H2M30S'), '1:02:30');
    assert.equal(parseIsoDuration('PT45S'), '0:45');
    assert.equal(parseIsoDuration('INVALID'), '');
  });

  it('sanitizePlaylist strips internal audioFile paths while preserving public fields', () => {
    const cleaned = sanitizePlaylist([
      { id: 't1', sourceType: 'upload', audioFile: '/app/uploads/secret.mp3', trackName: 'Local', addedBy: 'A', thumbnail: null },
      { id: 't2', sourceType: 'youtube_iframe', videoId: '78iVnV4HU9Y', audioFile: null, trackName: 'YT', addedBy: 'B', thumbnail: 'https://i.ytimg.com/vi/78iVnV4HU9Y/mqdefault.jpg' }
    ]);
    assert.equal('audioFile' in cleaned[0], false);
    assert.equal(cleaned[0].sourceType, 'upload');
    assert.equal(cleaned[0].videoId, null);
    assert.equal('audioFile' in cleaned[1], false);
    assert.equal(cleaned[1].sourceType, 'youtube_iframe');
    assert.equal(cleaned[1].videoId, '78iVnV4HU9Y');
  });

  it('enforceUploadsDiskCap evicts oldest unreferenced files without touching active uploads', () => {
    const uploadsDir = path.join(__dirname, '..', 'uploads');
    fs.mkdirSync(uploadsDir, { recursive: true });
    const fOld = path.join(uploadsDir, `test_old_${Date.now()}.mp3`);
    const fActive = path.join(uploadsDir, `test_active_${Date.now()}.mp3`);
    fs.writeFileSync(fOld, Buffer.alloc(1024, 1));
    fs.writeFileSync(fActive, Buffer.alloc(1024, 2));
    const oldTime = new Date(Date.now() - 100000);
    fs.utimesSync(fOld, oldTime, oldTime);

    createTestRoom('CAPRM1', {
      playlist: [{ id: 'a1', sourceType: 'upload', audioFile: fActive, trackName: 'Active', addedBy: 'Host' }]
    });

    try {
      const result = enforceUploadsDiskCap(1200);
      assert.equal(fs.existsSync(fOld), false, 'oldest unreferenced file should be evicted');
      assert.equal(fs.existsSync(fActive), true, 'active room upload must be preserved');
      assert.ok(result.evicted >= 1);
    } finally {
      try { if (fs.existsSync(fOld)) fs.unlinkSync(fOld); } catch (_) {}
      try { if (fs.existsSync(fActive)) fs.unlinkSync(fActive); } catch (_) {}
    }
  });
});

describe('IFrameSyncAdapter & PlaybackController unit tests', () => {
  function makeMockPlayer(opts = {}) {
    const calls = [];
    let currentTime = opts.initialTime || 0;
    let duration = opts.duration ?? 200;
    let state = opts.playerState ?? YT_STATE.PLAYING;
    const rates = opts.availableRates ?? [0.25, 0.5, 0.75, 1, 1.25, 1.5, 1.75, 2];

    const player = {
      calls,
      setState(s) { state = s; },
      setCurrentTime(t) { currentTime = t; },
      cueVideoById(arg) { calls.push(['cueVideoById', arg]); },
      loadVideoById(arg) { calls.push(['loadVideoById', arg]); },
      playVideo() { calls.push(['playVideo']); },
      pauseVideo() { calls.push(['pauseVideo']); },
      seekTo(pos, allow) { currentTime = pos; calls.push(['seekTo', pos, allow]); },
      setVolume(v) { calls.push(['setVolume', v]); },
      mute() { calls.push(['mute']); },
      unMute() { calls.push(['unMute']); },
      setPlaybackRate(r) { calls.push(['setPlaybackRate', r]); },
      getAvailablePlaybackRates() { return rates; },
      getDuration() { return duration; },
      getCurrentTime() { return currentTime; },
      getPlayerState() { return state; }
    };
    return player;
  }

  function makeFakeTimers() {
    let nextId = 1;
    const tasks = new Map();
    return {
      tasks,
      setTimeoutFn(fn, ms) {
        const id = nextId++;
        tasks.set(id, { fn, ms });
        return id;
      },
      clearTimeoutFn(id) {
        tasks.delete(id);
      },
      runNext(matchMs = null) {
        for (const [id, t] of tasks.entries()) {
          if (matchMs === null || t.ms === matchMs) {
            tasks.delete(id);
            t.fn();
            return true;
          }
        }
        return false;
      }
    };
  }

  it('drift controller enforces 350ms deadband, discrete rate step, and 1800ms seek cooldown', async () => {
    const mockPlayer = makeMockPlayer();
    const timers = makeFakeTimers();
    let nowMs = 10000;

    const adapter = new IFrameSyncAdapter({
      playerFactory: (_id, cfg) => {
        cfg.events.onReady({ target: mockPlayer });
        return mockPlayer;
      },
      nowFn: () => nowMs,
      setTimeoutFn: timers.setTimeoutFn,
      clearTimeoutFn: timers.clearTimeoutFn
    });

    await adapter.loadTrack('78iVnV4HU9Y', 'k1', { autoPlay: true });

    // Zone 0: deadband
    assert.equal(adapter.handleDrift(250, 10, nowMs).action, 'deadband');
    assert.equal(adapter.handleDrift(-350, 10, nowMs).action, 'deadband');

    // Zone 1: behind (-800ms) -> 1.25x discrete rate
    const nudgeBehind = adapter.handleDrift(-800, 10, nowMs);
    assert.equal(nudgeBehind.action, 'rate_nudge');
    assert.equal(nudgeBehind.rate, 1.25);

    // Rate auto-resets via bounded timer
    assert.equal(timers.runNext(nudgeBehind.resetMs), true);
    assert.equal(adapter.currentRate, 1);

    // Zone 1: ahead (+600ms) after cooldown -> 0.75x discrete rate
    nowMs += 2000;
    const nudgeAhead = adapter.handleDrift(600, 10, nowMs);
    assert.equal(nudgeAhead.action, 'rate_nudge');
    assert.equal(nudgeAhead.rate, 0.75);

    // Zone 2: > 1800ms triggers seek and respects 2500ms cooldown + 1200ms post-seek buffer settle
    nowMs += 1000;
    const seek1 = adapter.handleDrift(-2200, 50, nowMs);
    assert.equal(seek1.action, 'seek');
    assert.equal(seek1.targetPos, 50);

    // Within 1200ms after seek: ignored as buffering/settling
    nowMs += 500;
    assert.equal(adapter.handleDrift(-2500, 52, nowMs).action, 'buffering');

    // Past 1200ms settle but within 2500ms seek cooldown
    nowMs += 1000;
    const seekBlocked = adapter.handleDrift(-2500, 55, nowMs);
    assert.equal(seekBlocked.action, 'seek_cooldown');

    nowMs += 1500;
    const seek2 = adapter.handleDrift(-2500, 55, nowMs);
    assert.equal(seek2.action, 'seek');
    assert.equal(pickDiscreteRate(-500, [1]), null);
  });

  it('cues instead of auto-starting on loadTrack, tracks real YT playing/buffering states, and applies deferred seek on PLAYING', async () => {
    const mockPlayer = makeMockPlayer({ playerState: YT_STATE.CUED, initialTime: 0 });
    const timers = makeFakeTimers();
    let nowMs = 10000;

    const adapter = new IFrameSyncAdapter({
      playerFactory: (_id, cfg) => {
        cfg.events.onReady({ target: mockPlayer });
        return mockPlayer;
      },
      nowFn: () => nowMs,
      setTimeoutFn: timers.setTimeoutFn,
      clearTimeoutFn: timers.clearTimeoutFn
    });

    await adapter.loadTrack('78iVnV4HU9Y', 'cue-test', { autoPlay: true, startPos: 0 });
    assert.ok(mockPlayer.calls.some(c => c[0] === 'cueVideoById'));
    assert.equal(mockPlayer.calls.some(c => c[0] === 'loadVideoById'), false);
    assert.equal(adapter.isPlaying, false);

    // playAt executes when player is still CUED -> isPlaying stays false until PLAYING event fires
    adapter.playAt(42, nowMs, 0);
    assert.equal(adapter.isPlaying, false);

    // Buffering pauses drift correction and prevents 0 from overwriting lastKnownPosition
    mockPlayer.setState(YT_STATE.BUFFERING);
    adapter.handlePlayerStateChange(YT_STATE.BUFFERING);
    mockPlayer.setCurrentTime(0);
    assert.equal(adapter.isBuffering, true);
    assert.equal(adapter.getCurrentTime(), 42);
    assert.equal(adapter.handleDrift(-3000, 45, nowMs + 2000).action, 'buffering');

    // Player enters PLAYING at 0 (YouTube dropped pre-play seek) -> adapter re-seeks once to 42
    mockPlayer.setState(YT_STATE.PLAYING);
    mockPlayer.setCurrentTime(0);
    adapter.handlePlayerStateChange(YT_STATE.PLAYING);
    assert.equal(adapter.isPlaying, true);
    assert.equal(adapter.isBuffering, false);
    assert.equal(mockPlayer.getCurrentTime(), 42);

    // PAUSED resets isPlaying back to false
    mockPlayer.setState(YT_STATE.PAUSED);
    adapter.handlePlayerStateChange(YT_STATE.PAUSED);
    assert.equal(adapter.isPlaying, false);
  });

  it('handles autoplay block with muted fallback and unlockAndCatchUp seek', async () => {
    const mockPlayer = makeMockPlayer({ playerState: YT_STATE.PAUSED, initialTime: 2 });
    const timers = makeFakeTimers();
    const blockedEvents = [];
    let recovered = 0;

    const adapter = new IFrameSyncAdapter({
      playerFactory: (_id, cfg) => {
        cfg.events.onReady({ target: mockPlayer });
        return mockPlayer;
      },
      nowFn: () => 5000,
      setTimeoutFn: timers.setTimeoutFn,
      clearTimeoutFn: timers.clearTimeoutFn,
      onAutoplayBlocked: info => blockedEvents.push(info),
      onAutoplayRecovered: () => { recovered++; }
    });

    await adapter.loadTrack('78iVnV4HU9Y', 'k1', { autoPlay: true });
    adapter.playAt(10, 5000, 0);

    // Trigger 800ms autoplay check while player is still PAUSED
    assert.equal(timers.runNext(800), true);
    assert.equal(adapter.autoplayMuted, true);
    assert.deepEqual(blockedEvents[0], { mode: 'muted', state: YT_STATE.PAUSED });
    assert.ok(mockPlayer.calls.some(c => c[0] === 'mute'));

    // One-tap unlock unmutes and seeks to live catch-up position
    mockPlayer.setCurrentTime(10);
    adapter.unlockAndCatchUp(15);
    assert.equal(adapter.autoplayMuted, false);
    assert.ok(mockPlayer.calls.some(c => c[0] === 'unMute'));
    assert.ok(mockPlayer.calls.some(c => c[0] === 'seekTo' && c[1] === 15));
    assert.equal(recovered, 1);
  });

  it('maps YT.Player onError codes 2, 5, 100, 101, 150 and blocks retries', async () => {
    for (const code of [2, 5, 100, 101, 150]) {
      const mockPlayer = makeMockPlayer();
      const errors = [];
      const adapter = new IFrameSyncAdapter({
        playerFactory: (_id, cfg) => {
          cfg.events.onReady({ target: mockPlayer });
          return mockPlayer;
        },
        onError: e => errors.push(e)
      });

      await adapter.loadTrack('78iVnV4HU9Y', `err-${code}`);
      adapter.handlePlayerError(code);
      assert.equal(adapter.errorBlocked, true);
      assert.equal(errors.length, 1);
      assert.equal(errors[0].code, code);
      assert.equal(errors[0].message, getYouTubeErrorMessage(code));

      // playAt and handleDrift must not loop retries while errorBlocked
      const prevCalls = mockPlayer.calls.length;
      adapter.playAt(5, Date.now(), 0);
      assert.equal(adapter.handleDrift(-2000, 20).action, 'ignored');
      assert.equal(mockPlayer.calls.length, prevCalls);
    }
  });

  it('PlaybackController tears down outgoing engine and blocks stale onEnded / sync-pulse', async () => {
    let audioStopped = 0;
    const fakeAudio = {
      buffer: { duration: 120 },
      duration: 120,
      isPlaying: true,
      pendingPlay: { position: 0 },
      stop() { audioStopped++; this.isPlaying = false; },
      pause() { this.isPlaying = false; },
      playAt() { this.isPlaying = true; },
      setVolume() {},
      getCurrentTime() { return 12; }
    };

    const mockPlayer = makeMockPlayer();
    const adapter = new IFrameSyncAdapter({
      playerFactory: (_id, cfg) => {
        cfg.events.onReady({ target: mockPlayer });
        return mockPlayer;
      }
    });

    const controller = new PlaybackController({ audioEngine: fakeAudio, iframeAdapter: adapter });

    // Start on upload
    const gen1 = controller.switchEngine('upload');
    assert.equal(controller.activeType, 'upload');

    // Switch to youtube_iframe -> outgoing WebAudio stopped & pendingPlay cleared
    const gen2 = controller.switchEngine('youtube_iframe');
    assert.equal(audioStopped, 1);
    assert.equal(fakeAudio.pendingPlay, null);
    assert.equal(controller.activeType, 'youtube_iframe');

    // Stale ended from upload generation is ignored
    let endedCount = 0;
    assert.equal(controller.handleActiveEnded(fakeAudio, gen1, () => { endedCount++; }), false);
    assert.equal(endedCount, 0);

    // Load YouTube track and verify sync-pulse targets only youtube_iframe
    await adapter.loadTrack('78iVnV4HU9Y', 'k2', { generation: gen2 });
    let pulsedType = null;
    assert.equal(controller.handleSyncPulse({ position: 5 }, (t) => { pulsedType = t; }), true);
    assert.equal(pulsedType, 'youtube_iframe');

    // Switch back to upload -> outgoing iframe stopped & muted
    controller.switchEngine('upload');
    assert.equal(adapter.active, false);
    assert.ok(mockPlayer.calls.some(c => c[0] === 'pauseVideo'));
    assert.ok(mockPlayer.calls.some(c => c[0] === 'mute'));

    // Stale ended from iframe generation is ignored
    assert.equal(controller.handleActiveEnded(adapter, gen2, () => { endedCount++; }), false);
    assert.equal(endedCount, 0);
  });
});
