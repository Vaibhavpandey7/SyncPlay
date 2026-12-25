/* ═══════════════════════════════════════════════════════════
   SyncPlay — app.js  v2
   NTP sync · Socket.io · YouTube download · HTML5 Audio
═══════════════════════════════════════════════════════════ */
'use strict';

// ─── Performance Utilities ────────────────────────────────────────────────────
/**
 * Returns a debounced version of fn that only fires after `wait` ms of silence.
 * Immediate-mode (leading edge) is NOT used — all calls are trailing-edge.
 */
function debounce(fn, wait) {
  let timer = null;
  return function (...args) {
    clearTimeout(timer);
    timer = setTimeout(() => fn.apply(this, args), wait);
  };
}

// ─── State ────────────────────────────────────────────────────────────────────
const state = {
  socket: null,
  myName: '',
  roomId: null,
  isHost: false,
  clockOffset: 0,
  clockSynced: false,
  audioOffsetMs: parseInt(localStorage.getItem('syncplay_audio_offset') || '0', 10),    // user-set device speaker latency compensation (ms)
  volume: parseFloat(localStorage.getItem('syncplay_volume') || '1.0'),
  isMuted: false,
  previousVolume: 1.0,
  currentThumbnail: null,
  roomIsPlaying: false, // server-authoritative play state — single source of truth for button
  duration: 0,
  isSeeking: false,
  progressInterval: null,
  driftInterval: null,
  playlist: [],
  currentTrackIndex: -1,
  playbackMode: 'cloud_safe',
  searchAvailable: true,
  lastSyncTargetPos: 0,
  lastSyncServerTime: 0,
  lastLostRoomPlaylist: [],
  iframeUnlockMode: null, // null | 'muted' | 'blocked'
  offsetHistory: [], // Rolling 5-sample buffer for network jitter smoothing
  lastHardSeekTime: 0, // Fix 2f: Timestamp of last hard seek for cooldown debouncing
  sync: {
    startPosition: 0,
    startLocalTime: 0,
    active: false,
    playTimeout: null,
  }
};

// ─── Persistent Browser Audio Cache (CacheStorage API) ─────────────────────────
const AUDIO_CACHE_NAME = 'syncplay-audio-v1';

async function getCachedAudioBuffer(cacheKey) {
  if (!('caches' in window) || !cacheKey) return null;
  try {
    const cache = await caches.open(AUDIO_CACHE_NAME);
    const match = await cache.match(cacheKey);
    if (match) {
      return await match.arrayBuffer();
    }
  } catch (err) {
    console.warn('[CacheStorage Read]', err);
  }
  return null;
}

async function deleteCachedAudioBuffer(cacheKey) {
  if (!('caches' in window) || !cacheKey) return;
  try {
    const cache = await caches.open(AUDIO_CACHE_NAME);
    await cache.delete(cacheKey);
  } catch (_) {}
}

async function putCachedAudioBuffer(cacheKey, arrayBuffer) {
  if (!('caches' in window) || !cacheKey || !arrayBuffer || arrayBuffer.byteLength === 0) return;
  // Clone synchronously BEFORE any await — decodeAudioData() detaches the original ArrayBuffer
  let cloned;
  try {
    cloned = arrayBuffer.slice(0);
  } catch (_) {
    return;
  }
  if (!cloned || cloned.byteLength === 0) return;
  try {
    const cache = await caches.open(AUDIO_CACHE_NAME);
    const resp = new Response(cloned, {
      headers: {
        'Content-Type': 'audio/mpeg',
        'Content-Length': String(cloned.byteLength),
        'X-Cached-At': String(Date.now())
      }
    });
    await cache.put(cacheKey, resp);

    // Limit persistent cache to 12 tracks to protect mobile disk space
    const keys = await cache.keys();
    if (keys.length > 12) {
      for (let i = 0; i < keys.length - 12; i++) {
        await cache.delete(keys[i]);
      }
    }
  } catch (err) {
    console.warn('[CacheStorage Write]', err);
  }
}

// ─── WebAudio API Engine ───────────────────────────────────────────────────────
class WebAudioSyncEngine {
  constructor() {
    this.ctx = null;
    this.buffer = null;
    this.source = null;
    this.gainNode = null;
    this.analyser = null;
    this.bufferCache = new Map();     // In-memory decoded AudioBuffer cache (0ms song switching)
    this.preloadPromises = new Map(); // In-flight preload promises
    this.currentTrackKey = null;      // Unique identifier of currently loaded track
    this.startTime = 0;       // AudioContext.currentTime when playback started
    this.startPosition = 0;   // Song position (seconds) when started
    this.isPlaying = false;
    this.duration = 0;
    this.onEnded = null;
    this.endedFallbackTimer = null; // Wall-clock fallback to fire onEnded if source.onended is suppressed
    this.volume = !isNaN(state.volume) ? Math.max(0, Math.min(1, state.volume)) : 1.0;
    this.pendingPlay = null;  // Queued play request while buffer is fetching/decoding
    this.isUnlocked = false;
  }

  init() {
    if (!this.ctx) {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      this.ctx = new AudioCtx();
      this.gainNode = this.ctx.createGain();
      this.gainNode.gain.value = this.volume;
      this.analyser = this.ctx.createAnalyser();
      this.analyser.fftSize = 64;
      this.analyser.smoothingTimeConstant = 0.8;
      this.gainNode.connect(this.analyser);
      this.analyser.connect(this.ctx.destination);
    }
    if (this.ctx.state === 'suspended') {
      this.ctx.resume().catch(() => {});
    }
  }

  getFrequencyData() {
    if (!this.analyser) return null;
    const data = new Uint8Array(this.analyser.frequencyBinCount);
    this.analyser.getByteFrequencyData(data);
    return data;
  }

  unlock() {
    this.init();
    if (!this.ctx) return;
    if (this.ctx.state === 'suspended') {
      this.ctx.resume().then(() => {
        this.isUnlocked = true;
        this.updateUnlockUI();
        if (state.roomIsPlaying && this.buffer && !this.isPlaying) {
          const nowServer = Date.now() + state.clockOffset;
          this.playAt(this.startPosition, nowServer, state.clockOffset);
        }
      }).catch(() => {});
    } else {
      this.isUnlocked = true;
      this.updateUnlockUI();
    }

    // Play a 1-sample silent sound buffer to guarantee iOS WebKit audio hardware engagement
    try {
      const silentBuf = this.ctx.createBuffer(1, 1, 22050);
      const src = this.ctx.createBufferSource();
      src.buffer = silentBuf;
      src.connect(this.ctx.destination);
      src.start(0);
    } catch (_) {}
  }

  updateUnlockUI() {
    if (typeof updateGlobalUnlockBanner === 'function') {
      updateGlobalUnlockBanner();
      return;
    }
    const banner = document.getElementById('audio-unlock-banner');
    if (!banner) return;
    const isSuspended = this.ctx && this.ctx.state === 'suspended';
    const shouldShow = state.roomIsPlaying && isSuspended;
    banner.classList.toggle('hidden', !shouldShow);
  }

  async loadTrack(url, trackKey = null, onProgress = null) {
    if (!url || typeof url !== 'string') {
      throw new Error('No audio URL available for this track.');
    }
    this.init();
    const cacheKey = trackKey || url;

    // 0. If current active buffer matches this track key and is already loaded, skip reloading!
    if (this.currentTrackKey === cacheKey && this.buffer) {
      return this.duration;
    }

    this.stop();
    this.buffer = null;
    this.duration = 0;
    this.currentTrackKey = cacheKey;

    // 1. Instant Cache Hit in Memory (0ms download, 0ms decode!)
    if (this.bufferCache.has(cacheKey) || this.bufferCache.has(url)) {
      const cached = this.bufferCache.get(cacheKey) || this.bufferCache.get(url);
      this.buffer = cached.buffer;
      this.duration = cached.duration;
      if (this.pendingPlay) {
        const p = this.pendingPlay;
        this.pendingPlay = null;
        this.playAt(p.position, p.playAtServerTime, p.clockOffset);
      }
      return this.duration;
    }

    // 2. Check if background pre-loading already fetched and decoded this track
    const preloadKey = this.preloadPromises.has(cacheKey) ? cacheKey : (this.preloadPromises.has(url) ? url : null);
    if (preloadKey) {
      try {
        const cached = await this.preloadPromises.get(preloadKey);
        if (cached && cached.buffer) {
          this.buffer = cached.buffer;
          this.duration = cached.duration;
          if (this.pendingPlay) {
            const p = this.pendingPlay;
            this.pendingPlay = null;
            this.playAt(p.position, p.playAtServerTime, p.clockOffset);
          }
          return this.duration;
        }
      } catch (_) {}
    }

    // 3. Persistent Disk Cache Hit (CacheStorage API — 0 network bytes!)
    let persistentBuf = await getCachedAudioBuffer(cacheKey);
    if (!persistentBuf && url !== cacheKey) {
      persistentBuf = await getCachedAudioBuffer(url);
    }
    if (persistentBuf && persistentBuf.byteLength > 0) {
      console.log(`[CacheStorage HIT] Instant disk load for: ${cacheKey}`);
      if (onProgress) onProgress(100, persistentBuf.byteLength, persistentBuf.byteLength);
      try {
        this.buffer = await new Promise((resolve, reject) => {
          this.ctx.decodeAudioData(
            persistentBuf,
            decoded => resolve(decoded),
            err => reject(err || new Error('Audio decode error'))
          );
        });
        this.duration = this.buffer.duration;
        this.bufferCache.set(cacheKey, { buffer: this.buffer, duration: this.duration });
        if (this.pendingPlay) {
          const p = this.pendingPlay;
          this.pendingPlay = null;
          this.playAt(p.position, p.playAtServerTime, p.clockOffset);
        }
        return this.duration;
      } catch (cacheErr) {
        console.warn('[CacheStorage] Corrupt or undecodable entry evicted:', cacheKey, cacheErr?.message);
        await deleteCachedAudioBuffer(cacheKey);
        if (url !== cacheKey) await deleteCachedAudioBuffer(url);
      }
    }

    let res = null;
    let lastErr = null;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        res = await fetch(url);
        if (res.ok) break;
      } catch (e) {
        lastErr = e;
      }
      await new Promise(r => setTimeout(r, 400));
    }

    if (!res || !res.ok) {
      const statusText = res ? `HTTP ${res.status}` : (lastErr?.message || 'Network error');
      throw new Error(statusText);
    }

    const contentType = (res.headers.get('content-type') || '').toLowerCase();
    if (contentType.includes('text/html') || contentType.includes('application/json')) {
      throw new Error(`Unexpected response type (${contentType}). Try refreshing the page.`);
    }

    const contentLengthHeader = res.headers.get('content-length');
    const totalBytes = contentLengthHeader ? parseInt(contentLengthHeader, 10) : 0;
    let arrayBuf;

    // Stream download reader with progress reporting for slow/mobile connections
    if (res.body && typeof res.body.getReader === 'function' && totalBytes > 0) {
      const reader = res.body.getReader();
      const chunks = [];
      let receivedBytes = 0;

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        chunks.push(value);
        receivedBytes += value.length;
        if (onProgress) {
          const pct = Math.min(99, Math.round((receivedBytes / totalBytes) * 100));
          onProgress(pct, receivedBytes, totalBytes);
        }
      }

      const allChunks = new Uint8Array(receivedBytes);
      let position = 0;
      for (const chunk of chunks) {
        allChunks.set(chunk, position);
        position += chunk.length;
      }
      arrayBuf = allChunks.buffer;
    } else {
      arrayBuf = await res.arrayBuffer();
    }

    // Save to persistent CacheStorage for future instant replays
    putCachedAudioBuffer(cacheKey, arrayBuf);
    if (url !== cacheKey) putCachedAudioBuffer(url, arrayBuf);

    // Universal compatibility with older iOS WebKit callback and modern Promise
    this.buffer = await new Promise((resolve, reject) => {
      this.ctx.decodeAudioData(
        arrayBuf,
        decoded => resolve(decoded),
        err => reject(err || new Error('Audio decode error'))
      );
    });

    this.duration = this.buffer.duration;

    // Cache decoded buffer in memory (LRU max 6 tracks ~60MB RAM)
    if (this.bufferCache.size >= 6) {
      const oldestKey = this.bufferCache.keys().next().value;
      this.bufferCache.delete(oldestKey);
    }
    this.bufferCache.set(cacheKey, { buffer: this.buffer, duration: this.duration });
    if (url !== cacheKey) {
      this.bufferCache.set(url, { buffer: this.buffer, duration: this.duration });
    }

    // If a play command arrived while downloading/decoding, immediately trigger it!
    if (this.pendingPlay) {
      const p = this.pendingPlay;
      this.pendingPlay = null;
      this.playAt(p.position, p.playAtServerTime, p.clockOffset);
    }

    return this.duration;
  }

  // Silently pre-fetch and decode upcoming track in background for gapless playback
  preloadTrack(url, trackKey = null) {
    const key = trackKey || url;
    if (!key || this.bufferCache.has(key) || this.preloadPromises.has(key)) return;
    const promise = (async () => {
      this.init();

      // Check persistent cache first
      let arrayBuf = await getCachedAudioBuffer(key);
      if (!arrayBuf && url !== key) {
        arrayBuf = await getCachedAudioBuffer(url);
      }

      // If not in persistent cache, fetch over network
      if (!arrayBuf) {
        console.log(`[Smart Preload] Fetching next track in background: ${key}`);
        const res = await fetch(url);
        if (!res.ok) throw new Error('Preload fetch failed');
        arrayBuf = await res.arrayBuffer();
        putCachedAudioBuffer(key, arrayBuf);
        if (url !== key) putCachedAudioBuffer(url, arrayBuf);
      } else {
        console.log(`[Smart Preload] Next track found in CacheStorage: ${key}`);
      }

      const buffer = await new Promise((resolve, reject) => {
        this.ctx.decodeAudioData(arrayBuf, resolve, reject);
      });
      const data = { buffer, duration: buffer.duration };
      if (this.bufferCache.size >= 6) {
        const oldestKey = this.bufferCache.keys().next().value;
        this.bufferCache.delete(oldestKey);
      }
      this.bufferCache.set(key, data);
      this.preloadPromises.delete(key);
      console.log(`[Smart Preload] ✅ Next track ready in memory: ${key}`);
      return data;
    })().catch(e => {
      console.warn('[Smart Preload] Failed:', e.message);
      this.preloadPromises.delete(key);
    });
    this.preloadPromises.set(key, promise);
  }

  playAt(position, playAtServerTime, clockOffset) {
    this.init();
    this.stop();
    if (!this.buffer) {
      this.pendingPlay = { position, playAtServerTime, clockOffset };
      return;
    }

    // Convert server time to local time
    const localPlayAt = playAtServerTime - clockOffset;
    const nowLocal = Date.now();
    const delaySec = (localPlayAt - nowLocal) / 1000;

    // Absolute WebAudio Context High-Precision Hardware Start Time
    const audioCtxStart = this.ctx.currentTime + Math.max(0, delaySec);
    let startPos = Math.max(0, position);

    if (delaySec < 0) {
      // Late packet arrival compensation
      startPos += Math.abs(delaySec);
    }

    if (startPos >= this.duration) return;

    this.source = this.ctx.createBufferSource();
    this.source.buffer = this.buffer;
    this.source.connect(this.gainNode);

    // Flag to prevent double-firing if both the native event and the fallback fire
    let endedFired = false;
    const fireEnded = (source) => {
      if (endedFired) return;
      endedFired = true;
      this.endedFallbackTimer = null;
      this.isPlaying = false;
      console.log(`[AudioEngine] onEnded fired via ${source}`);
      if (this.onEnded) this.onEnded();
    };

    this.source.onended = () => {
      // Guard: only fire if we're still tracking this as a live playback
      if (this.isPlaying) {
        fireEnded('native source.onended');
      }
    };

    this.source.start(audioCtxStart, startPos);
    this.startTime = audioCtxStart;
    this.startPosition = startPos;
    this.isPlaying = true;
    this.updateUnlockUI();

    // Wall-clock fallback: if source.onended is ever nullified (e.g. by a sync stop() call
    // happening at the same millisecond the track finishes), this timer ensures onEnded
    // still fires. Add a 1.5s grace window beyond the expected end time.
    const remainingSec = Math.max(0, this.duration - startPos);
    const remainingMs = remainingSec * 1000;
    if (this.endedFallbackTimer) clearTimeout(this.endedFallbackTimer);
    this.endedFallbackTimer = setTimeout(() => {
      if (this.isPlaying) {
        console.log('[AudioEngine] onEnded fired via wall-clock fallback (source.onended was suppressed)');
        fireEnded('wall-clock fallback');
      }
    }, remainingMs + 1500);
  }

  pause(position = null) {
    if (position !== null) {
      this.startPosition = position;
    } else {
      this.startPosition = this.getCurrentTime();
    }
    this.stop();
    this.updateUnlockUI();
  }

  stop() {
    // Clear wall-clock fallback before nullifying source.onended
    if (this.endedFallbackTimer) {
      clearTimeout(this.endedFallbackTimer);
      this.endedFallbackTimer = null;
    }
    if (this.source) {
      this.source.onended = null;  // ← CRITICAL: prevent stale onended from firing after stop()
      try { this.source.stop(); } catch (_) {}
      try { this.source.disconnect(); } catch (_) {}
      this.source = null;
    }
    this.isPlaying = false;
  }

  setVolume(vol) {
    this.volume = Math.max(0, Math.min(1, vol));
    if (this.gainNode) {
      this.gainNode.gain.value = this.volume;
    }
  }

  // Checkpoint: save current audio position before changing rate.
  // CRITICAL: without this, getCurrentTime() applies the new rate to the ENTIRE
  // elapsed time since source.start(), not just the portion after the rate change.
  _checkpoint() {
    if (!this.source || !this.ctx) return;
    const elapsed = this.ctx.currentTime - this.startTime;
    if (elapsed <= 0) return; // Playback has not started yet (scheduled in future)
    const currentRate = this.source.playbackRate.value;
    this.startPosition = Math.min(this.duration, this.startPosition + elapsed * currentRate);
    this.startTime = this.ctx.currentTime;
  }

  // Nudge playback speed ±1-3% to smoothly close small drifts (no audio gap/click)
  setRate(rate) {
    if (!this.source) return;
    this._checkpoint();   // ← anchor startPosition before changing rate
    this.source.playbackRate.value = Math.max(0.9, Math.min(1.1, rate));
  }

  resetRate() {
    if (!this.source) return;
    this._checkpoint();   // ← anchor startPosition before resetting rate
    this.source.playbackRate.value = 1.0;
  }

  getCurrentTime() {
    if (!this.isPlaying || !this.ctx) return this.startPosition;
    const elapsed = this.ctx.currentTime - this.startTime;
    if (elapsed < 0) return this.startPosition; // Scheduled in future
    const rate = this.source ? this.source.playbackRate.value : 1.0;
    // elapsed * rate is only accurate since the last _checkpoint() call
    return Math.min(this.duration, this.startPosition + elapsed * rate);
  }

  // Auto-detect browser/hardware speaker output pipeline latency (base + output latency in seconds)
  getHardwareLatency() {
    if (!this.ctx) return 0;
    const outLat = this.ctx.outputLatency || 0;
    const baseLat = this.ctx.baseLatency || 0;
    return outLat + baseLat;
  }
}

const audioEngine = new WebAudioSyncEngine();

function showYouTubeErrorUI(message, { showSkip = false } = {}) {
  showErr(ytError, '❌ ' + message, 0);
  if (ytErrorActions) {
    ytErrorActions.classList.remove('hidden');
  }
  if (btnYtSkipNext) {
    btnYtSkipNext.classList.toggle('hidden', !showSkip);
  }
}

function clearYouTubeErrorUI() {
  if (ytError) {
    clearTimeout(ytError._errTimer);
    ytError._errTimer = null;
    ytError.classList.add('hidden');
  }
  ytErrorActions?.classList.add('hidden');
}

function updateGlobalUnlockBanner() {
  const banner = document.getElementById('audio-unlock-banner');
  if (!banner) return;
  const titleEl = document.getElementById('unlock-title');
  const subEl = document.getElementById('unlock-sub');
  const btnEl = document.getElementById('btn-unlock-audio');

  if (controller && controller.activeType === 'youtube_iframe' && state.iframeUnlockMode) {
    if (state.iframeUnlockMode === 'muted') {
      if (titleEl) titleEl.textContent = 'Tap to unmute YouTube audio';
      if (subEl) subEl.textContent = 'Playback is synced muted until you tap';
      if (btnEl) btnEl.textContent = 'Unmute & Sync';
    } else {
      if (titleEl) titleEl.textContent = 'Tap to start & sync YouTube playback';
      if (subEl) subEl.textContent = 'Your browser paused autoplay — tap to catch up';
      if (btnEl) btnEl.textContent = 'Tap to Play';
    }
    banner.classList.remove('hidden');
    return;
  }

  const isSuspended = audioEngine.ctx && audioEngine.ctx.state === 'suspended';
  const shouldShow = state.roomIsPlaying && (!controller || controller.activeType !== 'youtube_iframe') && isSuspended;
  if (shouldShow) {
    if (titleEl) titleEl.textContent = 'Tap to enable audio';
    if (subEl) subEl.textContent = 'Your mobile browser requires a tap to start playing';
    if (btnEl) btnEl.textContent = 'Tap to Listen';
  }
  banner.classList.toggle('hidden', !shouldShow);
}

const { IFrameSyncAdapter, PlaybackController } = window.SyncPlayPlayback;

const iframeAdapter = new IFrameSyncAdapter({
  containerId: 'yt-player-host',
  initialVolume: !isNaN(state.volume) ? Math.max(0, Math.min(1, state.volume)) : 1.0,
  isRoomPlaying: () => state.roomIsPlaying,
  onDuration: dur => {
    if (controller.activeType === 'youtube_iframe' && dur > 0) {
      state.duration = dur;
      displayDuration.textContent = fmt(dur);
    }
  },
  onAutoplayBlocked: ({ mode }) => {
    if (controller.activeType !== 'youtube_iframe') return;
    state.iframeUnlockMode = mode === 'muted' ? 'muted' : 'blocked';
    updateGlobalUnlockBanner();
  },
  onAutoplayRecovered: () => {
    state.iframeUnlockMode = null;
    updateGlobalUnlockBanner();
  },
  onError: ({ message }) => {
    const canSkip = state.isHost && state.playlist && state.currentTrackIndex + 1 < state.playlist.length;
    showYouTubeErrorUI(message, { showSkip: canSkip });
    showToast('⚠️ ' + message, 8000);
    setPlayingVisuals(false);
    setSyncStatus('error');
  }
});

const controller = new PlaybackController({
  audioEngine,
  iframeAdapter,
  onSwitchToIframe: () => {
    if (visualizerAnimFrame) {
      cancelAnimationFrame(visualizerAnimFrame);
      visualizerAnimFrame = null;
    }
    albumArtWrap?.classList.add('hidden');
    artBars?.classList.add('hidden');
    ytPlayerWrap?.classList.remove('hidden');
    playerCard?.classList.add('is-iframe');
  },
  onSwitchToUpload: () => {
    state.iframeUnlockMode = null;
    ytPlayerWrap?.classList.add('hidden');
    playerCard?.classList.remove('is-iframe');
    albumArtWrap?.classList.remove('hidden');
    artBars?.classList.remove('hidden');
    updateGlobalUnlockBanner();
  }
});

// ─── DOM refs ─────────────────────────────────────────────────────────────────
const $ = id => document.getElementById(id);
const pages = { landing: $('page-landing'), room: $('page-room') };

// Landing
const inputCreateName = $('input-create-name');
const inputJoinName   = $('input-join-name');
const inputRoomCode   = $('input-room-code');
const btnCreate       = $('btn-create');
const btnJoin         = $('btn-join');
const landingError    = $('landing-error');
const btnRecreateRoom = $('btn-recreate-room');

// Header
const displayRoomId   = $('display-room-id');
const btnCopyId       = $('btn-copy-id');
const btnShareRoom    = $('btn-share-room');
const btnLeave        = $('btn-leave');

// Load panel
const loadPanel       = $('load-panel');
const tabYt           = $('tab-yt');
const tabFile         = $('tab-file');
const panelYt         = $('panel-yt');
const panelFile       = $('panel-file');
const inputYtUrl      = $('input-yt-url');
const btnLoadYt       = $('btn-load-yt');
const ytError         = $('yt-error');
const ytErrorActions  = $('yt-error-actions');
const btnYtSwitchUpload = $('btn-yt-switch-upload');
const btnYtSkipNext   = $('btn-yt-skip-next');
const dropZone        = $('drop-zone');
const inputFile       = $('input-file');
const fileError       = $('file-error');
const opProgressWrap  = $('progress-wrap');
const opProgressBar   = $('op-progress-bar');
const opProgressLabel = $('op-progress-label');

// Network reconnection banner
const reconnectBanner = $('reconnect-banner');
const reconnectMsg    = $('reconnect-msg');

function showReconnectBanner(msg = 'Network connection unstable. Reconnecting to SyncPlay…') {
  if (!reconnectBanner) return;
  if (reconnectMsg) reconnectMsg.textContent = msg;
  reconnectBanner.classList.remove('hidden');
}

function hideReconnectBanner() {
  if (!reconnectBanner) return;
  reconnectBanner.classList.add('hidden');
}

// Browser online/offline event listeners
window.addEventListener('online', () => {
  showToast('🌐 Network connection restored');
  hideReconnectBanner();
  if (state.socket && !state.socket.connected) {
    state.socket.connect();
  }
});
window.addEventListener('offline', () => {
  setSyncStatus('error');
  showReconnectBanner('⚠️ Network connection offline. Waiting for signal…');
});

// Player states
const guestWaiting    = $('guest-waiting');
const hostPrompt      = $('host-prompt');
const playerCard      = $('player-card');
const ytPlayerWrap    = $('yt-player-wrap');
const albumArtWrap    = $('album-art-wrap');
const albumArtImg     = $('album-art-img');
const artBars         = $('art-bars');
const displayTrack    = $('display-track-name');
const controlsBar     = $('controls-bar');
const btnPlayPause    = $('btn-play-pause');
const iconPlay        = $('icon-play');
const iconPause       = $('icon-pause');
const btnSeekBack     = $('btn-seek-back');
const btnSeekFwd      = $('btn-seek-fwd');
const btnMute         = $('btn-mute');
const volumeSlider    = $('volume-slider');
const scrubTrack      = $('scrub-track');
const scrubFill       = $('scrub-fill');
const displayCurrent  = $('display-current');
const displayDuration = $('display-duration');
const ctrlBadge       = $('ctrl-badge');

// New UI/UX elements
const ambientAura        = $('ambient-aura');
const reactionStage      = $('reaction-stage');
const reactionBar        = $('reaction-bar');
const reactionBtns       = document.querySelectorAll('.reaction-btn');
const ytSearchResults    = $('yt-search-results');
const btnPartyQr         = $('btn-party-qr');
const qrModal            = $('qr-modal');
const btnCloseQr         = $('btn-close-qr');
const qrCanvas           = $('qr-canvas');
const qrRoomCode         = $('qr-room-code');
const btnQrCopyLink      = $('btn-qr-copy-link');
const btnRandCreateName  = $('btn-rand-create-name');
const btnRandJoinName    = $('btn-rand-join-name');
const btnJoinText        = $('btn-join-text');

// Users & Playlist
const userCount       = $('user-count');
const usersList       = $('users-list');
const playlistCount   = $('playlist-count');
const playlistList    = $('playlist-list');
const syncDot         = $('sync-dot');
const syncLabel       = $('sync-label');
const toastEl         = $('toast');


// ─── Utilities ────────────────────────────────────────────────────────────────

function showPage(name) {
  Object.values(pages).forEach(p => p.classList.remove('active'));
  pages[name].classList.add('active');
}

function showToast(msg, ms = 2800) {
  toastEl.textContent = msg;
  toastEl.classList.remove('hidden');
  clearTimeout(toastEl._t);
  toastEl._t = setTimeout(() => toastEl.classList.add('hidden'), ms);
}

function showErr(el, msg, durationMs = 5000) {
  if (!el) return;
  clearTimeout(el._errTimer);
  el._errTimer = null;
  el.textContent = msg;
  el.classList.remove('hidden');
  if (durationMs > 0) {
    el._errTimer = setTimeout(() => {
      el.classList.add('hidden');
      el._errTimer = null;
    }, durationMs);
  }
}

function fmt(s) {
  if (!isFinite(s) || s < 0) return '0:00';
  return `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, '0')}`;
}

function esc(s) {
  return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}

function setSyncStatus(st, driftMs = null) {
  if (st === 'host') {
    syncDot.className = 'sync-dot synced';
    syncLabel.textContent = '👑 Room Host (Master)';
  } else if (st === 'synced') {
    syncDot.className = 'sync-dot synced';
    syncLabel.textContent = driftMs !== null ? `Synced (${driftMs >= 0 ? '+' : ''}${driftMs}ms from Host)` : 'Synced';
  } else if (st === 'syncing') {
    syncDot.className = 'sync-dot syncing';
    syncLabel.textContent = driftMs !== null ? `Syncing (${driftMs >= 0 ? '+' : ''}${driftMs}ms from Host)` : 'Syncing…';
  } else if (st === 'error') {
    syncDot.className = 'sync-dot error';
    syncLabel.textContent = 'Sync error';
  }
}

function setPlayingVisuals(playing) {
  iconPlay.classList.toggle('hidden', playing);
  iconPause.classList.toggle('hidden', !playing);
  artBars.classList.toggle('playing', playing);
}


// ─── NTP Clock Sync ───────────────────────────────────────────────────────────

let clockSyncPromise = null;

function ensureClockSynced() {
  if (state.clockSynced) return Promise.resolve();
  return clockSyncPromise || syncClock();
}

async function syncClock() {
  if (clockSyncPromise) return clockSyncPromise;
  clockSyncPromise = _runSyncClock().finally(() => {
    clockSyncPromise = null;
  });
  return clockSyncPromise;
}

async function _runSyncClock() {
  if (!state.isHost && syncLabel.textContent === 'Sync error') {
    setSyncStatus('syncing');
  }
  const samples = [];
  
  // Use Socket.io WebSocket ping if available for ultra-low latency, fallback to HTTP
  const fetchPingMeta = () => fetch('/ping')
    .then(r => {
      if (r.status === 502 || r.status === 503) {
        showReconnectBanner('⏳ Waking up SyncPlay server…');
        return null;
      }
      if (!r.ok) return null;
      return r.json();
    })
    .then(d => {
      if (d) {
        if (d.playbackMode) state.playbackMode = d.playbackMode;
        if (typeof d.searchAvailable === 'boolean') {
          state.searchAvailable = d.searchAvailable;
          applySearchAvailabilityUI();
        }
      }
      return d?.serverTime || null;
    })
    .catch(() => null);

  const getPing = () => {
    if (state.socket && state.socket.connected) {
      return new Promise(resolve => {
        let timedOut = false;
        const timer = setTimeout(() => {
          timedOut = true;
          fetchPingMeta().then(resolve);
        }, 1500);

        state.socket.emit('ping-clock', res => {
          if (timedOut) return;
          clearTimeout(timer);
          resolve(res?.serverTime || null);
        });
      });
    }
    return fetchPingMeta();
  };

  if (!state.roomId) {
    fetchPingMeta();
  }

  for (let i = 0; i < 6; i++) {
    const t1 = Date.now();
    const serverTime = await getPing();
    const t3 = Date.now();
    if (serverTime) {
      const rtt = t3 - t1;
      const offset = serverTime - (t1 + t3) / 2;
      samples.push({ rtt, offset });
    }
    await new Promise(r => setTimeout(r, 40));
  }
  if (samples.length > 0) {
    // Filter by lowest RTT (least network delay jitter)
    samples.sort((a, b) => a.rtt - b.rtt);
    const bestCandidates = samples.slice(0, Math.min(3, samples.length));
    bestCandidates.sort((a, b) => a.offset - b.offset);
    state.clockOffset = bestCandidates[Math.floor(bestCandidates.length / 2)].offset;
    state.clockSynced = true;
    if (!state.isHost) {
      setSyncStatus('synced');
    }
    console.log(`[NTP] bestRTT=${samples[0].rtt}ms offset=${state.clockOffset.toFixed(1)}ms`);
  }
}


// ─── Socket.io ────────────────────────────────────────────────────────────────

function getUserToken() {
  let token = localStorage.getItem('syncplay_user_token');
  if (!token) {
    token = 'usr_' + Math.random().toString(36).substring(2, 10);
    localStorage.setItem('syncplay_user_token', token);
  }
  return token;
}

function connectSocket() {
  if (state.socket && state.socket.connected) return;
  if (state.socket) {
    state.socket.removeAllListeners();
    state.socket.disconnect();
  }
  state.socket = io({
    transports: ['websocket', 'polling'],
    reconnection: true,
    reconnectionAttempts: Infinity,
    reconnectionDelay: 500,     // Reconnect within 500ms after a network blip
    reconnectionDelayMax: 2500,  // Max backoff capped at 2.5s for fast recovery
    randomizationFactor: 0.2,
    timeout: 15000
  });

  state.socket.on('connect', () => {
    console.log('[Socket] Connected:', state.socket.id);
    hideReconnectBanner();
    if (state.isHost) setSyncStatus('host');
    else if (state.roomId) setSyncStatus('synced');

    // Auto-reconnect to room if already joined or saved in session
    const savedRoomId = state.roomId || sessionStorage.getItem('syncplay_room_id');
    const savedName = state.myName || sessionStorage.getItem('syncplay_user_name') || 'Listener';
    if (savedRoomId) {
      state.roomId = savedRoomId;
      state.myName = savedName;
      console.log('[Socket] Re-syncing clock before rejoin...');
      // Fix 3d: Sync clock FIRST, then rejoin room for accurate playback alignment
      syncClock().then(() => {
        console.log('[Socket] Clock synced. Rejoining room:', state.roomId);
        state.socket.emit('join-room', {
          roomId: state.roomId,
          userName: state.myName,
          userToken: getUserToken()
        }, res => {
          if (res && res.success) {
            state.isHost = res.isHost;
            enterRoom(res.room, res.isHost);
            hideReconnectBanner();
            showToast('🟢 Reconnected to room');
          } else if (res && res.error) {
            const lostYt = (state.playlist || []).filter(t => t && (t.sourceType === 'youtube_iframe' || t.videoId));
            const lostUploads = (state.playlist || []).some(t => t && t.sourceType === 'upload');
            state.lastLostRoomPlaylist = lostYt;
            const lostMsg = /not found/i.test(res.error)
              ? (lostYt.length > 0
                  ? `Room expired after server sleep. Recreate it to restore your ${lostYt.length} YouTube track(s)${lostUploads ? ' (re-upload local files)' : ''}.`
                  : 'Room expired or server restarted. Create or join a new room.')
              : res.error;
            showToast('⚠️ ' + lostMsg, 7000);
            showErr(landingError, lostMsg, 0);
            if (btnRecreateRoom) {
              btnRecreateRoom.classList.toggle('hidden', !(/not found/i.test(res.error) && lostYt.length > 0));
            }
            controller.teardownAll();
            state.roomId = null;
            state.isHost = false;
            sessionStorage.removeItem('syncplay_room_id');
            sessionStorage.removeItem('syncplay_user_name');
            showPage('landing');
          }
        });
      });
    }
  });

  state.socket.on('disconnect', (reason) => {
    if (reason === 'io client disconnect') return;
    setSyncStatus('error');
    showReconnectBanner('⚠️ Network connection lost. Reconnecting to SyncPlay…');
  });

  // Live floating emoji reaction burst from room listeners
  state.socket.on('reaction', ({ emoji, userName, userId }) => {
    if (userId !== state.socket?.id) {
      spawnFloatingEmoji(emoji);
    }
  });

  state.socket.io.on('reconnect_attempt', (attempt) => {
    setSyncStatus('error');
    showReconnectBanner(`⚠️ Reconnecting to SyncPlay… (attempt ${attempt})`);
  });

  state.socket.io.on('reconnect_error', () => {
    showReconnectBanner('⚠️ Network unstable. Retrying connection…');
  });

  state.socket.io.on('reconnect_failed', () => {
    showReconnectBanner('❌ Reconnection failed. Please check your internet.');
  });

  state.socket.on('user-status-changed', ({ users, newHostName, reconnectedName }) => {
    const myToken = getUserToken();
    const isMeHost = users.some(u => u.isHost && (u.id === state.socket?.id || u.userToken === myToken));

    if (isMeHost !== state.isHost) {
      state.isHost = isMeHost;
      applyMode();
      if (isMeHost) {
        showToast('👑 You are now the room Host!', 4000);
      }
    } else if (newHostName) {
      showToast(`👑 ${newHostName} is now the room Host`);
    } else if (reconnectedName) {
      showToast(`🟢 ${reconnectedName} reconnected`);
    }

    _lastUsersSig = ''; // Force re-render — socket IDs change on reconnect
    renderUsers(users);
  });

  state.socket.on('user-joined', ({ name, users }) => {
    _lastUsersSig = ''; // Force re-render on every join
    renderUsers(users);
    // Only show toast if this isn't our own join event
    if (name !== state.myName) showToast(`🎵 ${name} joined`);
  });
  state.socket.on('user-left',   ({ name, users, newHostId }) => {
    _lastUsersSig = ''; // Force re-render on every leave
    renderUsers(users);
    showToast(`👋 ${name} left`);
    if (newHostId === state.socket.id && !state.isHost) {
      state.isHost = true;
      applyMode();
      showToast('👑 You are now the host!', 4000);
    }
  });

  // Download progress (all clients see the bar)
  state.socket.on('download-start', () => {
    opProgressWrap.classList.remove('hidden');
    opProgressBar.style.width = '0%';
    opProgressLabel.textContent = 'Starting…';
    hostPrompt.classList.add('hidden');
    guestWaiting.classList.add('hidden');
  });

  state.socket.on('download-progress', ({ percent, status }) => {
    opProgressWrap.classList.remove('hidden');
    opProgressBar.style.width = percent + '%';
    const labels = { downloading: `Downloading… ${percent}%`, converting: 'Converting to MP3…', done: 'Done!' };
    opProgressLabel.textContent = labels[status] ?? `${percent}%`;
    if (status === 'done') setTimeout(() => opProgressWrap.classList.add('hidden'), 1200);
  });

  state.socket.on('download-error', (payload = {}) => {
    const message = payload.message || 'Unknown download error';
    opProgressWrap.classList.add('hidden');
    showErr(ytError, '❌ ' + message, 15000);
    showToast('Download failed: ' + message, 8000);
    // Restore prompt for the user to try again
    if (!playerCard.classList.contains('hidden')) return;
    if (state.isHost) {
      hostPrompt.classList.remove('hidden');
    } else {
      guestWaiting.classList.remove('hidden');
    }
  });

  // Track ready — load audio upload OR official YouTube IFrame player
  state.socket.on('track-loaded', ({ sourceType, videoId, trackName, thumbnail, audioUrl, playlist, currentTrackIndex, autoPlay, playAt }) => {
    clearYouTubeErrorUI();
    state.roomIsPlaying = !!autoPlay;
    state.offsetHistory = [];
    setPlayingVisuals(!!autoPlay);
    const resolvedType = sourceType || (videoId ? 'youtube_iframe' : 'upload');
    const trackKey = `${state.roomId}_${currentTrackIndex !== undefined ? currentTrackIndex : 0}_${resolvedType}_${videoId || trackName}`;

    if (resolvedType === 'youtube_iframe' && videoId) {
      loadYouTubeTrack(videoId, trackName, 0, () => {
        if (autoPlay && playAt) {
          schedulePlay(0, playAt);
        }
      }, thumbnail, trackKey, !!autoPlay);
    } else {
      loadAudio(audioUrl, trackName, 0, () => {
        if (autoPlay && playAt) {
          schedulePlay(0, playAt);
        }
      }, thumbnail, trackKey);
    }

    if (playlist) {
      state.playlist = playlist;
      state.currentTrackIndex = currentTrackIndex;
      renderPlaylist(playlist, currentTrackIndex);
    }
    showToast(`🎵 "${trackName}" loaded`);
  });

  // Playlist queue update without interrupting playback
  state.socket.on('playlist-updated', ({ playlist, currentTrackIndex, addedTrackName, addedBy }) => {
    if (playlist) {
      state.playlist = playlist;
      state.currentTrackIndex = currentTrackIndex;
      renderPlaylist(playlist, currentTrackIndex);
      triggerSmartPreload();
    }
    if (addedTrackName) {
      showToast(`🎶 "${addedTrackName}" added to queue by ${addedBy || 'someone'}`);
    }
  });

  // Room cleared (playlist empty)
  state.socket.on('room-cleared', () => {
    clearTimeout(state.sync.playTimeout);
    clearInterval(state.progressInterval);
    clearYouTubeErrorUI();
    controller.teardownAll();
    if (visualizerAnimFrame) {
      cancelAnimationFrame(visualizerAnimFrame);
      visualizerAnimFrame = null;
    }
    state.iframeUnlockMode = null;
    updateGlobalUnlockBanner();
    playerCard.classList.add('hidden');
    playerCard.classList.remove('is-iframe');
    ytPlayerWrap?.classList.add('hidden');
    controlsBar.classList.add('hidden');
    hostPrompt.classList.remove('hidden');
    state.playlist = [];
    state.currentTrackIndex = -1;
    state.offsetHistory = [];
    state.duration = 0;
    state.roomIsPlaying = false;
    renderPlaylist([], -1);
    showToast('Playlist is now empty');
  });

  // Error notifications
  state.socket.on('error-msg', ({ message }) => {
    if (message) showToast('⚠️ ' + message);
  });

  // Playback events — ALL clients (host & guests) process these symmetrically
  state.socket.on('play',  ({ position, playAt }) => {
    state.roomIsPlaying = true;
    state.lastSyncTargetPos = position;
    state.lastSyncServerTime = playAt || (Date.now() + state.clockOffset);
    state.offsetHistory = [];
    schedulePlay(position, playAt);
  });
  state.socket.on('pause', ({ position }) => {
    state.roomIsPlaying = false;
    state.offsetHistory = [];
    clearTimeout(state.sync.playTimeout);
    controller.pause(position);
    state.sync.active = false;
    setPlayingVisuals(false);
  });
  state.socket.on('seek',  ({ position, playAt, isPlaying }) => {
    state.roomIsPlaying = isPlaying;
    state.lastSyncTargetPos = position;
    state.lastSyncServerTime = playAt || (Date.now() + state.clockOffset);
    state.offsetHistory = [];
    clearTimeout(state.sync.playTimeout);
    if (isPlaying && playAt) {
      schedulePlay(position, playAt);
    } else {
      controller.pause(position);
      state.sync.active = false;
      setPlayingVisuals(false);
    }
  });

  // ─── Dual-Engine Sync Controller ──────────────────────────────────────────────
  // WebAudio ('upload'): ±1%/±3% continuous rate nudge + 500ms hard seek
  // YouTube IFrame ('youtube_iframe'): 350ms deadband + discrete rate + 1800ms seek
  state.socket.on('sync-pulse', ({ position, serverTime, isPlaying, hostHardwareLatency }) => {
    if (!isPlaying || state.isSeeking) return;

    state.lastSyncTargetPos = position;
    state.lastSyncServerTime = serverTime;

    controller.handleSyncPulse({ position, serverTime, isPlaying, hostHardwareLatency }, (activeType, activeEngine) => {
      if (state.isHost) {
        activeEngine.resetRate();
        setSyncStatus('host');
        return;
      }

      const nowServer = Date.now() + state.clockOffset;
      const elapsedSincePulse = (nowServer - serverTime) / 1000;
      const userManualOffsetSec = state.audioOffsetMs / 1000;

      // Apply auto-hardware latency compensation only when both endpoints are on WebAudio
      const autoHwOffsetSec = activeType === 'upload'
        ? (activeEngine.getHardwareLatency() - (typeof hostHardwareLatency === 'number' ? hostHardwareLatency : 0))
        : 0;

      const targetPos = position + elapsedSincePulse + autoHwOffsetSec + userManualOffsetSec;

      if (activeType === 'youtube_iframe') {
        const dur = activeEngine.duration || 0;
        const nowLocal = Date.now();
        if (activeEngine.isBuffering || (activeEngine.lastSeekIssuedAt > 0 && (nowLocal - activeEngine.lastSeekIssuedAt) < 1200)) {
          setSyncStatus('syncing');
          return;
        }
        if (!activeEngine.isPlaying) {
          // Avoid spamming playAt while waiting on a pending start or mobile autoplay tap
          const recentlyRequested = activeEngine.playRequested && (nowLocal - activeEngine.lastPlayRequestAt) < 2500;
          if (!recentlyRequested && !state.iframeUnlockMode && (dur === 0 || targetPos < dur)) {
            activeEngine.playAt(targetPos, nowLocal + state.clockOffset + 50, state.clockOffset);
            setPlayingVisuals(true);
            state.roomIsPlaying = true;
          }
          return;
        }

        const curTime = activeEngine.getCurrentTime();
        const rawDriftMs = Math.round((curTime - targetPos) * 1000);
        state.offsetHistory.push(rawDriftMs);
        if (state.offsetHistory.length > 5) state.offsetHistory.shift();
        const smoothedDriftMs = Math.round(
          state.offsetHistory.reduce((a, b) => a + b, 0) / state.offsetHistory.length
        );

        const res = activeEngine.handleDrift(smoothedDriftMs, targetPos, nowLocal);
        if (res.action === 'deadband') {
          setSyncStatus('synced', smoothedDriftMs);
        } else if (res.action === 'seek') {
          state.offsetHistory = [];
          setSyncStatus('syncing', smoothedDriftMs);
          console.log(`[IFrame Sync] SEEK drift=${smoothedDriftMs}ms → ${res.targetPos.toFixed(2)}s`);
        } else if (res.action === 'rate_nudge') {
          state.offsetHistory = [];
          setSyncStatus('syncing', smoothedDriftMs);
          console.log(`[IFrame Sync] RATE ${res.rate}x drift=${smoothedDriftMs}ms (${res.resetMs}ms)`);
        } else {
          setSyncStatus('syncing', smoothedDriftMs);
        }
        return;
      }

      // WebAudio ('upload') sync path
      if (!activeEngine.duration || !activeEngine.buffer) return;

      if (!activeEngine.isPlaying) {
        if (targetPos < activeEngine.duration) {
          console.log(`[Sync] Catching up unsynced guest playback from pulse at targetPos=${targetPos.toFixed(2)}s`);
          activeEngine.playAt(targetPos, Date.now() + state.clockOffset + 50, state.clockOffset);
          setPlayingVisuals(true);
          state.roomIsPlaying = true;
        }
        return;
      }

      const curTime = activeEngine.getCurrentTime();
      const rawDriftMs = Math.round((curTime - targetPos) * 1000);

      state.offsetHistory.push(rawDriftMs);
      if (state.offsetHistory.length > 5) state.offsetHistory.shift();
      const smoothedDriftMs = Math.round(
        state.offsetHistory.reduce((a, b) => a + b, 0) / state.offsetHistory.length
      );
      const absDrift = Math.abs(smoothedDriftMs);

      if (absDrift > 500) {
        const now = Date.now();
        if (now - state.lastHardSeekTime < 2000) {
          console.log(`[Sync] Suppressed hard seek (cooldown, ${now - state.lastHardSeekTime}ms since last)`);
          setSyncStatus('syncing', smoothedDriftMs);
          return;
        }
        activeEngine.playAt(targetPos, Date.now() + state.clockOffset, state.clockOffset);
        activeEngine.resetRate();
        state.offsetHistory = [];
        state.lastHardSeekTime = now;
        setSyncStatus('syncing', smoothedDriftMs);
        console.log(`[Sync] HARD SEEK drift=${smoothedDriftMs}ms`);
      } else if (absDrift > 150) {
        const nudge = smoothedDriftMs > 0 ? 0.97 : 1.03;
        activeEngine.setRate(nudge);
        setSyncStatus('syncing', smoothedDriftMs);
        console.log(`[Sync] SPEED NUDGE ${nudge}x drift=${smoothedDriftMs}ms`);
      } else if (absDrift > 5) {
        const nudge = smoothedDriftMs > 0 ? 0.99 : 1.01;
        activeEngine.setRate(nudge);
        setSyncStatus('synced', smoothedDriftMs);
      } else {
        activeEngine.resetRate();
        setSyncStatus('synced', smoothedDriftMs);
      }
    });
  });
}


// ─── Synchronized Playback ───────────────────────────────────────────────────
function schedulePlay(position, playAt) {
  clearTimeout(state.sync.playTimeout);
  controller.playAt(position, playAt, state.clockOffset);
  setPlayingVisuals(true);
}


// ─── Real-Time WebAudio Spectrum Visualizer ──────────────────────────────────
let visualizerAnimFrame = null;
function startVisualizerLoop() {
  if (visualizerAnimFrame) cancelAnimationFrame(visualizerAnimFrame);
  const spans = artBars ? artBars.querySelectorAll('span') : [];
  if (!spans || spans.length === 0) return;

  const updateSpectrum = () => {
    if (audioEngine.isPlaying && !artBars.classList.contains('hidden')) {
      const freqs = audioEngine.getFrequencyData();
      if (freqs && freqs.length > 0) {
        for (let i = 0; i < spans.length; i++) {
          const bin = Math.min(freqs.length - 1, Math.floor(i * (freqs.length / spans.length)));
          const val = freqs[bin]; // 0 - 255
          const heightPx = Math.max(5, Math.min(42, Math.round((val / 255) * 42)));
          spans[i].style.height = `${heightPx}px`;
        }
      }
    } else {
      spans.forEach(s => s.style.height = '');
    }
    visualizerAnimFrame = requestAnimationFrame(updateSpectrum);
  };
  visualizerAnimFrame = requestAnimationFrame(updateSpectrum);
}

// ─── MediaSession API Integration (Lockscreen & Background Controls) ──────────
function updateMediaSession(trackName, thumbnail = null) {
  if (!('mediaSession' in navigator)) return;
  const artwork = thumbnail ? [{ src: thumbnail, sizes: '320x180', type: 'image/jpeg' }] : [];
  navigator.mediaSession.metadata = new MediaMetadata({
    title: trackName || 'SyncPlay Audio',
    artist: 'SyncPlay (Room ' + (state.roomId || 'Shared') + ')',
    album: 'SyncPlay',
    artwork
  });

  try {
    navigator.mediaSession.setActionHandler('play', () => {
      if (state.isHost && !state.roomIsPlaying) btnPlayPause.click();
    });
    navigator.mediaSession.setActionHandler('pause', () => {
      if (state.isHost && state.roomIsPlaying) btnPlayPause.click();
    });
    navigator.mediaSession.setActionHandler('seekbackward', () => {
      if (state.isHost) btnSeekBack.click();
    });
    navigator.mediaSession.setActionHandler('seekforward', () => {
      if (state.isHost) btnSeekFwd.click();
    });
  } catch (_) {}
}

// ─── Load YouTube IFrame Track ────────────────────────────────────────────────
async function loadYouTubeTrack(videoId, trackName, startPos = 0, onReadyCallback = null, thumbnail = null, trackKey = null, autoPlay = false) {
  clearTimeout(state.sync.playTimeout);
  clearInterval(state.progressInterval);
  const gen = controller.switchEngine('youtube_iframe');
  setPlayingVisuals(autoPlay);
  state.sync.active = false;
  state.duration = 0;

  hostPrompt.classList.add('hidden');
  guestWaiting.classList.add('hidden');
  playerCard.classList.remove('hidden');
  controlsBar.classList.remove('hidden');
  displayTrack.textContent = trackName || videoId;
  displayDuration.textContent = '0:00';
  displayCurrent.textContent = fmt(startPos);
  scrubFill.style.width = '0%';

  state.currentThumbnail = thumbnail || `https://i.ytimg.com/vi/${videoId}/mqdefault.jpg`;
  updateAmbientAura(null);
  updateMediaSession(trackName, state.currentThumbnail);

  try {
    opProgressWrap.classList.remove('hidden');
    opProgressBar.style.width = '40%';
    opProgressLabel.textContent = 'Loading YouTube player…';

    const dur = await iframeAdapter.loadTrack(videoId, trackKey, {
      autoPlay,
      startPos,
      generation: gen
    });
    if (gen !== controller.loadGeneration) return;

    if (dur > 0) {
      state.duration = dur;
      displayDuration.textContent = fmt(dur);
    }
    startProgressLoop();
    opProgressBar.style.width = '100%';
    setTimeout(() => opProgressWrap.classList.add('hidden'), 350);
    if (onReadyCallback) onReadyCallback();
    setTimeout(triggerSmartPreload, 2000);
  } catch (err) {
    if (gen !== controller.loadGeneration) return;
    opProgressWrap.classList.add('hidden');
    console.error('[YouTube IFrame Load Error]', err);
    showYouTubeErrorUI(err.message || 'Could not load YouTube IFrame Player API.', {
      showSkip: state.isHost && state.playlist && state.currentTrackIndex + 1 < state.playlist.length
    });
  }
}

// ─── Load audio ───────────────────────────────────────────────────────────────
async function loadAudio(url, trackName, startPos = 0, onReadyCallback = null, thumbnail = null, trackKey = null) {
  clearTimeout(state.sync.playTimeout);
  clearInterval(state.progressInterval);
  const gen = controller.switchEngine('upload');
  audioEngine.pause();
  setPlayingVisuals(false);
  state.sync.active = false;

  hostPrompt.classList.add('hidden');
  guestWaiting.classList.add('hidden');
  playerCard.classList.remove('hidden');
  controlsBar.classList.remove('hidden');
  displayTrack.textContent = trackName || 'Unknown Track';

  state.currentThumbnail = thumbnail || null;
  if (albumArtImg) {
    if (thumbnail) {
      albumArtImg.src = thumbnail;
      albumArtImg.classList.remove('hidden');
      albumArtWrap?.classList.add('has-thumb');
      updateAmbientAura(albumArtImg);
    } else {
      albumArtImg.classList.add('hidden');
      albumArtWrap?.classList.remove('has-thumb');
      updateAmbientAura(null);
    }
  }

  updateMediaSession(trackName, thumbnail);
  startVisualizerLoop();

  try {
    opProgressWrap.classList.remove('hidden');
    opProgressBar.style.width = '0%';
    opProgressLabel.textContent = 'Buffering audio…';

    const onProgress = (pct, receivedBytes, totalBytes) => {
      if (gen !== controller.loadGeneration) return;
      opProgressWrap.classList.remove('hidden');
      opProgressBar.style.width = pct + '%';
      const mbReceived = (receivedBytes / (1024 * 1024)).toFixed(1);
      const mbTotal = (totalBytes / (1024 * 1024)).toFixed(1);
      opProgressLabel.textContent = `Buffering: ${pct}% (${mbReceived}MB / ${mbTotal}MB)`;
    };

    const dur = await audioEngine.loadTrack(url, trackKey, onProgress);
    if (gen !== controller.loadGeneration) return;
    opProgressLabel.textContent = '⚡ Decoding audio buffer…';
    opProgressBar.style.width = '100%';

    state.duration = dur;
    displayDuration.textContent = fmt(state.duration);
    audioEngine.startPosition = startPos;
    startProgressLoop();
    setTimeout(() => {
      if (gen === controller.loadGeneration) opProgressWrap.classList.add('hidden');
    }, 500);
    showToast(`🎵 "${trackName}" ready`);
    if (onReadyCallback) onReadyCallback();

    // Smart Background Pre-Fetching: Queue next track in background after 2 seconds
    setTimeout(triggerSmartPreload, 2000);
  } catch (err) {
    if (gen !== controller.loadGeneration) return;
    opProgressWrap.classList.add('hidden');
    console.error('[WebAudio Load Error]', err);
    showToast('❌ Failed to load audio: ' + err.message);
  }
}

// ─── Smart Background Queue Pre-fetcher ───────────────────────────────────────
function triggerSmartPreload() {
  if (!state.playlist || state.playlist.length === 0) return;
  const nextIdx = state.currentTrackIndex + 1;
  if (nextIdx >= state.playlist.length) return;
  const nextTrack = state.playlist[nextIdx];
  if (!nextTrack || nextTrack.sourceType === 'youtube_iframe' || nextTrack.videoId) return;

  const nextTrackKey = `${state.roomId}_${nextIdx}_upload_${nextTrack.trackName}`;
  const nextUrl = `/audio/${state.roomId}?idx=${nextIdx}&t=${encodeURIComponent(nextTrack.id || nextTrackKey)}`;

  console.log(`[Smart Preload] Pre-fetching next track in queue: "${nextTrack.trackName}"`);
  audioEngine.preloadTrack(nextUrl, nextTrackKey);
}

let hostPulseCounter = 0;

// Pulse every 500ms when the tab is visible (tight sync), every 2000ms when hidden
// (browsers throttle background intervals to ~1s anyway, so 4-tick cadence is fine)
function getHostPulseEvery() {
  return document.hidden ? 4 : 1; // multiples of the 500ms base tick
}

function startProgressLoop() {
  clearInterval(state.progressInterval);
  hostPulseCounter = 0; // reset counter so first pulse fires immediately
  state.progressInterval = setInterval(() => {
    if (state.isSeeking || !controller.activeEngine) return;
    const dur = controller.getDuration();
    const curTime = controller.getCurrentTime();
    if (dur > 0) {
      state.duration = dur;
      displayDuration.textContent = fmt(dur);
      const pct = Math.max(0, Math.min(100, (curTime / dur) * 100));
      scrubFill.style.width = pct + '%';

      // Smart Background Pre-Buffering: Silently preload next uploaded track
      if (state.playlist && state.currentTrackIndex + 1 < state.playlist.length && (pct >= 30 || (dur - curTime <= 45))) {
        triggerSmartPreload();
      }
    }
    displayCurrent.textContent = fmt(curTime);

    const activePlaying = Boolean(controller.activeEngine.isPlaying) && !controller.activeEngine.isBuffering;
    const activeHwLatency = (controller.activeType === 'upload' && typeof controller.activeEngine.getHardwareLatency === 'function')
      ? controller.activeEngine.getHardwareLatency()
      : 0;

    if (state.isHost && activePlaying && controller.isReady() && state.socket) {
      hostPulseCounter++;
      if (hostPulseCounter % getHostPulseEvery() === 0) {
        state.socket.emit('host-pulse', {
          position: curTime,
          serverTime: Date.now() + state.clockOffset,
          hardwareLatency: activeHwLatency
        });
        hostPulseCounter = 0; // prevent unbounded growth
      }
    }
  }, 500);
}


// ─── Playback controls ────────────────────────────────────────────────────────

function setControlsEnabled(enabled) {
  btnPlayPause.disabled = !enabled;
  btnSeekBack.disabled  = !enabled;
  btnSeekFwd.disabled   = !enabled;
  scrubTrack.style.pointerEvents = enabled ? 'auto' : 'none';
    scrubTrack.style.cursor        = enabled ? 'pointer' : 'default';
}

btnPlayPause.addEventListener('click', () => {
  if (!state.isHost || !controller.isReady()) return;
  const pos = controller.getCurrentTime();
  // Use server-authoritative state — never read DOM classes
  if (!state.roomIsPlaying) {
    state.socket.emit('play', { position: pos });
  } else {
    state.socket.emit('pause', { position: pos });
  }
});

btnSeekBack.addEventListener('click', () => {
  if (!state.isHost || !controller.activeEngine) return;
  const pos = Math.max(0, controller.getCurrentTime() - 10);
  state.socket.emit('seek', { position: pos });
});

btnSeekFwd.addEventListener('click', () => {
  if (!state.isHost || !controller.activeEngine) return;
  const dur = controller.getDuration() || state.duration || 0;
  const pos = dur > 0 ? Math.min(dur, controller.getCurrentTime() + 10) : controller.getCurrentTime() + 10;
  state.socket.emit('seek', { position: pos });
});

function toggleMute() {
  state.isMuted = !state.isMuted;
  if (state.isMuted) {
    state.previousVolume = state.volume || audioEngine.volume || 1;
    controller.setVolume(0);
    if (volumeSlider) volumeSlider.value = 0;
    btnMute?.classList.add('muted');
  } else {
    const restoredVol = state.previousVolume > 0 ? state.previousVolume : 1;
    state.volume = restoredVol;
    controller.setVolume(restoredVol);
    if (volumeSlider) volumeSlider.value = restoredVol;
    btnMute?.classList.remove('muted');
    try { localStorage.setItem('syncplay_volume', String(restoredVol)); } catch (_) {}
  }
}
btnMute?.addEventListener('click', toggleMute);

if (volumeSlider) {
  volumeSlider.value = !isNaN(state.volume) ? state.volume : 1;

  // Debounced localStorage write (50ms) — the audio gain is set immediately on
  // every input event for smooth real-time response, but the heavyweight
  // localStorage.setItem is deferred so it only fires once the user stops dragging.
  const saveVolume = debounce((v) => {
    try { localStorage.setItem('syncplay_volume', String(v)); } catch (_) {}
  }, 50);

  volumeSlider.addEventListener('input', () => {
    const v = parseFloat(volumeSlider.value);
    state.volume = v;
    controller.setVolume(v);
    if (v > 0 && state.isMuted) {
      state.isMuted = false;
      btnMute?.classList.remove('muted');
    }
    saveVolume(v);
  });
}

// Audio offset slider — compensates for device hardware speaker latency
// Scrubbing — mouse + touch support
let scrubbing = false;
let isPlayingBeforeScrub = false;

function startScrub(e) {
  if (!state.isHost || !controller.getDuration()) return;
  scrubbing = true;
  state.isSeeking = true;
  isPlayingBeforeScrub = Boolean(controller.activeEngine?.isPlaying);
  doScrub(getEventPos(e));
}
function moveScrub(e) {
  if (!scrubbing) return;
  doScrub(getEventPos(e));
}
function endScrub(e) {
  if (!scrubbing) return;
  scrubbing = false;
  state.isSeeking = false;
  const pos = getScrubPos(getEventPos(e));
  state.socket.emit('seek', { position: pos });
  // Restore visual state so button matches actual playing state
  setPlayingVisuals(isPlayingBeforeScrub);
}

// Normalize mouse and touch events to a single {clientX} object
function getEventPos(e) {
  return e.touches ? e.touches[0] || e.changedTouches[0] : e;
}

scrubTrack.addEventListener('mousedown',  startScrub);
scrubTrack.addEventListener('touchstart', startScrub, { passive: true });
document.addEventListener('mousemove',  moveScrub);
document.addEventListener('touchmove',  moveScrub, { passive: true });
document.addEventListener('mouseup',    endScrub);
document.addEventListener('touchend',   endScrub);

function getScrubPos(e) {
  const r = scrubTrack.getBoundingClientRect();
  return Math.max(0, Math.min(1, (e.clientX - r.left) / r.width)) * (controller.getDuration() || 0);
}
function doScrub(e) {
  const dur = controller.getDuration();
  const pos = getScrubPos(e);
  const pct = dur ? (pos / dur) * 100 : 0;
  scrubFill.style.width = pct + '%';
  displayCurrent.textContent = fmt(pos);
}
const offsetSlider  = $('offset-slider');
const offsetDisplay = $('offset-display');
if (offsetSlider && offsetDisplay) {
  offsetSlider.value = state.audioOffsetMs;
  const sign = state.audioOffsetMs > 0 ? '+' : '';
  offsetDisplay.textContent = `${sign}${state.audioOffsetMs} ms`;

  // The display label updates instantly on every tick for live feedback.
  // The expensive state reset + localStorage write is debounced to 100ms
  // so we don't thrash the sync engine while the user is still dragging.
  const applyOffset = debounce((ms) => {
    state.offsetHistory = []; // Reset moving average so new offset takes effect immediately
    try { localStorage.setItem('syncplay_audio_offset', String(ms)); } catch (_) {}
  }, 100);

  offsetSlider.addEventListener('input', () => {
    state.audioOffsetMs = parseInt(offsetSlider.value, 10);
    const sign = state.audioOffsetMs > 0 ? '+' : '';
    offsetDisplay.textContent = `${sign}${state.audioOffsetMs} ms`;
    applyOffset(state.audioOffsetMs);
  });
}

function advanceToNextTrack() {
  setPlayingVisuals(false);
  state.roomIsPlaying = false;
  if (state.isHost && state.playlist && state.currentTrackIndex + 1 < state.playlist.length) {
    const nextIdx = state.currentTrackIndex + 1;
    showToast(`⏭ Playing next track: "${state.playlist[nextIdx].trackName}"`);
    state.socket.emit('select-track', { index: nextIdx, autoPlay: true });
  }
}

audioEngine.onEnded = () => {
  controller.handleActiveEnded(audioEngine, controller.loadGeneration, advanceToNextTrack);
};

iframeAdapter.onEnded = (gen) => {
  controller.handleActiveEnded(iframeAdapter, gen, advanceToNextTrack);
};

btnYtSwitchUpload?.addEventListener('click', () => {
  tabFile?.click();
  clearYouTubeErrorUI();
});

btnYtSkipNext?.addEventListener('click', () => {
  if (state.isHost && state.playlist && state.currentTrackIndex + 1 < state.playlist.length) {
    clearYouTubeErrorUI();
    state.socket?.emit('select-track', { index: state.currentTrackIndex + 1, autoPlay: true });
  }
});





// ─── Host / Guest mode ────────────────────────────────────────────────────────

function applyMode() {
  const isHost = state.isHost;
  loadPanel.classList.toggle('hidden', false); // all users see load panel
  setControlsEnabled(isHost);
  ctrlBadge.className = 'ctrl-badge ' + (isHost ? 'host' : 'guest');
  ctrlBadge.textContent = isHost
    ? '👑 You are the host — controls are yours'
    : '🎧 Listening as guest — host controls playback';
}


// ─── Tabs ─────────────────────────────────────────────────────────────────────

tabYt.addEventListener('click', () => {
  tabYt.classList.add('active');   tabYt.setAttribute('aria-selected','true');
  tabFile.classList.remove('active'); tabFile.setAttribute('aria-selected','false');
  panelYt.classList.remove('hidden');
  panelFile.classList.add('hidden');
});

tabFile.addEventListener('click', () => {
  tabFile.classList.add('active');  tabFile.setAttribute('aria-selected','true');
  tabYt.classList.remove('active'); tabYt.setAttribute('aria-selected','false');
  panelFile.classList.remove('hidden');
  panelYt.classList.add('hidden');
});


// ─── YouTube Download ─────────────────────────────────────────────────────────

btnLoadYt.addEventListener('click', submitYtUrl);
inputYtUrl.addEventListener('keydown', e => { if (e.key === 'Enter') submitYtUrl(); });

function applySearchAvailabilityUI() {
  if (!inputYtUrl) return;
  if (state.searchAvailable === false) {
    inputYtUrl.placeholder = 'Paste a YouTube link (youtube.com / youtu.be)';
    ytSearchResults?.classList.add('hidden');
  } else {
    inputYtUrl.placeholder = 'Search song title (e.g. Zara Sa) or paste YouTube URL';
  }
}

async function submitYtUrl() {
  let url = inputYtUrl.value.trim();
  if (!url) { showErr(ytError, 'Please enter a song title or YouTube link.'); return; }
  clearYouTubeErrorUI();
  ytSearchResults?.classList.add('hidden');

  if (!state.roomId) {
    showErr(ytError, 'Please create or join a room first.');
    return;
  }

  // Normalize URLs that omitted http/https
  if (!/^https?:\/\//i.test(url) && /^(www\.)?(youtube\.com|youtu\.be|music\.youtube\.com|m\.youtube\.com)/i.test(url)) {
    url = 'https://' + url;
  }

  // If input is NOT a direct URL and NOT an 11-char ID, search YouTube (when enabled)
  const isDirect = url.startsWith('http://') || url.startsWith('https://') || /^[a-zA-Z0-9_-]{11}$/.test(url);
  if (!isDirect) {
    if (state.searchAvailable === false) {
      showErr(ytError, 'Search is unavailable without YOUTUBE_API_KEY. Paste a direct YouTube URL or switch to Upload File.', 0);
      ytErrorActions?.classList.remove('hidden');
      btnYtSkipNext?.classList.add('hidden');
      return;
    }

    opProgressWrap.classList.remove('hidden');
    opProgressBar.style.width = '10%';
    opProgressLabel.textContent = `Searching YouTube for "${url}"…`;
    btnLoadYt.disabled = true;

    try {
      const searchRes = await fetch(`/api/search?q=${encodeURIComponent(url)}`);
      if (searchRes.ok) {
        const searchData = await searchRes.json();
        if (searchData.searchAvailable === false) {
          state.searchAvailable = false;
          applySearchAvailabilityUI();
          showErr(ytError, searchData.reason || 'Search requires YOUTUBE_API_KEY. Paste a direct YouTube URL or upload an audio file.', 0);
          ytErrorActions?.classList.remove('hidden');
          btnYtSkipNext?.classList.add('hidden');
          opProgressWrap.classList.add('hidden');
          btnLoadYt.disabled = false;
          return;
        }
        if (searchData.results && searchData.results.length > 0) {
          const topMatch = searchData.results[0];
          url = topMatch.url;
          showToast(`🎵 Found: "${topMatch.title}"`);
        } else {
          showErr(ytError, `No songs found matching "${url}".`);
          opProgressWrap.classList.add('hidden');
          btnLoadYt.disabled = false;
          return;
        }
      }
    } catch (_) {}
  }

  // Show loading state immediately
  opProgressWrap.classList.remove('hidden');
  opProgressBar.style.width = '25%';
  opProgressLabel.textContent = state.playbackMode === 'cloud_safe' ? 'Adding YouTube track…' : 'Connecting to audio stream…';
  btnLoadYt.disabled = true;

  try {
    const endpoint = state.playbackMode === 'cloud_safe' ? `/room/${state.roomId}/youtube` : `/download/${state.roomId}`;
    const res = await fetch(endpoint, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-user-token': getUserToken()
      },
      body: JSON.stringify({
        url,
        userName: state.myName || 'Host',
        userToken: getUserToken()
      })
    });

    let data = null;
    try {
      data = await res.json();
    } catch (_) {
      // Non-JSON response (e.g. 502/504 Bad Gateway from cloud provider or HTML error)
    }

    if (!res.ok) {
      const errMsg = (data && data.error) || (res.status === 404 ? 'Room expired or not found. Please rejoin the room.' : `Server error (${res.status})`);
      showErr(ytError, errMsg);
      opProgressWrap.classList.add('hidden');
      return;
    }

    if (data && data.mode === 'youtube_iframe') {
      opProgressBar.style.width = '100%';
      setTimeout(() => opProgressWrap.classList.add('hidden'), 350);
    }
    // Further progress comes via socket events
  } catch (err) {
    console.error('[Download error]', err);
    if (!navigator.onLine) {
      showErr(ytError, 'You are offline. Please check your internet connection.');
    } else {
      showErr(ytError, err.message || 'Network error. Could not connect to SyncPlay server.');
    }
    opProgressWrap.classList.add('hidden');
  } finally {
    btnLoadYt.disabled = false;
    inputYtUrl.value = '';
    ytSearchResults?.classList.add('hidden');
  }
}

// ─── Instant YouTube Search & Autocomplete ─────────────────────────────────────
let searchDebounceTimer = null;

['input', 'keyup'].forEach(evt => {
  inputYtUrl?.addEventListener(evt, e => {
    if (e.key === 'Enter') return;
    clearTimeout(searchDebounceTimer);
    if (state.searchAvailable === false) {
      ytSearchResults?.classList.add('hidden');
      return;
    }
    const val = (inputYtUrl.value || '').trim();

    // If input looks like a URL or video ID, hide search suggestions
    const looksLikeUrl = val.startsWith('http://') || val.startsWith('https://') || /^(www\.)?(youtube\.com|youtu\.be)/i.test(val) || /^[a-zA-Z0-9_-]{11}$/.test(val);
    if (!val || looksLikeUrl) {
      ytSearchResults?.classList.add('hidden');
      return;
    }

    if (val.length < 2) {
      ytSearchResults?.classList.add('hidden');
      return;
    }

    searchDebounceTimer = setTimeout(async () => {
      try {
        const res = await fetch(`/api/search?q=${encodeURIComponent(val)}`);
        if (!res.ok) return;
        const data = await res.json();
        if (data && data.searchAvailable === false) {
          state.searchAvailable = false;
          applySearchAvailabilityUI();
          return;
        }
        if (!data || !data.results || data.results.length === 0) {
          ytSearchResults?.classList.add('hidden');
          return;
        }
        renderSearchResults(data.results);
      } catch (_) {}
    }, 300);
  });
});

function renderSearchResults(results) {
  if (!ytSearchResults) return;
  ytSearchResults.innerHTML = '';
  results.forEach(item => {
    const row = document.createElement('div');
    row.className = 'search-item';
    row.innerHTML = `
      <img src="${esc(item.thumbnail || '')}" class="search-thumb" alt="" loading="lazy" />
      <div class="search-info">
        <span class="search-title">${esc(item.title || '')}</span>
        <span class="search-dur">${item.duration ? `⏱ ${esc(item.duration)}` : 'YouTube Video'}</span>
      </div>
      <button class="btn-add-search" type="button">+ Queue</button>
    `;

    row.addEventListener('click', () => {
      inputYtUrl.value = item.url;
      ytSearchResults.classList.add('hidden');
      btnLoadYt.click();
    });

    ytSearchResults.appendChild(row);
  });
  ytSearchResults.classList.remove('hidden');
}

// Close search dropdown on outside click
document.addEventListener('click', e => {
  if (ytSearchResults && panelYt && !panelYt.contains(e.target)) {
    ytSearchResults.classList.add('hidden');
  }
});


// ─── File Upload ──────────────────────────────────────────────────────────────

dropZone.addEventListener('dragover', e => { e.preventDefault(); dropZone.classList.add('drag-over'); });
dropZone.addEventListener('dragleave', () => dropZone.classList.remove('drag-over'));
dropZone.addEventListener('drop', e => {
  e.preventDefault(); dropZone.classList.remove('drag-over');
  if (e.dataTransfer.files[0]) uploadFile(e.dataTransfer.files[0]);
});
inputFile.addEventListener('change', () => { if (inputFile.files[0]) uploadFile(inputFile.files[0]); });

function uploadFile(file) {
  const isAudioExt = /\.(mp3|m4a|aac|wav|ogg|opus|flac|webm|mp4|wma)$/i.test(file.name);
  const isAudioMime = !file.type || file.type.startsWith('audio/') || file.type === 'video/mp4';

  if (!isAudioExt && !isAudioMime) {
    showErr(fileError, 'Please select an audio file (MP3, M4A, AAC, WAV, etc).');
    inputFile.value = '';
    return;
  }
  if (file.size > 50 * 1024 * 1024) {
    showErr(fileError, 'File is too large. Max size is 50 MB.');
    inputFile.value = '';
    return;
  }

  fileError.classList.add('hidden');
  opProgressWrap.classList.remove('hidden');
  opProgressBar.style.width = '0%';
  opProgressLabel.textContent = 'Uploading… 0%';

  const fd = new FormData();
  fd.append('audio', file);
  fd.append('userName', state.myName || 'Host');
  fd.append('userToken', getUserToken() || '');

  const queryParams = new URLSearchParams({
    token: getUserToken() || '',
    userName: state.myName || 'Host'
  }).toString();

  const xhr = new XMLHttpRequest();
  xhr.timeout = 300000; // 5 minute timeout for mobile uploads
  xhr.open('POST', `/upload/${state.roomId}?${queryParams}`);
  try {
    xhr.setRequestHeader('x-user-token', encodeURIComponent(getUserToken() || ''));
  } catch (_) {}

  // Keep WebSocket connection active with heartbeats during heavy file upload
  const keepAliveTimer = setInterval(() => {
    if (state.socket && state.socket.connected) {
      state.socket.emit('ping-clock');
    }
  }, 10000);

  const cleanupUpload = () => {
    clearInterval(keepAliveTimer);
    opProgressWrap.classList.add('hidden');
    inputFile.value = '';
  };

  xhr.upload.addEventListener('progress', e => {
    if (e.lengthComputable) {
      const pct = Math.round((e.loaded / e.total) * 100);
      opProgressBar.style.width = pct + '%';
      opProgressLabel.textContent = `Uploading… ${pct}%`;
    }
  });

  xhr.addEventListener('load', () => {
    cleanupUpload();
    if (xhr.status !== 200) {
      try {
        const err = JSON.parse(xhr.responseText || '{}');
        showErr(fileError, err.error || 'Upload failed.');
      } catch (_) {
        showErr(fileError, `Upload failed (HTTP ${xhr.status}).`);
      }
    }
  });

  xhr.addEventListener('error', () => {
    cleanupUpload();
    showErr(fileError, 'Network connection lost during upload. Please try again.');
  });

  xhr.addEventListener('timeout', () => {
    cleanupUpload();
    showErr(fileError, 'Upload timed out. Check your internet connection or try a smaller file.');
  });

  xhr.send(fd);
}


// ─── Render Users & Playlist ──────────────────────────────────────────────────

// Signature used to skip identical re-renders of the user list.
// Socket events fire frequently; without diffing, every heartbeat would rebuild
// all <li> nodes even when nothing visually changed.
let _lastUsersSig = '';

function renderUsers(users) {
  // Build a quick signature to detect changes before touching the DOM
  const myToken = getUserToken();
  const newSig = users.map(u =>
    `${u.id}|${u.name}|${u.isHost}|${u.offline}|${u.userToken === myToken}`
  ).join(',');

  if (newSig === _lastUsersSig) return; // Nothing changed — skip full DOM rebuild
  _lastUsersSig = newSig;

  usersList.innerHTML = '';
  userCount.textContent = users.length;

  users.forEach(u => {
    const li = document.createElement('li');
    li.className = 'user-item' + (u.offline ? ' user-offline' : '');
    const isMe = u.id === state.socket?.id || u.userToken === myToken;

    const canMakeHost = state.isHost && !isMe && !u.isHost && !u.offline;
    const makeHostBtnHtml = canMakeHost ? `<button class="btn-make-host" title="Transfer Host role to ${esc(u.name)}">👑</button>` : '';

    li.innerHTML = `
      <div class="user-avatar">${esc(u.name.slice(0,2).toUpperCase())}</div>
      <span class="user-name">${esc(u.name)}</span>
      ${u.isHost  ? '<span class="user-tag tag-host">Host</span>' : ''}
      ${u.offline ? '<span class="user-tag tag-offline">Reconnecting…</span>' : ''}
      ${isMe      ? '<span class="user-tag tag-you">You</span>'   : ''}
      ${makeHostBtnHtml}
    `;

    if (canMakeHost) {
      const btn = li.querySelector('.btn-make-host');
      if (btn) {
        btn.addEventListener('click', e => {
          e.stopPropagation();
          if (confirm(`Transfer Host role to "${u.name}"?`)) {
            state.socket.emit('make-host', { targetUserToken: u.userToken });
          }
        });
      }
    }

    usersList.appendChild(li);
  });
}

// Signature used to skip identical re-renders of the playlist.
// The playlist rarely changes but socket events (sync-pulse, etc.) can
// indirectly trigger renderPlaylist with the same data — diffing avoids
// unnecessary layout thrash for long queues.
let _lastPlaylistSig = '';

function renderPlaylist(playlist, currentIndex) {
  if (!playlistList || !playlistCount) return;
  state.playlist = playlist || [];
  state.currentTrackIndex = currentIndex;

  // Build a cheap signature: track IDs + current index + host status
  const newSig = `${currentIndex}|${state.isHost}|` + (playlist || []).map(t => t.id).join(',');
  if (newSig === _lastPlaylistSig) return; // Nothing meaningful changed
  _lastPlaylistSig = newSig;

  playlistList.innerHTML = '';
  playlistCount.textContent = playlist ? playlist.length : 0;

  if (!playlist || playlist.length === 0) {
    playlistList.innerHTML = '<li class="playlist-empty">No songs in queue yet</li>';
    return;
  }

  playlist.forEach((track, idx) => {
    const li = document.createElement('li');
    const isCurrent = idx === currentIndex;
    li.className = 'playlist-item' + (isCurrent ? ' active' : '');
    const delBtnHtml = state.isHost ? `<button class="btn-del-track" title="Remove track">✕</button>` : '';
    // lazy loading on thumbnails — defers off-screen image fetches
    const iconHtml = track.thumbnail
      ? `<img src="${esc(track.thumbnail)}" class="playlist-thumb" alt="art" loading="lazy" />`
      : `<div class="playlist-icon">${isCurrent ? '▶' : (idx + 1)}</div>`;
    const isYt = track.sourceType === 'youtube_iframe' || Boolean(track.videoId);
    const sourceBadge = `<span class="playlist-source-badge ${isYt ? 'yt' : 'file'}">${isYt ? 'YT' : 'FILE'}</span>`;

    li.innerHTML = `
      ${iconHtml}
      <div class="playlist-meta">
        <span class="playlist-title">${esc(track.trackName)}</span>
        <span class="playlist-by">Added by ${esc(track.addedBy || 'Someone')}${sourceBadge}</span>
      </div>
      ${delBtnHtml}
    `;

    // Track click
    li.addEventListener('click', e => {
      if (e.target.classList.contains('btn-del-track')) return;
      if (!state.isHost) {
        showToast('🔒 Only the host can switch songs');
        return;
      }
      if (idx === currentIndex) return;
      showToast(`Playing "${track.trackName}"…`);
      state.socket.emit('select-track', { index: idx, autoPlay: true });
    });

    // Delete track click (Host only)
    if (state.isHost) {
      const delBtn = li.querySelector('.btn-del-track');
      if (delBtn) {
        delBtn.addEventListener('click', e => {
          e.stopPropagation();
          state.socket.emit('remove-track', { index: idx });
        });
      }
    }

    playlistList.appendChild(li);
  });
}


// ─── Landing ──────────────────────────────────────────────────────────────────

function sanitizeUserName(name, fallback = 'Guest') {
  if (!name || typeof name !== 'string') return fallback;
  // Remove emojis and non-standard control characters, keep clean readable text
  const clean = name.replace(/[\u{1F300}-\u{1FAFF}]|[\u{1F600}-\u{1F64F}]|[\u{1F680}-\u{1F6FF}]|[\u{2600}-\u{27BF}]/gu, '')
                    .replace(/[^\w\s.-]/g, '')
                    .replace(/\s+/g, ' ')
                    .trim()
                    .slice(0, 20);
  return clean || fallback;
}

btnRecreateRoom?.addEventListener('click', async () => {
  const queueToRestore = [...(state.lastLostRoomPlaylist || [])];
  if (queueToRestore.length === 0) return;
  btnRecreateRoom.classList.add('hidden');
  clearTimeout(landingError._errTimer);
  landingError.classList.add('hidden');

  const name = sanitizeUserName(state.myName || inputCreateName.value, 'Host');
  if (!state.socket || !state.socket.connected) {
    connectSocket();
  }
  await ensureClockSynced();
  state.myName = name;
  state.socket.emit('create-room', { userName: name, userToken: getUserToken() }, async res => {
    if (res.error) { showErr(landingError, res.error); return; }
    enterRoom(res.room, true);
    state.lastLostRoomPlaylist = [];
    for (const track of queueToRestore) {
      if (!track.videoId) continue;
      try {
        await fetch(`/room/${res.room.id}/youtube`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'x-user-token': getUserToken()
          },
          body: JSON.stringify({
            url: track.videoId,
            title: track.trackName,
            userName: name,
            userToken: getUserToken()
          })
        });
      } catch (_) {}
    }
    showToast(`🔁 Restored ${queueToRestore.length} YouTube track(s)`);
  });
});

btnCreate.addEventListener('click', async () => {
  btnRecreateRoom?.classList.add('hidden');
  const name = sanitizeUserName(inputCreateName.value, 'Host');
  inputCreateName.value = name;
  if (!state.socket || !state.socket.connected) {
    connectSocket();
  }
  await ensureClockSynced();
  state.myName = name;
  state.socket.emit('create-room', { userName: name, userToken: getUserToken() }, res => {
    if (res.error) { showErr(landingError, res.error); return; }
    enterRoom(res.room, true);
  });
});

btnJoin.addEventListener('click', async () => {
  btnRecreateRoom?.classList.add('hidden');
  const name = sanitizeUserName(inputJoinName.value, 'Guest');
  inputJoinName.value = name;
  const code = inputRoomCode.value.trim().toUpperCase();
  if (!code) { showErr(landingError, 'Please enter a room code.'); return; }
  if (!state.socket || !state.socket.connected) {
    connectSocket();
  }
  await ensureClockSynced();
  state.myName = name;
  state.socket.emit('join-room', { roomId: code, userName: name, userToken: getUserToken() }, res => {
    if (res.error) { showErr(landingError, res.error); return; }
    enterRoom(res.room, res.isHost ?? false);
  });
});

inputRoomCode.addEventListener('input', e => { e.target.value = e.target.value.toUpperCase().replace(/[^A-Z0-9]/g,''); });
[inputCreateName, inputJoinName].forEach(el => {
  el.addEventListener('input', e => {
    // Strip emojis in real-time
    e.target.value = e.target.value.replace(/[\u{1F300}-\u{1FAFF}]|[\u{1F600}-\u{1F64F}]|[\u{1F680}-\u{1F6FF}]|[\u{2600}-\u{27BF}]/gu, '');
  });
});
[inputCreateName, inputRoomCode, inputJoinName].forEach((el, i) => {
  el.addEventListener('keydown', e => { if (e.key === 'Enter') (i === 0 ? btnCreate : btnJoin).click(); });
});


// ─── Enter Room ───────────────────────────────────────────────────────────────

function enterRoom(roomData, isHost) {
  state.roomId = roomData.id;
  state.isHost = isHost;
  state.roomIsPlaying = roomData.isPlaying || false;
  setPlayingVisuals(state.roomIsPlaying);
  displayRoomId.textContent = roomData.id;

  try {
    sessionStorage.setItem('syncplay_room_id', roomData.id);
    if (state.myName) sessionStorage.setItem('syncplay_user_name', state.myName);
  } catch (_) {}

  showPage('room');
  applyMode();
  renderUsers(roomData.users);
  if (roomData.playlist) {
    renderPlaylist(roomData.playlist, roomData.currentTrackIndex);
  }

  if (roomData.playbackMode) {
    state.playbackMode = roomData.playbackMode;
  }

  loadPanel.classList.remove('hidden');

  const hasTrack = Boolean(roomData.hasTrack || roomData.hasAudio);
  if (hasTrack) {
    const wasPlaying = roomData.isPlaying;
    const joinedAt = roomData.joinedAt || Date.now();      // server epoch when we joined
    const snapshotPos = roomData.position;                  // server's live position at join time
    const idx = roomData.currentTrackIndex !== undefined ? roomData.currentTrackIndex : 0;
    const currentTrack = (roomData.playlist && roomData.playlist[idx]) || null;
    const sourceType = roomData.sourceType || currentTrack?.sourceType || (roomData.videoId || currentTrack?.videoId ? 'youtube_iframe' : 'upload');
    const videoId = roomData.videoId || currentTrack?.videoId || null;
    const trackThumb = roomData.thumbnail || currentTrack?.thumbnail || null;
    const trackKey = `${roomData.id}_${idx}_${sourceType}_${videoId || roomData.trackName}`;
    const audioUrl = roomData.audioUrl || `/audio/${roomData.id}?idx=${idx}&t=${encodeURIComponent(currentTrack?.id || trackKey)}`;

    if (sourceType === 'youtube_iframe' && videoId) {
      // Seamless Silent Reconnection for active YouTube IFrame player
      if (iframeAdapter.currentTrackKey === trackKey && iframeAdapter.isReady && !iframeAdapter.errorBlocked) {
        console.log('[enterRoom] Silent seamless reconnect: YouTube IFrame already active');
        controller.activeType = 'youtube_iframe';
        controller.activeEngine = iframeAdapter;
        iframeAdapter.active = true;
        displayTrack.textContent = roomData.trackName || videoId;
        if (iframeAdapter.duration > 0) displayDuration.textContent = fmt(iframeAdapter.duration);
        playerCard.classList.remove('hidden');
        playerCard.classList.add('is-iframe');
        ytPlayerWrap?.classList.remove('hidden');
        albumArtWrap?.classList.add('hidden');
        controlsBar.classList.remove('hidden');
        setPlayingVisuals(wasPlaying);

        if (wasPlaying) {
          const decodeElapsedSec = (Date.now() + state.clockOffset - joinedAt) / 1000;
          const livePos = Math.max(0, snapshotPos + decodeElapsedSec);
          if (!iframeAdapter.isPlaying || Math.abs(iframeAdapter.getCurrentTime() - livePos) > 0.6) {
            schedulePlay(livePos, Date.now() + state.clockOffset + 150);
          }
        } else if (iframeAdapter.isPlaying) {
          iframeAdapter.pause();
          setPlayingVisuals(false);
        }
        return;
      }

      const initialCuePos = wasPlaying ? Math.max(0, snapshotPos) : Math.max(0, snapshotPos || 0);
      loadYouTubeTrack(videoId, roomData.trackName, initialCuePos, () => {
        if (wasPlaying) {
          const decodeElapsedSec = (Date.now() + state.clockOffset - joinedAt) / 1000;
          const livePos = Math.max(0, snapshotPos + decodeElapsedSec);
          schedulePlay(livePos, Date.now() + state.clockOffset + 250);
        }
      }, trackThumb, trackKey, false);
      return;
    }

    // Seamless Silent Reconnection: if current track buffer is ALREADY active in memory, do not pause or reload
    if (audioEngine.currentTrackKey === trackKey && audioEngine.buffer) {
      console.log('[enterRoom] Silent seamless reconnect: audio buffer active in memory');
      displayTrack.textContent = roomData.trackName || 'Unknown Track';
      displayDuration.textContent = fmt(audioEngine.duration);
      playerCard.classList.remove('hidden');
      controlsBar.classList.remove('hidden');
      setPlayingVisuals(wasPlaying);

      if (wasPlaying) {
        const decodeElapsedSec = (Date.now() + state.clockOffset - joinedAt) / 1000;
        const livePos = Math.max(0, Math.min(audioEngine.duration - 0.1, snapshotPos + decodeElapsedSec));
        const curLocalTime = audioEngine.getCurrentTime();
        const drift = Math.abs(curLocalTime - livePos);

        // Gently realign only if stopped or drifted significantly (> 0.4s)
        if (!audioEngine.isPlaying || drift > 0.4) {
          const livePlayAt = Date.now() + state.clockOffset + 150;
          schedulePlay(livePos, livePlayAt);
          console.log(`[Reconnection Align] local=${curLocalTime.toFixed(2)}s livePos=${livePos.toFixed(2)}s drift=${drift.toFixed(2)}s`);
        } else {
          console.log(`[Reconnection] Micro-drift is only ${drift.toFixed(3)}s, keeping playback undisturbed`);
        }
      } else {
        if (audioEngine.isPlaying) {
          audioEngine.pause();
          setPlayingVisuals(false);
        }
      }
      return;
    }

    loadAudio(audioUrl, roomData.trackName, 0, () => {
      if (wasPlaying) {
        // Recalculate live position: snapshot + time elapsed since join (covers decode delay)
        const decodeElapsedSec = (Date.now() + state.clockOffset - joinedAt) / 1000;
        const livePos = Math.max(0, Math.min(audioEngine.duration - 0.1, snapshotPos + decodeElapsedSec));
        const livePlayAt = Date.now() + state.clockOffset + 200; // 200ms buffer for WebAudio prime
        schedulePlay(livePos, livePlayAt);
        console.log(`[LateJoin] snapshotPos=${snapshotPos.toFixed(2)}s decodeElapsed=${decodeElapsedSec.toFixed(2)}s livePos=${livePos.toFixed(2)}s`);
      }
    }, trackThumb, trackKey);
  } else if (roomData.downloading) {
    hostPrompt.classList.add('hidden');
    opProgressWrap.classList.remove('hidden');
    opProgressLabel.textContent = 'Downloading…';
  } else {
    hostPrompt.classList.remove('hidden');
    if (!isHost) guestWaiting.classList.remove('hidden');
  }
}



// ─── Room header controls ─────────────────────────────────────────────────────

btnCopyId.addEventListener('click', () => {
  navigator.clipboard.writeText(state.roomId).then(() => showToast('✅ Room code copied!'));
});

btnShareRoom?.addEventListener('click', () => {
  if (!state.roomId) return;
  const shareUrl = `${window.location.origin}/?room=${state.roomId}`;
  if (navigator.share) {
    navigator.share({
      title: 'SyncPlay — Listen Together',
      text: `Join my SyncPlay listening room: ${state.roomId}!`,
      url: shareUrl
    }).catch(() => {
      navigator.clipboard.writeText(shareUrl).then(() => showToast('🔗 Room invite link copied!'));
    });
  } else {
    navigator.clipboard.writeText(shareUrl).then(() => showToast('🔗 Room invite link copied!'));
  }
});

btnLeave.addEventListener('click', () => {
  controller.teardownAll();
  if (visualizerAnimFrame) {
    cancelAnimationFrame(visualizerAnimFrame);
    visualizerAnimFrame = null;
  }
  state.iframeUnlockMode = null;
  updateGlobalUnlockBanner();
  clearYouTubeErrorUI();
  clearTimeout(state.sync.playTimeout);
  clearInterval(state.progressInterval);
  clearInterval(state.driftInterval);
  state.sync.active = false;
  if (state.socket) {
    state.socket.emit('leave-room');
  }

  try {
    sessionStorage.removeItem('syncplay_room_id');
    sessionStorage.removeItem('syncplay_user_name');
  } catch (_) {}

  // Reset UI
  playerCard.classList.add('hidden');
  playerCard.classList.remove('is-iframe');
  ytPlayerWrap?.classList.add('hidden');
  albumArtWrap?.classList.remove('hidden');
  artBars?.classList.remove('hidden');
  controlsBar.classList.add('hidden');
  hostPrompt.classList.remove('hidden');
  guestWaiting.classList.add('hidden');
  loadPanel.classList.add('hidden');
  opProgressWrap.classList.add('hidden');
  scrubFill.style.width = '0%';
  displayCurrent.textContent = '0:00';
  displayDuration.textContent = '0:00';
  displayTrack.textContent = '—';
  if (albumArtImg) {
    albumArtImg.src = '';
    albumArtImg.classList.add('hidden');
    albumArtWrap?.classList.remove('has-thumb');
  }
  state.currentThumbnail = null;
  if ('mediaSession' in navigator) {
    navigator.mediaSession.metadata = null;
  }
  usersList.innerHTML = '';
  artBars.classList.remove('playing');
  setPlayingVisuals(false);
  state.roomId = null; state.isHost = false;

  showPage('landing');
  connectSocket(); syncClock();
});


// ─── Init & Gesture Audio Unlocking ──────────────────────────────────────────
const unlockAudio = () => {
  audioEngine.unlock();
};

['touchstart', 'touchend', 'click', 'pointerdown'].forEach(evt => {
  document.addEventListener(evt, unlockAudio, { passive: true });
});

const bannerEl = document.getElementById('audio-unlock-banner');
if (bannerEl) {
  bannerEl.addEventListener('click', e => {
    e.stopPropagation();
    audioEngine.unlock();
    if (controller.activeType === 'youtube_iframe') {
      let catchupPos = null;
      if (state.lastSyncServerTime > 0) {
        const elapsed = Math.max(0, (Date.now() + state.clockOffset - state.lastSyncServerTime) / 1000);
        catchupPos = state.lastSyncTargetPos + elapsed + (state.audioOffsetMs / 1000);
      }
      iframeAdapter.unlockAndCatchUp(catchupPos);
      state.iframeUnlockMode = null;
    }
    updateGlobalUnlockBanner();
  });
}

// ─── Keyboard Shortcuts ─────────────────────────────────────────────────────
window.addEventListener('keydown', e => {
  if (['INPUT', 'TEXTAREA', 'SELECT'].includes(document.activeElement?.tagName)) return;
  if (e.code === 'Space') {
    e.preventDefault();
    if (state.isHost && !btnPlayPause.disabled) btnPlayPause.click();
  } else if (e.code === 'ArrowLeft') {
    e.preventDefault();
    if (state.isHost && !btnSeekBack.disabled) btnSeekBack.click();
  } else if (e.code === 'ArrowRight') {
    e.preventDefault();
    if (state.isHost && !btnSeekFwd.disabled) btnSeekFwd.click();
  } else if (e.code === 'KeyM') {
    e.preventDefault();
    toggleMute();
  } else if (e.code === 'ArrowUp') {
    e.preventDefault();
    const newVol = Math.min(1, (audioEngine.volume || 1) + 0.05);
    if (volumeSlider) { volumeSlider.value = newVol; volumeSlider.dispatchEvent(new Event('input')); }
  } else if (e.code === 'ArrowDown') {
    e.preventDefault();
    const newVol = Math.max(0, (audioEngine.volume || 1) - 0.05);
    if (volumeSlider) { volumeSlider.value = newVol; volumeSlider.dispatchEvent(new Event('input')); }
  }
});

// ─── Dynamic Ambient Aura (Color Extraction) ──────────────────────────────────
function updateAmbientAura(imageElement) {
  if (!imageElement || imageElement.classList.contains('hidden') || !imageElement.src) {
    document.documentElement.style.setProperty('--aura-glow', 'rgba(167, 139, 250, 0.25)');
    return;
  }

  const canvas = document.createElement('canvas');
  canvas.width = 16;
  canvas.height = 16;
  const ctx = canvas.getContext('2d');
  if (!ctx) return;

  const img = new Image();
  img.crossOrigin = 'Anonymous';
  img.onload = () => {
    try {
      ctx.drawImage(img, 0, 0, 16, 16);
      const imgData = ctx.getImageData(0, 0, 16, 16).data;
      let r = 0, g = 0, b = 0, count = 0;

      for (let i = 0; i < imgData.length; i += 4) {
        const red = imgData[i];
        const green = imgData[i + 1];
        const blue = imgData[i + 2];
        const brightness = (red + green + blue) / 3;
        if (brightness > 25 && brightness < 235) {
          r += red;
          g += green;
          b += blue;
          count++;
        }
      }

      if (count > 0) {
        r = Math.round(r / count);
        g = Math.round(g / count);
        b = Math.round(b / count);
        const max = Math.max(r, g, b);
        if (max < 160) {
          const factor = 160 / Math.max(max, 1);
          r = Math.min(255, Math.round(r * factor));
          g = Math.min(255, Math.round(g * factor));
          b = Math.min(255, Math.round(b * factor));
        }
        document.documentElement.style.setProperty('--aura-glow', `rgba(${r}, ${g}, ${b}, 0.38)`);
      }
    } catch (_) {}
  };
  img.src = imageElement.src;
}

// ─── Real-Time Floating Emoji Reactions ───────────────────────────────────────
function spawnFloatingEmoji(emoji) {
  if (!reactionStage) return;
  const el = document.createElement('div');
  el.className = 'floating-emoji';
  el.textContent = emoji;

  const leftPct = 15 + Math.random() * 70;
  const dx1 = (Math.random() - 0.5) * 50;
  const dx2 = (Math.random() - 0.5) * 90;
  const rot1 = (Math.random() - 0.5) * 25;
  const rot2 = (Math.random() - 0.5) * 45;

  el.style.left = `${leftPct}%`;
  el.style.setProperty('--dx1', `${dx1}px`);
  el.style.setProperty('--dx2', `${dx2}px`);
  el.style.setProperty('--rot1', `${rot1}deg`);
  el.style.setProperty('--rot2', `${rot2}deg`);

  reactionStage.appendChild(el);
  setTimeout(() => el.remove(), 2300);
}

reactionBtns.forEach(btn => {
  btn.addEventListener('click', () => {
    const emoji = btn.dataset.emoji;
    if (!emoji || !state.socket) return;
    spawnFloatingEmoji(emoji);
    if (navigator.vibrate) {
      try { navigator.vibrate(15); } catch (_) {}
    }
    state.socket.emit('send-reaction', {
      roomId: state.roomId,
      emoji,
      userName: state.myName
    });
  });
});

// ─── Party QR Code Modal ──────────────────────────────────────────────────────
function renderQrCode(url) {
  if (!qrCanvas) return;
  const ctx = qrCanvas.getContext('2d');
  if (!ctx) return;

  ctx.fillStyle = '#ffffff';
  ctx.fillRect(0, 0, 220, 220);

  const qrImg = new Image();
  qrImg.crossOrigin = 'Anonymous';
  qrImg.onload = () => {
    ctx.drawImage(qrImg, 0, 0, 220, 220);
  };
  qrImg.onerror = () => {
    ctx.fillStyle = '#1e1b4b';
    ctx.fillRect(10, 10, 200, 200);
    ctx.fillStyle = '#ffffff';
    ctx.font = 'bold 16px Outfit, sans-serif';
    ctx.textAlign = 'center';
    ctx.fillText('SCAN INVITE', 110, 90);
    ctx.font = 'bold 24px monospace';
    ctx.fillText(state.roomId || '', 110, 130);
  };
  qrImg.src = `https://api.qrserver.com/v1/create-qr-code/?size=220x220&margin=1&data=${encodeURIComponent(url)}`;
}

btnPartyQr?.addEventListener('click', () => {
  if (!state.roomId) return;
  const shareUrl = `${window.location.origin}/?room=${state.roomId}`;
  if (qrRoomCode) qrRoomCode.textContent = state.roomId;
  renderQrCode(shareUrl);
  qrModal?.classList.remove('hidden');
});

btnCloseQr?.addEventListener('click', () => {
  qrModal?.classList.add('hidden');
});

qrModal?.addEventListener('click', e => {
  if (e.target === qrModal) qrModal.classList.add('hidden');
});

btnQrCopyLink?.addEventListener('click', () => {
  const shareUrl = `${window.location.origin}/?room=${state.roomId}`;
  navigator.clipboard.writeText(shareUrl).then(() => {
    showToast('✅ Invite link copied to clipboard!');
    qrModal?.classList.add('hidden');
  });
});

// ─── Fun Music Persona Generator ──────────────────────────────────────────────
const FUN_PERSONAS = [
  'Neon Panda', 'Cosmic Fox', 'Chill Dolphin', 'Retro Wolf',
  'Star Beats', 'Lunar Echo', 'Groove Tiger', 'Velvet Vibe',
  'Cyber Nomad', 'Velvet Sonic', 'Echo Wave', 'Bass Maverick'
];

function getRandomPersona() {
  return FUN_PERSONAS[Math.floor(Math.random() * FUN_PERSONAS.length)];
}

btnRandCreateName?.addEventListener('click', () => {
  inputCreateName.value = getRandomPersona();
  inputCreateName.focus();
});

btnRandJoinName?.addEventListener('click', () => {
  inputJoinName.value = getRandomPersona();
  inputJoinName.focus();
});

// ─── URL Deep-link invite query handling ──────────────────────────────────────
function checkUrlRoomParam() {
  try {
    const params = new URLSearchParams(window.location.search);
    const roomParam = params.get('room');
    if (roomParam) {
      const clean = roomParam.trim().toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 10);
      if (clean && inputRoomCode) {
        inputRoomCode.value = clean;
        if (inputJoinName && !inputJoinName.value) {
          inputJoinName.value = getRandomPersona();
        }
        if (btnJoinText) {
          btnJoinText.textContent = 'Join Party 🎉';
        }
        showToast(`🎵 Ready to join party "${clean}"!`);
      }
    }
  } catch (_) {}
}

checkUrlRoomParam();
connectSocket();
syncClock();
setInterval(syncClock, 60000); // Background NTP clock re-sync every 60 seconds

// Fix 3c: Visibility change handler for mobile background/foreground transitions
// When the user locks their phone, switches tabs, or goes to another app,
// AudioContext suspends and WebSocket may disconnect. This handler recovers gracefully.
document.addEventListener('visibilitychange', () => {
  if (document.visibilityState === 'visible') {
    console.log('[Visibility] Page became visible — checking state...');

    // Re-unlock AudioContext (iOS/Android suspend it when backgrounded)
    audioEngine.unlock();

    // Re-sync clock immediately (mobile radio state changes can shift timing)
    syncClock().then(() => {
      console.log('[Visibility] Clock re-synced after foreground');
    });

    // Reconnect socket if disconnected
    if (state.socket && !state.socket.connected) {
      console.log('[Visibility] Socket disconnected — reconnecting...');
      state.socket.connect();
    }

    // Restart the progress loop so the host-pulse rate immediately switches
    // from the background cadence (2000ms) to the foreground cadence (500ms).
    // Also resets hostPulseCounter so the first pulse fires on the very next tick.
    if (controller.isReady()) {
      console.log('[Visibility] Restarting progress loop at foreground pulse rate (500ms).');
      startProgressLoop();
    }

    // If we are in a room and playing, check if playback needs realignment
    if (state.roomId && state.roomIsPlaying && controller.isReady()) {
      // Give clock sync a moment to settle, then check drift
      setTimeout(() => {
        if (!controller.activeEngine?.isPlaying && controller.isReady() && state.roomIsPlaying) {
          // Audio stopped while backgrounded — the next sync-pulse will catch us up
          console.log('[Visibility] Playback stopped in background. Waiting for sync-pulse to resume.');
        }
      }, 500);
    }
  } else {
    // Going to background: switch to low-frequency pulse mode automatically
    // (getHostPulseEvery() will return 4 since document.hidden becomes true).
    console.log('[Visibility] Page going to background — host-pulse rate reduced to 2000ms.');
  }
});
