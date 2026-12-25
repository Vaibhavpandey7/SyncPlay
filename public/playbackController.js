/* ═══════════════════════════════════════════════════════════
   SyncPlay — Dual-Engine PlaybackController & IFrameSyncAdapter
   Supports official YouTube IFrame Player API ('youtube_iframe')
   and WebAudioSyncEngine ('upload') with deterministic cleanup.
═══════════════════════════════════════════════════════════ */
(function (root, factory) {
  const api = factory();
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = api;
  }
  if (root) {
    root.SyncPlayPlayback = api;
  }
})(typeof window !== 'undefined' ? window : globalThis, function () {
  'use strict';

  const YT_STATE = {
    UNSTARTED: -1,
    ENDED: 0,
    PLAYING: 1,
    PAUSED: 2,
    BUFFERING: 3,
    CUED: 5
  };

  const DETERMINISTIC_YT_ERRORS = new Set([2, 100, 101, 150]);

  function getYouTubeErrorMessage(code) {
    const num = Number(code);
    switch (num) {
      case 2:
        return 'Invalid YouTube video ID. Check the link and try another song or upload an audio file.';
      case 5:
        return 'Your browser could not play this YouTube video (Error 5). Try reloading, picking another video, or uploading an audio file.';
      case 100:
        return 'This YouTube video is unavailable or private (Error 100). Please choose another track or upload an audio file.';
      case 101:
      case 150:
        return `Embedded playback is disabled by this video's owner (Error ${num}). Choose a different upload/cover on YouTube or upload an audio file.`;
      default:
        return `YouTube playback error (${num || 'unknown'}). Please choose another video or upload an audio file.`;
    }
  }

  let youtubeApiPromise = null;

  function defaultLoadYouTubeApi() {
    if (typeof window === 'undefined' || typeof document === 'undefined') {
      return Promise.reject(new Error('YouTube IFrame API requires a browser environment.'));
    }
    if (window.YT && typeof window.YT.Player === 'function') {
      return Promise.resolve(window.YT);
    }
    if (youtubeApiPromise) {
      return youtubeApiPromise;
    }

    youtubeApiPromise = new Promise((resolve, reject) => {
      const prevReady = window.onYouTubeIframeAPIReady;
      const timeoutId = setTimeout(() => {
        youtubeApiPromise = null;
        reject(new Error('Timed out loading YouTube IFrame Player API.'));
      }, 15000);

      window.onYouTubeIframeAPIReady = () => {
        clearTimeout(timeoutId);
        if (typeof prevReady === 'function') {
          try { prevReady(); } catch (_) {}
        }
        resolve(window.YT);
      };

      const existing = document.querySelector('script[src="https://www.youtube.com/iframe_api"]');
      if (!existing) {
        const tag = document.createElement('script');
        tag.src = 'https://www.youtube.com/iframe_api';
        tag.async = true;
        tag.onerror = () => {
          clearTimeout(timeoutId);
          youtubeApiPromise = null;
          reject(new Error('Failed to load YouTube IFrame Player API script.'));
        };
        document.head.appendChild(tag);
      }
    });

    return youtubeApiPromise;
  }

  function pickDiscreteRate(smoothedDriftMs, availableRates) {
    if (!Array.isArray(availableRates) || availableRates.length === 0) return null;
    const valid = availableRates.filter(r => typeof r === 'number' && Number.isFinite(r));
    if (smoothedDriftMs < 0) {
      // Behind target: pick fastest allowed rate <= 1.25 (prefer 1.25)
      const faster = valid.filter(r => r > 1 && r <= 1.25).sort((a, b) => a - b);
      return faster.length > 0 ? faster[faster.length - 1] : null;
    }
    if (smoothedDriftMs > 0) {
      // Ahead of target: pick slowest allowed rate >= 0.75 (prefer 0.75)
      const slower = valid.filter(r => r < 1 && r >= 0.75).sort((a, b) => a - b);
      return slower.length > 0 ? slower[0] : null;
    }
    return null;
  }

  class IFrameSyncAdapter {
    constructor(options = {}) {
      this.containerId = options.containerId || 'yt-player-host';
      this.loadApiFn = options.loadApiFn || defaultLoadYouTubeApi;
      this.playerFactory = options.playerFactory || null;
      this.nowFn = options.nowFn || (() => Date.now());
      this.setTimeoutFn = options.setTimeoutFn || ((fn, ms) => setTimeout(fn, ms));
      this.clearTimeoutFn = options.clearTimeoutFn || (id => clearTimeout(id));
      this.logger = options.logger || console;

      this.isRoomPlaying = options.isRoomPlaying || (() => true);
      this.onEnded = options.onEnded || null;
      this.onError = options.onError || null;
      this.onDuration = options.onDuration || null;
      this.onAutoplayBlocked = options.onAutoplayBlocked || null;
      this.onAutoplayRecovered = options.onAutoplayRecovered || null;

      this.player = null;
      this.playerReadyPromise = null;
      this.isReady = false;
      this.active = false;
      this.isPlaying = false;
      this.isBuffering = false;
      this.playRequested = false;
      this.lastPlayRequestAt = 0;
      this.pendingSeekTarget = null;
      this.lastSeekIssuedAt = 0;
      this.currentVideoId = null;
      this.currentTrackKey = null;
      this.duration = 0;
      this.lastKnownPosition = 0;
      this.volume = typeof options.initialVolume === 'number'
        ? Math.max(0, Math.min(1, options.initialVolume))
        : 1.0;

      this.playTimeout = null;
      this.rateResetTimer = null;
      this.autoplayCheckTimer = null;
      this.pendingPlay = null;
      this.endedFired = false;
      this.errorBlocked = false;
      this.lastErrorCode = null;
      this.autoplayMuted = false;
      this.gestureUnlocked = false;
      this.lastRateChangeTime = 0;
      this.lastHardSeekTime = 0;
      this.currentRate = 1;
      this.activeGeneration = 0;
    }

    async ensurePlayer() {
      if (this.player && this.isReady) {
        return this.player;
      }
      if (this.playerReadyPromise) {
        return this.playerReadyPromise;
      }

      this.playerReadyPromise = (async () => {
        const YT = this.playerFactory ? null : await this.loadApiFn();
        const origin = (typeof window !== 'undefined' && window.location && window.location.origin)
          ? window.location.origin
          : undefined;

        const playerConfig = {
          width: '100%',
          height: '100%',
          playerVars: {
            enablejsapi: 1,
            controls: 0,
            disablekb: 1,
            rel: 0,
            modestbranding: 1,
            playsinline: 1,
            ...(origin && /^https?:\/\//i.test(origin) ? { origin } : {})
          },
          events: {}
        };

        return await new Promise((resolve, reject) => {
          let settled = false;
          const finish = (err, player) => {
            if (settled) return;
            settled = true;
            if (err) {
              this.playerReadyPromise = null;
              reject(err);
            } else {
              this.isReady = true;
              resolve(player);
            }
          };

          playerConfig.events.onReady = event => {
            const p = event?.target || this.player;
            this.player = p;
            try {
              p.setVolume(Math.round(this.volume * 100));
            } catch (_) {}
            this._refreshDuration();
            finish(null, p);
          };

          playerConfig.events.onStateChange = event => {
            this.handlePlayerStateChange(event?.data);
          };

          playerConfig.events.onError = event => {
            this.handlePlayerError(event?.data);
          };

          try {
            if (this.playerFactory) {
              this.player = this.playerFactory(this.containerId, playerConfig);
            } else {
              this.player = new YT.Player(this.containerId, playerConfig);
            }
          } catch (err) {
            finish(err);
          }
        });
      })();

      return this.playerReadyPromise;
    }

    _clearTimers() {
      if (this.playTimeout !== null) {
        this.clearTimeoutFn(this.playTimeout);
        this.playTimeout = null;
      }
      if (this.rateResetTimer !== null) {
        this.clearTimeoutFn(this.rateResetTimer);
        this.rateResetTimer = null;
      }
      if (this.autoplayCheckTimer !== null) {
        this.clearTimeoutFn(this.autoplayCheckTimer);
        this.autoplayCheckTimer = null;
      }
    }

    _refreshDuration() {
      if (!this.player || typeof this.player.getDuration !== 'function') return this.duration;
      try {
        const d = this.player.getDuration();
        if (typeof d === 'number' && Number.isFinite(d) && d > 0) {
          this.duration = d;
          if (typeof this.onDuration === 'function') {
            this.onDuration(d);
          }
        }
      } catch (_) {}
      return this.duration;
    }

    async loadTrack(videoId, trackKey = null, { autoPlay = false, startPos = 0, generation = null } = {}) {
      const key = trackKey || `yt_${videoId}`;
      const sameTrack = this.currentTrackKey === key && this.currentVideoId === videoId && this.isReady && this.player && !this.errorBlocked;

      this.active = true;
      if (generation !== null) {
        this.activeGeneration = generation;
      }

      if (sameTrack) {
        this._refreshDuration();
        return this.duration;
      }

      this._clearTimers();
      this.pendingPlay = null;
      this.endedFired = false;
      this.errorBlocked = false;
      this.lastErrorCode = null;
      this.isPlaying = false;
      this.isBuffering = false;
      this.playRequested = false;
      this.pendingSeekTarget = null;
      this.lastSeekIssuedAt = 0;
      this.currentVideoId = videoId;
      this.currentTrackKey = key;
      this.lastKnownPosition = Math.max(0, startPos || 0);
      this.duration = 0;

      const player = await this.ensurePlayer();
      if (!this.active || (generation !== null && generation !== this.activeGeneration)) {
        return this.duration;
      }

      try {
        player.setVolume(Math.round(this.volume * 100));
        if (!this.autoplayMuted && typeof player.unMute === 'function') {
          player.unMute();
        }
      } catch (_) {}

      // Always cue first so playback waits for scheduled playAt instead of racing ahead
      if (typeof player.cueVideoById === 'function') {
        player.cueVideoById({ videoId, startSeconds: this.lastKnownPosition });
      } else if (autoPlay && typeof player.loadVideoById === 'function') {
        player.loadVideoById({ videoId, startSeconds: this.lastKnownPosition });
      }

      this._refreshDuration();

      if (this.pendingPlay && !this.errorBlocked) {
        const p = this.pendingPlay;
        this.pendingPlay = null;
        this.playAt(p.position, p.playAtServerTime, p.clockOffset);
      }

      return this.duration;
    }

    playAt(position, playAtServerTime, clockOffset = 0) {
      if (this.errorBlocked || !this.active) return;

      if (this.playTimeout !== null) {
        this.clearTimeoutFn(this.playTimeout);
        this.playTimeout = null;
      }
      if (this.autoplayCheckTimer !== null) {
        this.clearTimeoutFn(this.autoplayCheckTimer);
        this.autoplayCheckTimer = null;
      }

      const safePos = Math.max(0, Number.isFinite(position) ? position : 0);

      if (!this.isReady || !this.player) {
        this.pendingPlay = { position: safePos, playAtServerTime, clockOffset };
        return;
      }

      const localPlayAt = playAtServerTime - clockOffset;
      const delayMs = localPlayAt - this.nowFn();

      if (delayMs > 30) {
        this.lastKnownPosition = safePos;
        this.playRequested = true;
        this.lastPlayRequestAt = this.nowFn();
        this.playTimeout = this.setTimeoutFn(() => {
          this.playTimeout = null;
          this._executePlay(safePos);
        }, delayMs);
      } else {
        const compensated = safePos + Math.abs(delayMs) / 1000;
        this._executePlay(compensated);
      }
    }

    _executePlay(startPos) {
      if (!this.active || !this.player || this.errorBlocked) return;
      const clampedPos = (this.duration > 0)
        ? Math.max(0, Math.min(this.duration, startPos))
        : Math.max(0, startPos);

      this.endedFired = false;
      this.lastKnownPosition = clampedPos;
      this.playRequested = true;
      this.lastPlayRequestAt = this.nowFn();
      this.pendingSeekTarget = clampedPos;
      this.lastSeekIssuedAt = this.nowFn();

      try {
        if (clampedPos > 0.25 && typeof this.player.seekTo === 'function') {
          this.player.seekTo(clampedPos, true);
        }
        if (typeof this.player.playVideo === 'function') {
          this.player.playVideo();
        }
        if (typeof this.player.getPlayerState === 'function') {
          this.isPlaying = this.player.getPlayerState() === YT_STATE.PLAYING;
        }
      } catch (_) {}

      if (this.autoplayCheckTimer !== null) {
        this.clearTimeoutFn(this.autoplayCheckTimer);
      }
      this.autoplayCheckTimer = this.setTimeoutFn(() => {
        this.autoplayCheckTimer = null;
        this._checkAutoplayBlocked();
      }, 800);
    }

    _checkAutoplayBlocked() {
      if (!this.active || !this.player || this.errorBlocked || !this.isRoomPlaying()) {
        return;
      }
      let pState = YT_STATE.UNSTARTED;
      try {
        if (typeof this.player.getPlayerState === 'function') {
          pState = this.player.getPlayerState();
        }
      } catch (_) {}

      const blocked = pState === YT_STATE.UNSTARTED || pState === YT_STATE.CUED || pState === YT_STATE.PAUSED;
      if (!blocked) {
        if (!this.autoplayMuted && typeof this.onAutoplayRecovered === 'function') {
          this.onAutoplayRecovered();
        }
        return;
      }

      if (!this.autoplayMuted) {
        // Step 1: Fallback to muted autoplay so frames stay synced on iOS/Android
        this.autoplayMuted = true;
        try {
          if (typeof this.player.mute === 'function') this.player.mute();
          if (typeof this.player.playVideo === 'function') this.player.playVideo();
        } catch (_) {}
        if (typeof this.onAutoplayBlocked === 'function') {
          this.onAutoplayBlocked({ mode: 'muted', state: pState });
        }
      } else {
        // Step 2: Even muted autoplay was blocked (e.g. Low Power Mode)
        if (typeof this.onAutoplayBlocked === 'function') {
          this.onAutoplayBlocked({ mode: 'blocked', state: pState });
        }
      }
    }

    unlockAndCatchUp(targetPos = null) {
      this.gestureUnlocked = true;
      this.autoplayMuted = false;
      if (!this.player) return;

      try {
        if (typeof this.player.unMute === 'function') this.player.unMute();
        if (typeof this.player.setVolume === 'function') {
          this.player.setVolume(Math.round(this.volume * 100));
        }
        if (typeof targetPos === 'number' && Number.isFinite(targetPos)) {
          const cur = this.getCurrentTime();
          if (Math.abs(cur - targetPos) > 0.35 && typeof this.player.seekTo === 'function') {
            const clamped = Math.max(0, targetPos);
            this.player.seekTo(clamped, true);
            this.lastKnownPosition = clamped;
            this.pendingSeekTarget = clamped;
            this.lastSeekIssuedAt = this.nowFn();
          }
        }
        if (this.isRoomPlaying() && !this.errorBlocked && typeof this.player.playVideo === 'function') {
          this.playRequested = true;
          this.lastPlayRequestAt = this.nowFn();
          this.player.playVideo();
        }
      } catch (_) {}

      if (typeof this.onAutoplayRecovered === 'function') {
        this.onAutoplayRecovered();
      }
    }

    pause(position = null) {
      this._clearTimers();
      this.pendingPlay = null;
      this.isPlaying = false;
      this.isBuffering = false;
      this.playRequested = false;
      this.pendingSeekTarget = null;
      this.resetRate();

      if (typeof position === 'number' && Number.isFinite(position)) {
        this.lastKnownPosition = Math.max(0, position);
      } else {
        this.lastKnownPosition = this.getCurrentTime();
      }

      if (!this.player) return;
      try {
        if (typeof this.player.pauseVideo === 'function') {
          this.player.pauseVideo();
        }
        if (typeof position === 'number' && Number.isFinite(position) && typeof this.player.seekTo === 'function') {
          this.player.seekTo(this.lastKnownPosition, true);
        }
      } catch (_) {}
    }

    stop() {
      this._clearTimers();
      this.active = false;
      this.isPlaying = false;
      this.isBuffering = false;
      this.playRequested = false;
      this.pendingSeekTarget = null;
      this.pendingPlay = null;
      this.endedFired = true; // Suppress any late ENDED event from the outgoing track
      this.resetRate();

      if (!this.player) return;
      try {
        if (typeof this.player.pauseVideo === 'function') this.player.pauseVideo();
        if (typeof this.player.mute === 'function') this.player.mute();
      } catch (_) {}
    }

    setVolume(vol) {
      this.volume = Math.max(0, Math.min(1, vol));
      if (!this.player) return;
      try {
        if (typeof this.player.setVolume === 'function') {
          this.player.setVolume(Math.round(this.volume * 100));
        }
        if (this.volume > 0 && !this.autoplayMuted && typeof this.player.unMute === 'function') {
          this.player.unMute();
        }
      } catch (_) {}
    }

    mute() {
      if (!this.player) return;
      try {
        if (typeof this.player.mute === 'function') this.player.mute();
      } catch (_) {}
    }

    unmute() {
      this.autoplayMuted = false;
      if (!this.player) return;
      try {
        if (typeof this.player.unMute === 'function') this.player.unMute();
      } catch (_) {}
    }

    resetRate() {
      if (this.rateResetTimer !== null) {
        this.clearTimeoutFn(this.rateResetTimer);
        this.rateResetTimer = null;
      }
      if (!this.player || typeof this.player.setPlaybackRate !== 'function') {
        this.currentRate = 1;
        return;
      }
      if (this.currentRate !== 1) {
        try {
          this.player.setPlaybackRate(1);
        } catch (_) {}
        this.currentRate = 1;
      }
    }

    handleDrift(smoothedDriftMs, targetPos, nowMs = this.nowFn()) {
      if (!this.active || !this.isReady || !this.player || this.errorBlocked) {
        return { action: 'ignored' };
      }

      if (this.isBuffering || (this.lastSeekIssuedAt > 0 && (nowMs - this.lastSeekIssuedAt) < 1200)) {
        return { action: 'buffering', driftMs: smoothedDriftMs };
      }

      const absDrift = Math.abs(smoothedDriftMs);

      // Zone 0: Deadband (<= 350ms)
      if (absDrift <= 350) {
        this.resetRate();
        return { action: 'deadband', rate: 1, driftMs: smoothedDriftMs };
      }

      // Zone 1: Discrete playback rate correction (350ms < |drift| <= 1800ms)
      if (absDrift <= 1800) {
        const availableRates = (typeof this.player.getAvailablePlaybackRates === 'function')
          ? this.player.getAvailablePlaybackRates()
          : [];
        const chosenRate = pickDiscreteRate(smoothedDriftMs, availableRates);
        const rateCooldownElapsed = (nowMs - this.lastRateChangeTime) >= 1500;

        if (chosenRate !== null && rateCooldownElapsed && typeof this.player.setPlaybackRate === 'function') {
          try {
            this.player.setPlaybackRate(chosenRate);
            this.currentRate = chosenRate;
            this.lastRateChangeTime = nowMs;
          } catch (_) {
            return { action: 'rate_failed', driftMs: smoothedDriftMs };
          }

          if (this.rateResetTimer !== null) {
            this.clearTimeoutFn(this.rateResetTimer);
          }
          const delta = Math.abs(chosenRate - 1);
          const resetMs = Math.min(1500, Math.max(250, Math.round(absDrift / delta)));
          this.rateResetTimer = this.setTimeoutFn(() => {
            this.rateResetTimer = null;
            this.resetRate();
          }, resetMs);

          return { action: 'rate_nudge', rate: chosenRate, resetMs, driftMs: smoothedDriftMs };
        }

        // Fall through to Zone 2 seek only when discrete rate is unavailable
        if (chosenRate !== null) {
          return { action: 'rate_cooldown', rate: this.currentRate, driftMs: smoothedDriftMs };
        }
      }

      // Zone 2: Hard seek fallback (> 1800ms or no discrete rate available)
      if (nowMs - this.lastHardSeekTime < 2500) {
        return { action: 'seek_cooldown', driftMs: smoothedDriftMs };
      }

      const clampedTarget = (this.duration > 0)
        ? Math.max(0, Math.min(this.duration, targetPos))
        : Math.max(0, targetPos);

      this.resetRate();
      try {
        if (typeof this.player.seekTo === 'function') {
          this.player.seekTo(clampedTarget, true);
        }
      } catch (_) {}
      this.lastHardSeekTime = nowMs;
      this.lastSeekIssuedAt = nowMs;
      this.lastKnownPosition = clampedTarget;
      return { action: 'seek', targetPos: clampedTarget, driftMs: smoothedDriftMs };
    }

    getCurrentTime() {
      if (!this.player || typeof this.player.getCurrentTime !== 'function') {
        return this.lastKnownPosition;
      }
      if (this.isBuffering) {
        return this.lastKnownPosition;
      }
      try {
        if (typeof this.player.getPlayerState === 'function') {
          const pState = this.player.getPlayerState();
          if (pState === YT_STATE.BUFFERING || pState === YT_STATE.UNSTARTED) {
            return this.lastKnownPosition;
          }
        }
        const cur = this.player.getCurrentTime();
        if (typeof cur === 'number' && Number.isFinite(cur) && cur >= 0) {
          // Ignore transient 0 readings while YouTube is still settling after a seek
          if (cur === 0 && this.lastKnownPosition > 1 && (this.nowFn() - this.lastSeekIssuedAt) < 1500) {
            return this.lastKnownPosition;
          }
          this.lastKnownPosition = this.duration > 0 ? Math.min(this.duration, cur) : cur;
        }
      } catch (_) {}
      return this.lastKnownPosition;
    }

    getHardwareLatency() {
      return 0;
    }

    handlePlayerStateChange(playerState) {
      if (!this.active) return;

      this._refreshDuration();

      if (playerState === YT_STATE.PLAYING) {
        this.isPlaying = true;
        this.isBuffering = false;
        if (this.autoplayCheckTimer !== null) {
          this.clearTimeoutFn(this.autoplayCheckTimer);
          this.autoplayCheckTimer = null;
        }
        // Apply deferred seek once playback actually starts if YouTube dropped the pre-play seek
        if (this.pendingSeekTarget !== null && typeof this.player?.seekTo === 'function') {
          const target = this.pendingSeekTarget;
          this.pendingSeekTarget = null;
          let actual = 0;
          try { actual = this.player.getCurrentTime() || 0; } catch (_) {}
          if (Math.abs(actual - target) > 0.8) {
            try { this.player.seekTo(target, true); } catch (_) {}
            this.lastKnownPosition = target;
            this.lastSeekIssuedAt = this.nowFn();
          }
        }
        if (!this.autoplayMuted && typeof this.onAutoplayRecovered === 'function') {
          this.onAutoplayRecovered();
        }
        return;
      }

      if (playerState === YT_STATE.BUFFERING) {
        this.isBuffering = true;
        return;
      }

      if (playerState === YT_STATE.PAUSED || playerState === YT_STATE.CUED || playerState === YT_STATE.UNSTARTED) {
        this.isPlaying = false;
        this.isBuffering = false;
        return;
      }

      if (playerState === YT_STATE.ENDED) {
        if (this.endedFired || this.errorBlocked) return;
        this.endedFired = true;
        this.isPlaying = false;
        this.isBuffering = false;
        this.playRequested = false;
        this.resetRate();
        if (typeof this.onEnded === 'function') {
          this.onEnded(this.activeGeneration);
        }
      }
    }

    handlePlayerError(errorCode) {
      if (!this.active) return;
      const code = Number(errorCode);
      const message = getYouTubeErrorMessage(code);
      this._clearTimers();
      this.pendingPlay = null;
      this.errorBlocked = true;
      this.lastErrorCode = code;
      this.isPlaying = false;
      this.resetRate();

      if (this.player && typeof this.player.pauseVideo === 'function') {
        try { this.player.pauseVideo(); } catch (_) {}
      }

      if (typeof this.onError === 'function') {
        this.onError({
          code,
          message,
          deterministic: DETERMINISTIC_YT_ERRORS.has(code),
          videoId: this.currentVideoId
        });
      }
    }
  }

  class PlaybackController {
    constructor({ audioEngine, iframeAdapter, onSwitchToUpload = null, onSwitchToIframe = null } = {}) {
      this.audioEngine = audioEngine;
      this.iframeAdapter = iframeAdapter;
      this.onSwitchToUpload = onSwitchToUpload;
      this.onSwitchToIframe = onSwitchToIframe;

      this.activeType = null;
      this.activeEngine = null;
      this.loadGeneration = 0;
    }

    switchEngine(sourceType) {
      const targetType = sourceType === 'youtube_iframe' ? 'youtube_iframe' : 'upload';
      this.loadGeneration++;
      const gen = this.loadGeneration;

      if (targetType === 'youtube_iframe') {
        // Explicit teardown of outgoing WebAudio engine
        if (this.audioEngine) {
          this.audioEngine.pendingPlay = null;
          if (typeof this.audioEngine.stop === 'function') {
            this.audioEngine.stop();
          }
        }
        if (this.iframeAdapter) {
          this.iframeAdapter.active = true;
          this.iframeAdapter.activeGeneration = gen;
        }
        this.activeType = 'youtube_iframe';
        this.activeEngine = this.iframeAdapter;
        if (typeof this.onSwitchToIframe === 'function') {
          this.onSwitchToIframe();
        }
      } else {
        // Explicit teardown of outgoing YouTube IFrame adapter
        if (this.iframeAdapter && typeof this.iframeAdapter.stop === 'function') {
          this.iframeAdapter.stop();
        }
        if (this.audioEngine) {
          this.audioEngine.pendingPlay = null;
        }
        this.activeType = 'upload';
        this.activeEngine = this.audioEngine;
        if (typeof this.onSwitchToUpload === 'function') {
          this.onSwitchToUpload();
        }
      }

      return gen;
    }

    isReady() {
      if (!this.activeEngine) return false;
      if (this.activeType === 'youtube_iframe') {
        return Boolean(this.activeEngine.isReady && !this.activeEngine.errorBlocked);
      }
      return Boolean(this.activeEngine.buffer && this.activeEngine.duration);
    }

    getCurrentTime() {
      if (!this.activeEngine || typeof this.activeEngine.getCurrentTime !== 'function') return 0;
      return this.activeEngine.getCurrentTime();
    }

    getDuration() {
      if (!this.activeEngine) return 0;
      return this.activeEngine.duration || 0;
    }

    playAt(position, playAtServerTime, clockOffset = 0) {
      if (!this.activeEngine || typeof this.activeEngine.playAt !== 'function') return;
      this.activeEngine.playAt(position, playAtServerTime, clockOffset);
    }

    pause(position = null) {
      if (!this.activeEngine || typeof this.activeEngine.pause !== 'function') return;
      this.activeEngine.pause(position);
    }

    setVolume(vol) {
      if (this.audioEngine && typeof this.audioEngine.setVolume === 'function') {
        this.audioEngine.setVolume(vol);
      }
      if (this.iframeAdapter && typeof this.iframeAdapter.setVolume === 'function') {
        this.iframeAdapter.setVolume(vol);
      }
    }

    handleActiveEnded(sourceEngine, gen, callback) {
      if (sourceEngine !== this.activeEngine) return false;
      if (gen !== this.loadGeneration) return false;
      if (typeof callback === 'function') callback();
      return true;
    }

    handleSyncPulse(payload, handler) {
      if (!this.activeEngine || !this.isReady()) return false;
      if (typeof handler === 'function') {
        handler(this.activeType, this.activeEngine, payload);
      }
      return true;
    }

    teardownAll() {
      this.loadGeneration++;
      if (this.audioEngine) {
        this.audioEngine.pendingPlay = null;
        if (typeof this.audioEngine.stop === 'function') {
          this.audioEngine.stop();
        }
      }
      if (this.iframeAdapter && typeof this.iframeAdapter.stop === 'function') {
        this.iframeAdapter.stop();
      }
      this.activeType = null;
      this.activeEngine = null;
    }
  }

  return {
    YT_STATE,
    getYouTubeErrorMessage,
    pickDiscreteRate,
    IFrameSyncAdapter,
    PlaybackController
  };
});
