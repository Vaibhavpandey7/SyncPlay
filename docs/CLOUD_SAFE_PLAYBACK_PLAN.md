# SyncPlay — Cloud-Safe Playback Design & Implementation Plan

> **Scope:** Satisfies **R2** (compliant, cloud-safe playback design using the official YouTube IFrame Player API and user uploads suited to Render's deployment) and **R3** (strict compliance boundaries) from `ORIGINAL_REQUEST.md` and `SPEC.md` §4.4.
>
> **Status:** Design & Implementation Plan (grounded in current `render.yaml`, `Dockerfile`, `package.json`, `server.js`, `public/index.html`, and `public/app.js`).

---

## 1. Compliance & Architecture (R2 + R3)

### 1.1 Why Server-Side YouTube Fetching Fails on Cloud Platforms
In SyncPlay's current architecture, `POST /download/:roomId` in `server.js` invokes `yt-dlp` (and a `loader.to` HTTP fallback) on the Render container to download YouTube audio into `cache/` and stream it from `GET /audio/:roomId` into the browser's `WebAudioSyncEngine`. On cloud/datacenter infrastructure such as Render's Oregon free-tier (`render.yaml`), server-side YouTube extraction routinely encounters `HTTP Error 403: Forbidden`, PO Token enforcement, and bot-detection challenges tied to datacenter IP ranges.

### 1.2 Compliant Dual-Engine Target Architecture
To provide reliable, terms-compliant playback in cloud deployments without bypassing any platform controls, SyncPlay separates playback into **two official, client-safe paths**:

| Track Source | `sourceType` | Media Delivery Path | Client Playback Engine | Server Responsibility |
| :--- | :--- | :--- | :--- | :--- |
| **YouTube URL / Search** | `'youtube_iframe'` | Direct browser-to-YouTube via **Official YouTube IFrame Player API** (`https://www.youtube.com/iframe_api`) | `IFrameSyncAdapter` wrapping `YT.Player` | Room state, `videoId`, oEmbed/Data API v3 metadata, NTP sync pulses (`play`, `pause`, `seek`, `sync-pulse`) |
| **User Audio Upload** | `'upload'` | `POST /upload/:roomId` (Multer, max 50 MB) → optional `ffmpeg` 96k MP3 optimization (`compressAudioIfLarge`) → `GET /audio/:roomId` (`206` Range / `ETag`) | Existing `WebAudioSyncEngine` (`AudioContext`, `AudioBufferSourceNode`, `CacheStorage` `syncplay-audio-v1`) | Ephemeral storage in `uploads/`, range streaming, cleanup, NTP sync pulses |

### 1.3 R3 Compliance Boundaries (Hard Invariants)
- **Zero server-side YouTube stream fetching or proxying:** The Node.js server (`server.js`) never fetches, decodes, stores, or relays YouTube audio/video media bytes for `'youtube_iframe'` tracks.
- **Zero DRM, anti-bot, CAPTCHA, or IP-block circumvention:** No PO-token generators, residential/rotating proxy routing, user-agent spoofing against media CDNs, header forgery, or third-party scraper/converter APIs are used in cloud-safe playback.
- **Zero access-control bypasses:** If a YouTube video disables embedding (`onError` codes `101` / `150`), is private/removed (`100`), or is region-restricted, SyncPlay respects YouTube's restriction and prompts users to pick another embeddable video or upload an audio file.
- **Coexistence / Migration Flag:** A configuration flag `PLAYBACK_MODE` (`'cloud_safe'` | `'hybrid'` | `'legacy'`, defaulting to `'cloud_safe'` on Render) allows clean rollout without breaking existing room creation, joining, NTP clock sync, Multer uploads, or `node server.js` startup.

---

## 2. Unified Room & Playlist State

### 2.1 Track Schema (`room.playlist[]`)
Replace the file-centric track shape in `server.js` (`makeRoom` / `addTrackToRoom`, currently `{ id, trackName, audioFile, addedBy, thumbnail }`) with a discriminated union schema supporting mixed playlists:

```js
// Unified track entry in room.playlist
{
  id: 'tr_k9x2ab',                  // Unique track ID
  sourceType: 'youtube_iframe',     // 'youtube_iframe' | 'upload'
  videoId: 'dQw4w9WgXcQ',           // Required when sourceType === 'youtube_iframe', else null
  audioFile: null,                  // Server disk path (uploads/...) when sourceType === 'upload', else null
  trackName: 'Track Title',         // Resolved via YouTube oEmbed / Data API v3 or uploaded filename
  thumbnail: 'https://i.ytimg.com/vi/dQw4w9WgXcQ/mqdefault.jpg', // Optional artwork URL
  addedBy: 'Host'                   // Sanitized display name
}
```

### 2.2 Room State & Public Snapshot (`publicRoom(room)`)
Extend the room object in `server.js` so server state and reconnection snapshots carry `sourceType` and `videoId` explicitly:

```js
// Room-level active track fields
room.sourceType = track.sourceType; // 'youtube_iframe' | 'upload' | null
room.videoId = track.videoId;       // 11-char YouTube ID | null
room.audioFile = track.audioFile;   // Local file path | null
room.trackName = track.trackName;
room.thumbnail = track.thumbnail;
```

`publicRoom(room)` (returned on `create-room` and `join-room` callbacks) and `track-loaded` events include:
- `sourceType`: `'youtube_iframe' | 'upload' | null`
- `videoId`: `string | null`
- `audioUrl`: `getAudioUrl(roomId, room)` when `sourceType === 'upload'`, else `null`
- `hasTrack` (and backwards-compatible `hasAudio: !!(room.audioFile || room.videoId)`)
- `playlist`: sanitized public track list (omitting internal server filesystem paths `audioFile`, exposing `{ id, sourceType, videoId, trackName, thumbnail, addedBy }`)
- `currentTrackIndex`, `trackName`, `thumbnail`, `isPlaying`, `position`, `serverTimeAtUpdate`, `playAt`

> **Note:** Stripping raw server filesystem paths (`audioFile`) from `publicRoom` / `track-loaded` / `playlist-updated` payloads also avoids leaking server directory layout to clients while keeping `GET /audio/:roomId?idx=<n>&t=<id>` working via server-side `room.playlist[idx].audioFile`.

### 2.3 Server Routes & Socket.IO Event Flow
1. **Adding a YouTube IFrame Track:**
   - Add `POST /room/:roomId/youtube` (and in `cloud_safe` mode, route `POST /download/:roomId` to the same handler so existing clients/tabs transition seamlessly).
   - Validates `ROOM_ID_VALIDATOR`, room existence, and `extractVideoId(url)`.
   - Resolves `trackName` via **YouTube oEmbed** (`getVideoTitle(videoId)` without `yt-dlp`) and sets `thumbnail = https://i.ytimg.com/vi/${videoId}/mqdefault.jpg`.
   - Calls `notifyTrackAdded(...)` with `sourceType: 'youtube_iframe'`, `videoId`, `audioFile: null`.
   - If activated immediately (`currentTrackIndex === -1` or no active track), emits `track-loaded` with `{ sourceType: 'youtube_iframe', videoId, audioUrl: null, trackName, thumbnail, playlist, currentTrackIndex, autoPlay: true, playAt }`.
   - If queued behind an active track, emits `playlist-updated` with `{ playlist, currentTrackIndex, addedTrackName, addedBy }`.
2. **Adding an Uploaded Audio Track (`POST /upload/:roomId`):**
   - Existing Multer `upload.single('audio')` + `compressAudioIfLarge` flow remains intact.
   - Calls `notifyTrackAdded(...)` with `sourceType: 'upload'`, `videoId: null`, `audioFile: finalPath`.
   - Emits `track-loaded` with `{ sourceType: 'upload', videoId: null, audioUrl: getAudioUrl(roomId, room), ... }` or `playlist-updated`.
3. **Switching / Removing Tracks (`select-track`, `remove-track`):**
   - Both handlers update `room.sourceType`, `room.videoId`, and `room.audioFile` from `room.playlist[index]`.
   - `remove-track` only unlinks `removed.audioFile` from `uploads/` when `removed.sourceType === 'upload'` and no other playlist entry references it.

---

## 3. Dual-Engine Sync Architecture & Engine Switching

### 3.1 Shared NTP Clock & Sync Protocol
Both playback engines share SyncPlay's existing timing backbone in `public/app.js` and `server.js`:
- **NTP Clock Offset (`state.clockOffset`):** 6-sample `ping-clock` (Socket.IO) / `/ping` (HTTP fallback) sorted by lowest RTT and median-filtered, re-synced every 60s and on `visibilitychange` (`visible`).
- **Scheduled Start (`playAt`):** Server sets `playAt = Date.now() + SYNC_DELAY` (600ms on `play`/`seek`/`join-room`, 1000ms on `track-loaded`) so all clients start at the same server epoch.
- **Host Heartbeat (`host-pulse`):** Adaptive cadence (`getHostPulseEvery()`: 500ms foreground, 2000ms background) smoothed by server-side 5-sample `positionHistory`, with the 2.5s server fallback `sync-pulse` heartbeat when `host-pulse` is quiet.
- **User Hardware/Speaker Compensation (`state.audioOffsetMs`):** `#offset-slider` (`[-300..+300] ms`, persisted in `localStorage`) remains active for both engines.
- **Hardware Output Latency (`hostHardwareLatency`):** `WebAudioSyncEngine.getHardwareLatency()` (`ctx.outputLatency + ctx.baseLatency`) is reported when the active engine is `'upload'`. When the active engine is `'youtube_iframe'`, the browser's media element manages its own output pipeline and does not expose `AudioContext` latency, so `IFrameSyncAdapter.getHardwareLatency()` returns `0` (and guest auto-hardware subtraction is only applied when both host and guest are on `'upload'`).

### 3.2 `PlaybackController` & `IFrameSyncAdapter` Design
Introduce a thin `PlaybackController` in `public/app.js` that delegates to one active engine at a time (`audioEngine` for `'upload'` or `iframeAdapter` for `'youtube_iframe'`) behind a uniform adapter interface:

```text
PlaybackController
 ├── activeType: 'upload' | 'youtube_iframe' | null
 ├── activeEngine: WebAudioSyncEngine | IFrameSyncAdapter | null
 ├── loadGeneration: number   (monotonic counter preventing stale async callbacks)
 ├── switchEngine(track)
 ├── playAt(pos, playAtServerTime)
 ├── pause(pos)
 ├── seek(pos, playAtServerTime, isPlaying)
 └── handleSyncPulse(payload)
```

#### `IFrameSyncAdapter` Wrapping `YT.Player`
1. **API Loader (`ensureYouTubeApi()`):**
   - Loads `https://www.youtube.com/iframe_api` once on demand (or deferred `<script>`), resolving a singleton promise inside `window.onYouTubeIframeAPIReady`.
   - Embeds `<div id="yt-player-host"></div>` inside `#player-card` (replacing/toggling with `#album-art-wrap` when `sourceType === 'youtube_iframe'`).
   - Player vars: `enablejsapi: 1`, `controls: 0` (custom SyncPlay `#controls-bar` drives playback), `disablekb: 1`, `rel: 0`, `modestbranding: 1`, `playsinline: 1` (critical for inline iOS Safari playback without forcing fullscreen takeover), `origin: window.location.origin`.
   - Host/Guest UI shield: render a transparent overlay over `#yt-player-host` (except when displaying a native YouTube tap-to-play prompt if needed) so guests cannot click inside the iframe to locally pause/seek out of sync; Host uses SyncPlay's `#controls-bar` (`btn-play-pause`, `btn-seek-back`, `btn-seek-fwd`, `scrub-track`) and keyboard shortcuts (`Space`, `ArrowLeft`, `ArrowRight`).
2. **Core Adapter Methods:**
   - `load(track)`: ensures `YT.Player` is ready, calls `player.cueVideoById(track.videoId, 0)` (or `loadVideoById` if `autoPlay`), waits for metadata/duration (`getDuration()`), and updates `displayDuration`.
   - `playAt(position, playAtServerTime, clockOffset)`:
     - Computes `delayMs = (playAtServerTime - clockOffset) - Date.now()`.
     - If `delayMs > 30`: schedules `this.playTimeout` for `delayMs`, seeking slightly early (`cueVideoById` / `seekTo(position, true)`) and calling `player.playVideo()` when the timer fires.
     - If `delayMs <= 30`: compensates late arrival (`startPos = position + Math.abs(delayMs) / 1000`), calls `player.seekTo(startPos, true)` and `player.playVideo()`.
   - `pause(position)`: clears `playTimeout`, calls `player.pauseVideo()`, and if `position != null`, seeks to `position` so paused frames match across devices.
   - `getCurrentTime()`: returns `player.getCurrentTime()` (clamped to `[0, duration]`), falling back to `this.lastKnownPosition` while cueing/buffering.
   - `setVolume(vol)` / `mute()` / `unmute()`: maps `[0..1]` slider to `player.setVolume(Math.round(vol * 100))` and `player.mute()` / `player.unMute()`.
   - **Discrete `setPlaybackRate` + Deadband + Seek Fallback (`sync-pulse`):**
     Unlike WebAudio (`AudioBufferSourceNode.playbackRate`, which supports continuous `0.97–1.03`), `YT.Player.setPlaybackRate()` only honors **discrete steps** returned by `player.getAvailablePlaybackRates()` (typically `[0.25, 0.5, 0.75, 1, 1.25, 1.5, 1.75, 2]`). Applying `0.99` or `1.01` is either ignored or snapped. Therefore, `IFrameSyncAdapter` uses a **3-zone controller tuned for IFrame playback**:
     - **Zone 0 — Deadband (`|smoothedDriftMs| <= 350 ms`):** Reset rate to `1.0` (`if (curRate !== 1) player.setPlaybackRate(1)`). No seek, no warble.
     - **Zone 1 — Discrete Rate Correction (`350 ms < |smoothedDriftMs| <= 1800 ms`):** Check `availableRates = player.getAvailablePlaybackRates()`. If `0.75` / `1.25` (or closest step in `[0.75..1.25]`) is available and not in rate-cooldown, nudge temporarily (`0.75` if ahead, `1.25` if behind) with a bounded auto-reset timer (`Math.min(1500, Math.abs(smoothedDriftMs) / 0.25)`) back to `1.0`. If discrete rates are unavailable or drift persists past cooldown, fall through to Zone 2.
     - **Zone 2 — Seek Fallback (`|smoothedDriftMs| > 1800 ms`):** Subject to `state.lastHardSeekTime` cooldown (`>= 2500 ms` to avoid buffering loops), call `player.seekTo(targetPos, true)`, reset rate to `1.0`, clear `state.offsetHistory`, and set `setSyncStatus('syncing', smoothedDriftMs)`.
   - **`onStateChange` Handling:**
     - `YT.PlayerState.ENDED (0)`: invoke `this.onEnded()` only if this adapter is currently active and `loadGeneration` matches (debounced once per track load).
     - `YT.PlayerState.BUFFERING (3)`: do **not** emit `pause` or update `roomIsPlaying` to `false`; ignore transient buffering during `seekTo` so the next `sync-pulse` realigns cleanly once playing resumes.

### 3.3 Explicit Engine-Switching Cleanup
Switching between `'upload'` (WebAudio) and `'youtube_iframe'` (`YT.Player`) — or leaving/clearing a room — must be deterministic so the outgoing engine cannot leak audio, consume `sync-pulse`, or fire a stale `onEnded` that skips the newly loaded song:

1. **Generation Guard (`loadGeneration++`):** Every `track-loaded` / `enterRoom` / `room-cleared` increments `loadGeneration`. Async callbacks (`fetch`, `decodeAudioData`, `YT.Player` `onReady` / `onStateChange`) check `if (gen !== controller.loadGeneration) return;` before touching playback or UI.
2. **Outgoing `WebAudioSyncEngine` Teardown (`upload` → `youtube_iframe`):**
   - Clear `state.sync.playTimeout` and `clearInterval(state.progressInterval)`.
   - Call `audioEngine.stop()`, which clears `audioEngine.endedFallbackTimer`, nulls `audioEngine.source.onended`, calls `source.stop()` and `source.disconnect()`, and sets `audioEngine.isPlaying = false`.
   - Clear `audioEngine.pendingPlay = null` so an in-flight decode cannot auto-start over a newly switched YouTube track.
   - Cancel `visualizerAnimFrame` (`cancelAnimationFrame(visualizerAnimFrame)`) and hide `#album-art-wrap` / `#art-bars`; show `#yt-player-wrap`.
3. **Outgoing `IFrameSyncAdapter` Teardown (`youtube_iframe` → `upload`):**
   - Clear `iframeAdapter.playTimeout`, `iframeAdapter.rateResetTimer`, `iframeAdapter.autoplayCheckTimer`, and `clearInterval(state.progressInterval)`.
   - Set `iframeAdapter.active = false` and detach/ignore `onEnded` / `onStateChange` for the prior generation.
   - Call `player.pauseVideo()` (or `player.stopVideo()`) and `player.mute()` so no residual YouTube audio plays during WebAudio load.
   - Hide `#yt-player-wrap`; restore `#album-art-wrap` / `#art-bars` and restart `startVisualizerLoop()`.
4. **Single Active Consumer Invariants:**
   - `sync-pulse` handler dispatches exclusively to `controller.activeEngine` (and exits early if `!controller.isReady()`).
   - `onEnded` is wired through `controller.handleActiveEnded(sourceEngine, gen)`, verifying `sourceEngine === controller.activeEngine && gen === controller.loadGeneration && state.isHost` before emitting `select-track` for the next playlist item.
   - `room-cleared` and `#btn-leave` tear down **both** engines unconditionally and reset `controller.activeType = null`.

### 3.4 Mobile Guest `YT.Player` Autoplay Gesture Unlock
On iOS Safari and Android Chrome, unlocking `WebAudio` (`AudioContext.resume()` + silent buffer) does **not** unlock HTML5 `<video>`/`<iframe>` playback inside a cross-origin `YT.Player`. When a guest joins mid-playback or receives a remote `track-loaded` / `play` event via Socket.IO without a direct tap inside the gesture call stack, mobile browsers block unmuted `player.playVideo()`.

SyncPlay resolves this by integrating `IFrameSyncAdapter` with the existing `#audio-unlock-banner` (`#btn-unlock-audio`) in `public/index.html`:

1. **Gesture Pre-Warming:** When the user taps anywhere (`touchstart` / `click` / `pointerdown`) on the landing or room screen, if `IFrameSyncAdapter` exists and is not yet gesture-unlocked, mark `ytGesturePrimed` when an explicit user interaction occurs on `#btn-unlock-audio` or playback controls.
2. **Autoplay Block Detection:** After `iframeAdapter.playAt(...)` calls `player.playVideo()`, start a short `autoplayCheckTimer` (~800ms). If `state.roomIsPlaying` is still `true` and `player.getPlayerState()` remains `UNSTARTED (-1)` or `CUED (5)` or `PAUSED (2)` (i.e., not `PLAYING (1)` and not `BUFFERING (3)`):
   - **Step 1 — Muted Autoplay Fallback:** Call `player.mute()` and `player.playVideo()`. Most mobile browsers (iOS Safari, Android Chrome) allow **muted** autoplay, keeping the guest's video frame synchronized with the room timeline.
   - **Step 2 — Show `#audio-unlock-banner`:** Set banner text to *"Tap to unmute YouTube audio"* (when muted-playing) or *"Tap to start & sync YouTube playback"* (if even muted autoplay was blocked, e.g., iOS Low Power Mode) and unhide `#audio-unlock-banner`.
3. **One-Tap Unlock & Sync Catch-Up (`#btn-unlock-audio` click):**
   - Inside the synchronous user gesture handler:
     - Call `player.unMute()`, `player.setVolume(Math.round(state.volume * 100))`, and `player.playVideo()`.
     - Immediately compute catch-up position from the latest `sync-pulse` or `room` snapshot (`lastSyncTargetPos + (Date.now() + state.clockOffset - lastSyncTime) / 1000 + state.audioOffsetMs / 1000`) and, if drift exceeds the deadband (`> 350 ms`), call `player.seekTo(catchupPos, true)`.
     - Hide `#audio-unlock-banner` and allow subsequent `sync-pulse` events to maintain lockstep.

### 3.5 Graceful Handling of YouTube IFrame `onError` Codes
`IFrameSyncAdapter` registers `onError: (event) => handleYouTubeError(event.data)` and surfaces clear, actionable UX without wedging the room:

| `YT.Player` Error Code | Meaning | User-Facing Message & Recovery UX |
| :--- | :--- | :--- |
| **`2`** | Invalid video ID or malformed parameter | *"Invalid YouTube video ID. Check the link and try another song or upload an audio file."* |
| **`5`** | HTML5 player error (codec/network/browser failure) | *"Your browser could not play this YouTube video (Error 5). Try reloading, picking another video, or uploading an audio file."* |
| **`100`** | Video removed, deleted, or set to private | *"This YouTube video is unavailable or private (Error 100). Please choose another track or upload an audio file."* |
| **`101` / `150`** | Video owner disabled playback in embedded players (common on label/Vevo tracks) | *"Embedded playback is disabled by this video's owner (Error 101/150). Choose a different upload/cover on YouTube or upload an audio file."* |

**Room-Level Behavior on `onError`:**
- Display the error persistently in `#yt-error` (sticky until next track load or explicit dismiss) and show an 8-second toast, **plus** offer quick recovery actions for the Host: **"Switch to Upload File"** (opens `#tab-file`) and **"Skip to Next"** (if `currentTrackIndex + 1 < playlist.length`, emits `select-track`).
- Do **not** auto-loop or spam `play`/`seek` retries on `100`/`101`/`150`/`2` (which are deterministic failures); pause the local adapter cleanly so `sync-pulse` does not endlessly seek an unplayable player.
- Optionally emit a non-blocking `iframe-track-error` event (or keep per-client toast if a single guest has a regional/Error-5 issue, while alerting the Host if the Host's player hits `100`/`101`/`150` so the Host knows to skip or replace the track).

---

## 4. Search & Metadata Without Unauthenticated Scraping

To eliminate `yt-dlp` from `server.js`'s search and title paths (`getVideoTitle` and `GET /api/search`):

1. **Single-URL Metadata (`getVideoTitle(videoId)`):**
   - Primary source: **YouTube oEmbed** (`https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v=${videoId}&format=json`), already present in `server.js`, cached in `titleCache` + `cache/titles.json`.
   - Remove the `execFile('yt-dlp', ... '--get-title')` fallback in cloud-safe mode; if oEmbed fails or times out, fall back cleanly to `videoId` (or optional Data API v3 `videos?part=snippet` if `YOUTUBE_API_KEY` is set) without spawning `yt-dlp`.
2. **Search (`GET /api/search`) via Optional YouTube Data API v3:**
   - When `process.env.YOUTUBE_API_KEY` is configured:
     - Query `https://www.googleapis.com/youtube/v3/search?part=snippet&type=video&videoEmbeddable=true&maxResults=5&q=...&key=...`.
     - Setting `videoEmbeddable=true` filters out videos known to block embedded playback (`101`/`150`), dramatically improving first-click playability!
     - Optionally enrich durations via a single batched `videos?part=contentDetails&id=...` call (only 1 quota unit) and store in the existing 10-minute `searchCache` (`SEARCH_CACHE_TTL_MS`, max 100 entries) behind `rateLimit(20, 60000)`.
   - **Clean Fallback When `YOUTUBE_API_KEY` Is Unset:**
     - `GET /api/search` returns `{ results: [], searchAvailable: false, reason: 'Search requires YOUTUBE_API_KEY; paste a direct YouTube URL or upload an audio file.' }` immediately (0ms, no `yt-dlp` spawn, no scraping).
     - Frontend (`public/app.js`) checks `searchAvailable === false` (or caches the capability flag from `/ping` or first search), hides the autocomplete dropdown cleanly, updates `#input-yt-url` placeholder to *"Paste a YouTube link (youtube.com / youtu.be)"*, and guides users to paste a direct YouTube URL or use **Upload File** if they enter plain text.

---

## 5. Render Free-Tier (`render.yaml`) Constraints & Operations

`render.yaml` specifies `env: docker`, `plan: free`, `region: oregon`, `autoDeploy: true`, and `PORT: 3000`. Operating reliably within Render free-tier limits requires addressing four platform constraints:

| Render Free-Tier Constraint | Impact on SyncPlay | Mitigation & Operational Design |
| :--- | :--- | :--- |
| **Ephemeral Filesystem** (no persistent disk across deploys/restarts) | `uploads/` and `cache/` are wiped on redeploy or spin-down restart; unbounded uploads can fill container scratch space. | Keep Multer `50 MB` limit and `compressAudioIfLarge` (`> 2.5 MB` → 96k MP3, unlinking original). Keep `cleanOrphanFiles()` (hourly, `uploads/` > 6h), immediately unlink `uploads/` files in `remove-track` and `cleanupRoom`, and enforce an `uploads/` total disk cap (e.g., `MAX_UPLOADS_DISK_MB = 250`, LRU-evicting oldest unreferenced uploads before accepting new ones). In `cloud_safe` mode, `cache/` stores only tiny `titles.json` (no YouTube audio files). |
| **512 MB RAM Budget** | Spawning `yt-dlp` + `ffmpeg` + Node Express + Socket.IO can spike RSS near/past 512 MB and trigger OOM kills (`137`). | Retiring `yt-dlp` eliminates Python/JSC runtime child-process spikes. Keep `ffmpeg` upload transcoding single-threaded/bounded (`-threads 1` on `compressAudioIfLarge`), bound `room.positionHistory` (5), `searchCache` (100), and `rateLimitMap` (5-min prune), and stream `GET /audio/:roomId` via `fs.createReadStream` (never buffering audio files in Node RAM). Client-side `WebAudioSyncEngine` keeps its 6-track in-memory LRU + 12-track `CacheStorage` cap. |
| **15-Minute Inactivity Spin-Down** | If no HTTP/WS traffic occurs for 15 minutes, Render stops the container; waking up takes ~15–45s and starts with an empty `rooms` Map and empty `uploads/`. | Active rooms stay awake via Socket.IO `pingInterval: 10000` frames. After an idle spin-down, reconnecting clients hit `join-room` → `Room not found` (or `502`/`503` while waking): update `public/app.js` reconnect handling to retry transient `502`/`503` during cold wake-up (showing `#reconnect-banner` *"Waking up SyncPlay server…"*), and when `Room not found` is definitively returned, clear `sessionStorage` (`syncplay_room_id`), inform the user clearly, and offer a **1-click "Recreate Room"** option (restoring `youtube_iframe` playlist entries from client state while prompting re-upload for any `upload` tracks lost on ephemeral disk). |
| **Socket.IO Reconnect State Restoration** | Brief mobile network drops or tab switches disconnect WebSockets. | Preserve `syncplay_user_token`, 60s `RECONNECT_GRACE_MS`, `syncClock()`-before-`join-room` ordering, and live-position calculation (`syncPos = room.position + elapsed`). Extend `enterRoom()` silent-reconnect optimization (currently checks `audioEngine.currentTrackKey && audioEngine.buffer`) to `IFrameSyncAdapter` (`iframeAdapter.currentTrackKey === trackKey && iframeAdapter.isReady`) so reconnecting sockets do **not** reload or stutter an already-playing YouTube iframe. |

---

## 6. Phased Implementation Plan

### Phase 1 — Backend Unified Track Schema & Metadata/Search API (`server.js`)
- Add `PLAYBACK_MODE` env config (`cloud_safe` default when ready; configurable during transition).
- Update `makeRoom`, `addTrackToRoom`, `notifyTrackAdded`, `publicRoom`, `select-track`, and `remove-track` to store and emit `sourceType`, `videoId`, and sanitized playlist items.
- Add `POST /room/:roomId/youtube` (and wire `POST /download/:roomId` in `cloud_safe` mode) using `extractVideoId` + `oEmbed` (`getVideoTitle` without `yt-dlp`).
- Update `GET /api/search` to use optional `YOUTUBE_API_KEY` (YouTube Data API v3 with `videoEmbeddable=true`) and clean `{ results: [], searchAvailable: false }` fallback when unset.
- Add `MAX_UPLOADS_DISK_MB` cap enforcement in `cleanOrphanFiles()` / upload pre-check and `cleanupRoom()` unlinking of unreferenced room uploads.

### Phase 2 — Frontend Dual-Engine `PlaybackController` & `IFrameSyncAdapter` (`public/index.html`, `public/app.js`, `public/style.css`)
- Add `<div id="yt-player-wrap"><div id="yt-player-host"></div><div id="yt-guest-shield"></div></div>` inside `#player-card` in `public/index.html`.
- Implement `IFrameSyncAdapter` (lazy `https://www.youtube.com/iframe_api` loader, `playAt`, `pause`, `seek`, `setVolume`, `mute`/`unmute`, `getCurrentTime`, discrete `setPlaybackRate` + 350ms deadband + seek fallback, `onStateChange`, `onError` codes `2, 5, 100, 101, 150`).
- Implement `PlaybackController` with `loadGeneration` guards and explicit engine-switching cleanup between `WebAudioSyncEngine` and `IFrameSyncAdapter`.
- Update `enterRoom`, `track-loaded`, `room-cleared`, `play`, `pause`, `seek`, `sync-pulse`, `startProgressLoop`, and `btnLeave` to route through `PlaybackController`.

### Phase 3 — Mobile Autoplay Unlock, UX Polish & Cold-Restart Recovery
- Integrate `IFrameSyncAdapter` autoplay detection + muted-autoplay fallback with `#audio-unlock-banner` (`#btn-unlock-audio`) and `sync-pulse` catch-up seek.
- Add friendly `onError` recovery UI (`#yt-error` action to switch to `#tab-file` or skip track) and `#input-yt-url` search-unavailable fallback UX when `YOUTUBE_API_KEY` is unset.
- Enhance `public/app.js` reconnection logic for Render cold-start wake-up and clean handling of post-sleep `Room not found`.

### Phase 4 — Cloud-Safe Cutover & `Dockerfile` Slimming
- Set `PLAYBACK_MODE=cloud_safe` in `render.yaml` / `Dockerfile`.
- Once verified, remove `yt-dlp` and `python3` from `Dockerfile` (retaining `ffmpeg` solely for `compressAudioIfLarge` on user uploads), shrinking image size, build time, and runtime memory footprint.

---

## 7. Test Plan

### 7.1 Automated Unit & Route Tests (`node --test`)
1. **Unified Playlist & Room State:**
   - Mixed playlist transitions (`upload` → `youtube_iframe` → `upload`) preserve `sourceType`, `videoId`, `audioUrl`, and `currentTrackIndex`.
   - `publicRoom()` and `track-loaded` omit internal server filesystem paths (`audioFile`) while preserving `audioUrl` for `upload` and `videoId` for `youtube_iframe`.
   - `remove-track` unlinks `uploads/` files only when `sourceType === 'upload'` and no duplicate playlist item references the file.
2. **Metadata & Search Without Scraping:**
   - `POST /room/:roomId/youtube` resolves title via mocked `oEmbed`, never spawns `yt-dlp`, and emits `track-loaded` with `sourceType: 'youtube_iframe'`.
   - `GET /api/search` with `YOUTUBE_API_KEY` unset returns `{ results: [], searchAvailable: false }` cleanly in <50ms without spawning any subprocess.
   - `GET /api/search` with `YOUTUBE_API_KEY` set queries YouTube Data API v3 (`videoEmbeddable=true`), formats results, and respects `searchCache` TTL and `rateLimit`.
3. **Sync & Engine-Switching Logic (Frontend Unit Tests with Mock `YT.Player` & Mock `AudioContext`):**
   - `IFrameSyncAdapter` drift controller: verifies deadband (`<= 350ms` keeps rate `1`), discrete rate step (`350–1800ms` picks only rates present in `getAvailablePlaybackRates()`), and seek fallback (`> 1800ms` respects `>= 2500ms` cooldown).
   - Engine switching (`upload` → `youtube_iframe` and `youtube_iframe` → `upload`): asserts outgoing `audioEngine.stop()` / `endedFallbackTimer` / `player.pauseVideo()` are called, `loadGeneration` invalidates stale `onEnded` callbacks, and only the active engine consumes `sync-pulse`.
   - `onError` mapping for codes `2`, `5`, `100`, `101`, `150` produces clear error messages without retry loops.
   - Autoplay block simulation triggers muted autoplay + shows `#audio-unlock-banner`, and clicking `#btn-unlock-audio` unmutes and seeks to live room position.

### 7.2 Manual Cross-Device & Render Deployment Verification
- **Mixed Playlist End-to-End:** Host + 2 guests load an MP3 upload, queue a YouTube URL, auto-advance from upload → YouTube → upload, and verify zero ghost audio or double-advance.
- **Mobile Guest Mid-Playback Join (iOS Safari & Android Chrome):** Guest joins a room while a `youtube_iframe` track is actively playing; verify muted autoplay or `#audio-unlock-banner` tap unmutes and aligns within ~350ms of host.
- **Embed-Disabled Track (`101`/`150`):** Load an embed-restricted music video; verify clear error message, prompt to choose another video or upload a file, and intact room state.
- **Render Free-Tier Verification:** Deploy to Render `plan: free`, verify `uploads/` cleanup, <512 MB RSS under 4-listener mixed playback, and clean UX after 15-minute spin-down.

---

## 8. R3 Compliance Checklist

| Compliance Requirement | Verification Criteria | Status / Gate |
| :--- | :--- | :--- |
| **No DRM bypass** | Client uses official `YT.Player` (`https://www.youtube.com/iframe_api`) for YouTube playback; EME/DRM is handled natively by browser + YouTube player. | Required |
| **No anti-bot / CAPTCHA bypass** | Zero automated browser/cookie-harvesting, CAPTCHA solvers, PO-token spoofers, or third-party converter scrapers (`loader.to` retired in `cloud_safe` mode). | Required |
| **No datacenter IP block evasion** | No proxy rotation, VPN tunneling, or header/client spoofing from Render datacenter IPs; YouTube media streams directly from YouTube to end-user browsers. | Required |
| **No access-control bypass** | Private/deleted (`100`) and embed-disabled (`101`/`150`) videos fail gracefully with user guidance to pick another track or upload an audio file; search uses `videoEmbeddable=true` via official Data API v3 when `YOUTUBE_API_KEY` is provided. | Required |
| **User uploads remain strictly user-supplied** | `POST /upload/:roomId` accepts local audio files uploaded explicitly by room participants, subject to 50 MB size limits, extension/MIME validation, and ephemeral retention cleanup. | Required |
