# livehls — direct live HLS (fMP4, hvc1/avc1) for fixed aliases

Status: design agreed (orchestrator + codex review, two rounds), 2026-11-23.

## Goal

Serve a configured go2rtc stream as a plain live HLS media playlist at
`http://<host>:<port>/<alias>.m3u8` for a Samsung TV PiP widget (hls.js 1.5.20 light,
Tizen 6.5). Video is copied (no transcode), HEVC as `hvc1`, H.264 as `avc1`, no audio.
Proven reference: ffmpeg `-c:v copy -tag:v hvc1 -f hls -hls_segment_type fmp4
-hls_time 1 -hls_list_size 5` fed from RTSP (Annex-B).

**Supported sources (scope decision 2026-11-24):** a stream served as live HLS must have
exactly one configured source with the `bc://` scheme (Reolink Baichuan), delivering raw
90 kHz H.264/H.265 access units with in-band parameter sets. This is enforced at
configuration time (the whole module is disabled with a logged alias + reason, never the
URL). RTSP, MPEG-TS, ONVIF, HomeKit and other producers, RTP packet assembly and SDP
parameter sets are out of scope. Ordinary RTSP/WebRTC readers of the `bc://` stream stay
supported.

**Protected stream (S4-tap design):** at startup each alias calls `streams.Protect(name)` on
its configured stream and then validates the protected source: exactly one configured
producer with a concrete URL (`bc://host-or-uid`; a `{input}` template, an opaque `bc:opaque`
or an empty host is rejected; a failed validation releases the hold again). While the module
runs, the `*Stream` rejects (HTTP 409, `ErrProtected`, before any dial or mutation) every
source change through **any** name that resolves to it: PUT/PATCH/DELETE, `SetSource`, linking
another name to it or replacing it in the registry, `AddProducer`/`AddInternalProducer`
(publisher uploads such as `/api/stream.ts?dst=`) and `Play`/`/api/streams?dst=…&src=…` with
it as the destination. Nothing else changes: ordinary readers behave exactly as on master.
Runtime PATCH/PUT of a stream that livehls serves is therefore not supported. The hold is
released when the module is closed or after an automatic teardown (listener failure) once the
workers have joined.

**Startup order:** `livehls.Protect` is registered with `streams.OnLoaded` and runs inside
`streams.Init` after the configured streams are created and before the streams API handlers are
registered; until streams finished loading the streams API answers 503. It decodes and validates
the configuration and protects every alias's stream (a failure protects nothing and the late step
does nothing; the module list of the configuration still decides). `livehls.Init`, after all
source registrars, only starts the listener and the warm aliases. `Protect` refuses (`ErrBusy`)
while a `Play` or an attach is in flight and never holds the registry lock while it waits for
the stream's own lock.

**Silence at commit:** silence is judged when a batch is committed, from ingress arrival stamps
and the commit time, independent of timer punctuality: no input at all for longer than
`outage_grace` is an outage; a segment whose last sample arrived more than 2 x target before the
commit is stale backlog and is dropped (degraded, segmenter fenced, a later keyframe starts a new
generation). The first complete GOP that arrives after a gap is kept.

**Tap, not a new subscription layer:** an alias attaches with a plain `Stream.AddConsumer`
(a normal `core.Consumer` with one no-op Sender, so the stream counts it as a reader and keeps
its single connection). `core.Receiver.Observe(onPacket, onEnd)` is the only core addition: an
immutable observer list behind an atomic pointer, called before the children, with `onEnd(next)`
inside `Replace` (after the children moved) or `onEnd(nil)` inside `Close`. On `next` the alias
bumps its source epoch synchronously and observes `next`; on `nil` it invalidates synchronously
and a separate goroutine adds a new consumer first and removes the old one after (never inside
the callback).

Target duration: an integer of 1..10 seconds (`target`); fractional YAML values are rejected.

Out of scope: widget/Vetro/FlashMQ/TV changes (the widget origin is re-signed separately),
audio, transcoding, LL-HLS.

## Hard invariant (user requirement)

**One stream to the camera, never more.** livehls attaches as one more consumer of the
existing go2rtc stream; it must never cause an additional source dial — not per viewer,
not per alias restart, not on cold start retries, not in warm mode, not on reconnect
(the stream producer owns redial). Tests assert exactly one producer dial while RTSP,
WebRTC and two HLS viewers read the same stream.

Scope (user decision 2026-11-23): the limit is **one connection per configured stream**
(e.g. `frontdoor/main` and `frontdoor/sub` are separate go2rtc streams and may each hold one
connection). Sharing one BC session between main and sub is out of scope.

## Configuration

```yaml
livehls:
  listen: ":8580"            # empty/missing = module disabled (default)
  allow: ["192.168.1.0/24"]  # optional IP/CIDR allowlist; 403 otherwise, checked first
  idle: 30s                  # lazy release after the last viewer request
  target: 1                  # fixed integer EXT-X-TARGETDURATION per alias, 1..10 (default 1)
  startup_wait: 8s           # how long the first playlist GET waits for a real segment
  outage_grace: 15s          # no new segment for this long -> playlist 503
  streams:
    frontdoor:                 # public alias: one safe path component
      stream: "frontdoor/main" # exact configured go2rtc stream name
      warm: true             # keep the HLS window built without viewers
```

Only configured aliases are served; unknown paths 404; no query-string source selection;
no `GetOrPatch` (never creates sources).

## Architecture

- `pkg/livehls` (pure, no HTTP, clock injected, fully unit-tested):
  - `hvcc.go` / `avcc.go`: real decoder configuration records from validated parameter
    sets (full SPS parse incl. profile/tier/level, all compatibility+constraint bits,
    chroma format, bit depths, conformance crop, temporal layers).
  - `init.go`: `ftyp`+`moov` (one video track, timescale 90000, `hvc1`/`avc1` sample entry,
    `mvex/trex`).
  - `fragment.go`: one `moof`+`mdat` per segment, multi-sample `trun`
    (data offset, duration, size, flags), 64-bit `tfdt`, increasing `mfhd`.
  - `segmenter.go`: AU in → segments out; cut at the first independent keyframe at or after
    `target` (−1 frame tolerance); preceding-sample timing; generations.
  - `window.go`: object store + playlist snapshot rendering, retention by time and bytes.
- `internal/livehls`: config, private `http.ServeMux` on its own listener, allowlist,
  headers, per-alias state machine (idle/starting/live/degraded/outage), one
  `core.Consumer` per active alias, bounded non-blocking input queue, warm/lazy lifecycle.
- Two small additions in the core, nothing else: `core.Receiver.Observe` (additive tap, see
  above) and the scoped `Stream.Protect` in `internal/streams`. Existing consumers are untouched.

## Media rules

- Parameter sets are taken from the first validated independent AU of a generation, written
  to `hvcC`/`avcC` with `array_completeness=1`, and **stripped from every media sample**
  (VPS/SPS/PPS for HEVC, SPS/PPS for H.264). Other NALs (SEI, slices) stay byte-identical.
  (Verified by codex: FFmpeg 9.0.2 `movenc` does exactly this for Annex-B input with `hvc1`.)
- A changed parameter set on a later keyframe ⇒ new generation.
- No init is emitted until sets, profile and dimensions validate; unsupported input is
  rejected visibly (log + degraded), never dummy sets.
- Random access: H.264 IDR, HEVC IDR (19/20). CRA (21) only after it is qualified on the
  real camera. Reordered input (B-frames) is rejected.
- Timing: within a generation the first DTS is 0; timestamps are unwrapped modulo 2³²; each
  AU's duration is assigned when the next AU arrives (one AU pending). Duplicate, backwards
  or gap > bound ⇒ discard the open GOP and reacquire at the next keyframe as a new
  generation. Never stretch a frame across an outage. `EXTINF` = sum of sample durations.
- A segment whose rounded duration exceeds `target` is discarded; the alias is marked
  degraded (GOP longer than the configured envelope → reconfigure `target`).

## Playlist / objects

- `/<alias>.m3u8`: `#EXT-X-VERSION:7`, `#EXT-X-TARGETDURATION:<target>`,
  `#EXT-X-MEDIA-SEQUENCE`, `#EXT-X-DISCONTINUITY-SEQUENCE`, `#EXT-X-INDEPENDENT-SEGMENTS`,
  `#EXT-X-MAP` for the first listed segment, 5 entries at steady state.
- Objects: `/<alias>/<token>-<gen>/init.mp4`, `/<alias>/<token>-<gen>/<seq>.m4s`
  (`token` = random per process). Object stored before the playlist snapshot is swapped.
- New generation ⇒ `#EXT-X-DISCONTINUITY` + new `#EXT-X-MAP` before its first segment;
  media sequence keeps increasing.
- Retention: an evicted object stays fetchable for its duration + the playlist duration
  (~11 objects at 1 s / 5 entries), plus a per-alias byte budget.
- Headers: playlist `application/vnd.apple.mpegurl`, `Cache-Control: no-store`;
  objects `video/mp4`, `Cache-Control: private, max-age=60, immutable`; all responses
  (incl. errors) `Access-Control-Allow-Origin: *`; GET/HEAD/OPTIONS; correct
  `Content-Length`. No credentials anywhere.

## Lifecycle

- Lazy: first valid playlist GET starts one shared attach (coalesced); waits up to
  `startup_wait` for the first fetchable segment, then 503 + `Retry-After: 1`. The attach
  continues; late success is released if idle. One backoff schedule for failed attaches;
  once attached the stream producer owns redial.
- Idle: release `idle` after the last playlist/object request; OPTIONS/404/health do not
  start or pin. Stop exactly once (`RemoveConsumer`); other consumers unaffected.
- Warm: attach at startup (after sources are registered), reconnect with backoff, ignore idle.
- Outage: keep the last window while within one missed publication; mark degraded; after
  `outage_grace` the playlist returns 503 (objects still served until expiry). Never
  `ENDLIST`. Resume with a new generation at the same URL.

## Docker / Unraid (follow-up after livehls)

Reuse `docker/Dockerfile` and the release workflow. Ship `examples/neolink-replacement/`
(`go2rtc.yaml` for N `bc://` cameras with `${VAR}` credentials, api on loopback) and an
Unraid template (bridge, pinned tag, `/config`, 8554 + livehls port). Separate small task:
startup alias map so Neolink RTSP spellings (`<cam>`, `<cam>/mainStream`, …) resolve to the
canonical `*streams.Stream` without a second dial.

## Tests

See `.orch/reviewer-codex-hls-design.md` acceptance table; per stage unit tests with
synthetic HEVC/H.264 fixtures (ffmpeg-generated, committed to `pkg/livehls/testdata`) and
ffprobe checks (skipped when ffprobe is absent); `go test -race` for the module.

## Known limitations (inherited from upstream)

`internal/streams` and `pkg/core` equal master except `Receiver.Observe` and the scoped `Stream.Protect` (S4-tap decision;
the earlier ordered-track subscription, sender redirect, stale-media mapping and managed-producer disposal were reverted). So
every behaviour of upstream go2rtc stays as it is, for example:

- Ordinary HomeKit discovery or RTSP setup can hold the producer mutex while it calls `GetMedias/GetTrack/AddTrack`.
- A legacy multi-codec reconnect moves only the first matching codec's children to the replacement.
- `Sources` versus `SetSource` and the legacy reconnect read the source URL without a common lock (a protected stream cannot
  change its source, so livehls is unaffected).
- A reader that binds to a receiver in the instant between a reconnect's `Replace` and its own `AddTrack` can be left on the
  retired receiver (master behaviour). The alias's own attach avoids it: a bind to an ended receiver fails the add and is retried.
- `Receiver.Senders()` reads a receiver's children without the node lock, so concurrent attaches/removals of different consumers
  can race on master too; the module serializes its own removals.

## Known limitations (livehls, non-blocking per the final release gate)

- Recovery after a silence can lose the first post-gap GOP when the overdue silence timer runs exactly between the worker's
  epoch check and its arrival-side silence check; the next GOP is published (delayed output, never wrong output).
- WHIP: a peer that closes after session insertion but before the cleanup listener is installed can leave a dead session and
  an `[external]` producer (same ordering as master; protected WHIP destinations are rejected before peer creation).
- During the short startup window between `api.Init` and `streams.Init`, a registry request reaches the static fallback and
  gets 404 instead of 503; the mutation never reaches the registry.
- Runtime changes (API PUT/PATCH/DELETE, publishers, `Play`) to a stream that a livehls alias uses are refused (409) while
  livehls runs; change such a stream in the config file and restart.
