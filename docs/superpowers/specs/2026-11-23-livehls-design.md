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
`streams.Init` after the configured streams are created; the streams API routes themselves are
registered through `api.BeforeListen`, i.e. before the API starts to listen (base path and
allow-list apply as for every route), and answer 503 until the streams finished loading, so no
registry request can reach the static fallback or dispatch before the protection exists. It decodes and validates
the configuration and protects every alias's stream (a failure protects nothing and the late step
does nothing; the module list of the configuration still decides). `livehls.Init`, after all
source registrars, only starts the listener and the warm aliases. `Protect` refuses (`ErrBusy`)
while a `Play` or an attach is in flight and never holds the registry lock while it waits for
the stream's own lock.

**Silence at commit:** silence is judged when a batch is committed, from ingress arrival stamps
and the commit time, independent of timer punctuality: no input at all for longer than
`outage_grace` is an outage; a segment whose last sample arrived more than 2 x target before the
commit is stale backlog and is dropped (degraded, segmenter fenced, a later keyframe starts a new
generation). The first complete GOP that arrives after a gap is kept: the worker reads the silence
state once under the alias mutex (also a spell a timer recorded) and resets the open GOP before it
pushes the post-gap AU; a spell recorded while an AU is pushed drops the obsolete output and a
demonstrably post-gap AU is processed again from a fresh segmenter. The ingress counts capacity,
loss and the arrival clock per (source epoch, input epoch): one short section validates, bounds,
copies and enqueues, the first item of a newer source purges the retired one's queued items.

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
- A publication gap longer than 1.5 × target marks an alias degraded. Before its first segment,
  measure from attachment activation. Keep serving the last window until `outage_grace`, then
  return playlist 503 (objects still served until expiry). A live alias logs degradation at
  debug. A gap longer than 2 × target gets one info notice and an info recovery. Shorter gaps
  recover at debug.
  For damage detected before a publication miss, measure the notice delay from detection. Never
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

## Changes to inherited go2rtc behaviour (fix-all round)

Besides `Receiver.Observe` and the scoped `Stream.Protect`, the fix-all round changed these upstream behaviours, each as a
small, tested change (paired master probes: the tests for 9, 10 and 11 fail on master):

- **Producer transport lock:** a producer has an operation lock (cold dial, `GetMedias`, a `GetTrack` that has to negotiate, the
  backchannel `AddTrack`, the reconnect negotiation, the physical Stop) and a short state lock that is never held across a call into
  the connection. A reader of an already existing track does not wait for another reader's SETUP; the last-reader decision is
  atomic with the admission of a reader (`hold`); the stream's lock and the registry lock are never held while a producer's
  transport is awaited; the physical Stop finishes before a new dial can start (one session at a time); RTSP and HomeKit connections
  can be interrupted (`Interrupt`, closing the socket) when a stop has to abort a blocked call.
- **Reconnect:** a producer hands its readers a **binding receiver** per track (`core.NewBinding`), not the connection's own
  receiver: the binding relays its source's packets to the readers of this producer only. A reconnect attaches each binding to
  the successor of the media it was taken from (`Receiver.Rebind`; explicit control/MID kept, codecs of one media all move), so
  the readers never move and a reader that obtained the binding just before the reconnect and binds just after it is on the live
  binding. Other readers of the same physical receiver (another stream that borrows it) are never touched, whichever way either
  stream's connection ends.
- **Graph:** receive byte and packet counters are atomic; child lists are copy-on-write with a lock-free snapshot for the packet fan-out; a child's parent is synchronized with
  `Close` and with migration; `Receiver.Senders()` reads under the node lock; `Replace` is unchanged.
- **URL/membership metadata** (`Producer.URL()`, producer/consumer list snapshots) are read under short leaf locks.

## Known limitations

- `Replace` (the FFmpeg `#audio=auto` placeholder handoff) keeps its upstream move (the destination's own readers are replaced).
  After the move the replaced receiver forwards: a reader that binds to it late (also after the new backend started) ends on the
  successor and is counted there (`Receiver.Replaced`, `Receiver.Active`, also while the readers are being moved). The binding that the
  producer hands out follows its source across the replacement (it is a child of the placeholder and moves with it), so a second
  reader gets the same binding, the backend stays up while either reader remains, and the stream's reconnect attaches the binding
  to the new connection. A producer counts only the readers of its own bindings as demand (readers of another stream that borrows
  the same physical receiver are not its demand).
- Reader admission rejects a terminal receiver. Reversible protocol consumers queue provisional packets in their sender's
  normal buffer. Their handlers start after validation. A withdrawal removes the sender and its protocol state before the
  next source is tried. MP4 removes just the withdrawn slot's buffered fragments and preserves other slots' keyframe state.
  Passive RTSP reuses the channel and payload type for the fallback. WebRTC, HomeKit, MPEG-TS, FLV and the single-track
  outputs also roll back their provisional state. An irreversible admission, or an earlier accepted track withdrawn during
  a subsequent negotiation, fails the subscriber and closes its output.
- A receiver that a later connection hands out again (A, B, A) is current again (its forward is cleared before the new edge is
  published, its observers are revived).
- A physical receiver that carries bindings of different explicit controls is not moved by a reconnect (its readers' owners cannot
  be told apart): those readers stay unavailable until their own control returns. A reconnect that returns one receiver for two
  old bindings serves the first one only.
- A reconnect ends the old physical session before it dials the successor, for every producer: `EndSession` where the producer
  has one (RTSP: TEARDOWN and close, receivers stay); otherwise (DVRIP and all others) the producer's bindings are told to
  survive the end of their source (`Receiver.HoldEnd`) and the old connection is stopped: if the stop closes the physical receiver
  the bindings stay (silent) and nothing else of that receiver is touched, so a receiver shared with readers of other streams (the
  FFmpeg `#audio=auto` backend) keeps serving them while the dial runs, and a stream whose owner closed the shared receiver does not
  take the other stream's bindings with it. The successor is dialed and the bindings are attached to it. A format change retires the old admission and tells
  taps to renegotiate on the replacement session. An already-attached ordinary reader can finish on a still-fed compatible
  predecessor. A missing control parks its ordinary readers until it returns. Its taps receive terminal notification and can
  look up the current track. A failed replacement dial also ends the old observer generation. The predecessor is physically stopped exactly once. Microphone (backchannel) consumers count as
  demand for the whole migration, also after their producer-side sender is gone (BC removes it when its session ends), and a
  microphone attach to an incarnation whose replacement failed is refused like a video attach. If the replacement hands out one receiver for
  two controls, the attach that selected the second control is reported unavailable (no other control of the producer is
  substituted for it); a stale selection that the current connection no longer offers unambiguously ends the attach to that
  producer the same way (the predecessor's remaining media list is not resumed), so the newcomer is served by another source with
  the control it selected or fails explicitly. A failed
  replacement dial marks the incarnation unavailable to newcomers while it backs off; a stale media selection is mapped or refused. While a successor is negotiated
  (`replacing`) newcomers wait for it, they are never served from the predecessor.
- Runtime changes (API PUT/PATCH/DELETE, publishers, `Play`) to a stream that a livehls alias uses are refused (409) while
  livehls runs; change such a stream in the config file and restart (`examples/neolink_replacement/README.md`).
- A cold dial or a transport without a local interrupt is bounded only by its own deadlines; operations on that producer's
  transport wait for it (other producers, the registry and readers of cached tracks do not).
