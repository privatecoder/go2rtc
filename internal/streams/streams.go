package streams

import (
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/rs/zerolog"
)

func init() {
	// The registry routes are registered by the API right before its listeners
	// start (the API module initialises first), so a request that arrives while
	// the streams are still loading reaches apiStreams, which answers 503, and
	// not the static fallback (404). The module's own Init registers them if
	// the API did not (no API listener configured or the module list differs).
	api.BeforeListen(registerAPI)
}

var registerOnce sync.Once

func registerAPI() {
	registerOnce.Do(func() {
		api.HandleFunc("api/streams", apiStreams)
		api.HandleFunc("api/streams.dot", apiStreamsDOT)
		api.HandleFunc("api/preload", apiPreload)
		api.HandleFunc("api/schemes", apiSchemes)
	})
}

func Init() {
	var cfg struct {
		Streams map[string]any    `yaml:"streams"`
		Publish map[string]any    `yaml:"publish"`
		Preload map[string]string `yaml:"preload"`
	}

	app.LoadConfig(&cfg)

	log = app.GetLogger("streams")

	load(cfg.Streams)

	// normally already registered by the API before it listened (see init)
	registerAPI()

	if cfg.Publish == nil && cfg.Preload == nil {
		return
	}

	time.AfterFunc(time.Second, func() {
		// range for nil map is OK
		for name, dst := range cfg.Publish {
			if stream := Get(name); stream != nil {
				Publish(stream, dst)
			}
		}
		for name, rawQuery := range cfg.Preload {
			if err := AddPreload(name, rawQuery); err != nil {
				log.Error().Err(err).Caller().Send()
			}
		}
	})
}

// load creates the configured streams, then runs the OnLoaded hooks, and only
// then opens the registry-mutating API: nothing can change a configured stream
// between its creation and the hooks (the livehls protection).
func load(cfg map[string]any) {
	streamsMu.Lock()
	for name, item := range cfg {
		streams[name] = NewStream(item)
	}
	streamsMu.Unlock()

	hooksMu.Lock()
	hooks := loadedHooks
	loaded = true
	hooksMu.Unlock()
	for _, hook := range hooks {
		hook()
	}
	ready.Store(true)
}

var (
	hooksMu     sync.Mutex
	loadedHooks []func()
	loaded      bool
	// ready is set once the configured streams exist and every hook ran; until
	// then the registry-mutating API answers 503
	ready atomic.Bool
)

// OnLoaded registers a function that runs after the configured streams were
// created and before the streams API can serve a request. A hook registered
// after that point runs immediately.
func OnLoaded(hook func()) {
	hooksMu.Lock()
	if !loaded {
		loadedHooks = append(loadedHooks, hook)
		hooksMu.Unlock()
		return
	}
	hooksMu.Unlock()
	hook()
}

// ErrNotReady is the API answer (503) while the streams are still loading.
var ErrNotReady = errors.New("streams: not ready")

func New(name string, sources ...string) (*Stream, error) {
	streamsMu.Lock()
	protected := protectedNameLocked(name)
	streamsMu.Unlock()
	if protected {
		return nil, ErrProtected
	}

	for _, source := range sources {
		if !HasProducer(source) {
			return nil, errors.New("streams: source not supported")
		}

		if err := Validate(source); err != nil {
			return nil, err
		}
	}

	stream := NewStream(sources)

	streamsMu.Lock()
	defer streamsMu.Unlock()
	// checked again under the lock that makes the replacement
	if protectedNameLocked(name) {
		return nil, ErrProtected
	}
	streams[name] = stream

	return stream, nil
}

// errNameChanged: the name was re-pointed while a PATCH waited for the stream.
var errNameChanged = errors.New("streams: name changed")

// Patch links or changes the source of a name. A name that was replaced while
// the change waited for its stream is resolved again.
func Patch(name string, source string) (*Stream, error) {
	for attempt := 0; ; attempt++ {
		stream, err := patchOnce(name, source)
		if errors.Is(err, errNameChanged) && attempt < 3 {
			continue
		}
		return stream, err
	}
}

func patchOnce(name string, source string) (*Stream, error) {
	streamsMu.Lock()
	defer streamsMu.Unlock()

	// check if source links to some stream name from go2rtc
	if u, err := url.Parse(source); err == nil && u.Scheme == "rtsp" && len(u.Path) > 1 {
		rtspName := u.Path[1:]
		if stream, ok := streams[rtspName]; ok {
			if streams[name] != stream {
				// a protected stream neither gets another name nor loses one
				if stream.Protected() || protectedNameLocked(name) {
					return nil, ErrProtected
				}
				// link (alias) streams[name] to streams[rtspName]
				streams[name] = stream
			}
			return stream, nil
		}
	}

	if stream, ok := streams[source]; ok {
		if name != source {
			if streams[name] != stream && (stream.Protected() || protectedNameLocked(name)) {
				return nil, ErrProtected
			}
			// link (alias) streams[name] to streams[source]
			streams[name] = stream
		}
		return stream, nil
	}

	// check if src has supported scheme
	if !HasProducer(source) {
		return nil, errors.New("streams: source not supported")
	}

	if err := Validate(source); err != nil {
		return nil, err
	}

	// check an existing stream with this name
	if stream, ok := streams[name]; ok {
		// The registry lock is not held while the stream's own lock is awaited
		// (it can be busy with a producer teardown). The protection check and
		// the change are one step inside SetSource, ordered against Protect.
		streamsMu.Unlock()
		// the name must still resolve to this stream at the moment of the change
		// (checked under the stream's lock, ordered against Protect and against a
		// concurrent PUT that replaces the name)
		err := stream.setSourceIf(source, func() (bool, func()) {
			streamsMu.Lock()
			if streams[name] != stream {
				streamsMu.Unlock()
				return false, nil
			}
			return true, streamsMu.Unlock // held until the URLs are written
		})
		streamsMu.Lock() // the deferred Unlock releases it
		if err != nil {
			return nil, err
		}
		return stream, nil
	}

	// create new stream with this name
	stream := NewStream(source)
	streams[name] = stream
	return stream, nil
}

func GetOrPatch(query url.Values) (*Stream, error) {
	// check if src param exists
	source := query.Get("src")
	if source == "" {
		return nil, errors.New("streams: source empty")
	}

	// check if src is stream name
	if stream := Get(source); stream != nil {
		return stream, nil
	}

	// check if name param provided
	if name := query.Get("name"); name != "" {
		return Patch(name, source)
	}

	// return new stream with src as name
	return Patch(source, source)
}

var log zerolog.Logger

// streams map

var streams = map[string]*Stream{}
var streamsMu sync.Mutex

func Get(name string) *Stream {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	return streams[name]
}

// Delete removes a name from the registry; a name that resolves to a protected
// stream is refused with ErrProtected.
func Delete(name string) error {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	if protectedNameLocked(name) {
		return ErrProtected
	}
	delete(streams, name)
	return nil
}

func GetAllNames() []string {
	streamsMu.Lock()
	names := make([]string, 0, len(streams))
	for name := range streams {
		names = append(names, name)
	}
	streamsMu.Unlock()
	return names
}

func GetAllSources() map[string][]string {
	// snapshot under the registry lock, ask the streams after releasing it: a
	// stream's own lock must never be waited for while the registry is held
	streamsMu.Lock()
	snapshot := make(map[string]*Stream, len(streams))
	for name, stream := range streams {
		snapshot[name] = stream
	}
	streamsMu.Unlock()

	sources := make(map[string][]string, len(snapshot))
	for name, stream := range snapshot {
		sources[name] = stream.Sources()
	}
	return sources
}
