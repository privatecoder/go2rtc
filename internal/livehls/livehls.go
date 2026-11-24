// Package livehls serves selected go2rtc streams as plain live HLS (fMP4,
// hvc1/avc1, no audio) on a private listener, one presentation per configured
// alias. It attaches as one more consumer of the existing stream and never
// causes an additional source connection.
package livehls

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/rs/zerolog"
)

// Timer is a cancelable timer.
type Timer interface{ Stop() bool }

// Clock is the injected time source.
type Clock interface {
	Now() time.Time
	AfterFunc(d time.Duration, f func()) Timer
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
func (realClock) AfterFunc(d time.Duration, f func()) Timer {
	return time.AfterFunc(d, f)
}

// Deps are the injectable operations of the service.
type Deps struct {
	// Protect resolves the configured stream by its exact registry key and takes
	// a protection hold on it (default streams.Protect); the module releases the
	// hold on a failed start and on Close.
	Protect func(name string) (*streams.Stream, error)
	// Attach/Detach add and remove the alias consumer (one Detach per successful Attach).
	Attach func(*streams.Stream, core.Consumer) error
	Detach func(*streams.Stream, core.Consumer)
	// NewSource builds the source of one attachment (default: an ordinary
	// consumer with a receiver tap, see source.go).
	NewSource sourceFactory
	Clock     Clock
	Token     func() (string, error)
	Listen    func(addr string) (net.Listener, error)
	Logger    zerolog.Logger

	// detachMu serializes this module's own consumer removals (default: one per service)
	detachMu *sync.Mutex

	// Scheme is the only supported source scheme (default "bc"; tests use a fake one).
	Scheme string

	// optional tuning, defaults apply when zero
	Limits      *queueLimits
	RetainBytes int // per-alias retained object budget
	MaxWriters  int // concurrent response bodies per alias
	WriteTime   time.Duration
}

func (d *Deps) fill() {
	if d.Protect == nil {
		d.Protect = streams.Protect
	}
	if d.Attach == nil {
		d.Attach = func(s *streams.Stream, c core.Consumer) error { return s.AddConsumer(c) }
	}
	if d.Detach == nil {
		d.Detach = func(s *streams.Stream, c core.Consumer) { s.RemoveConsumer(c) }
	}
	if d.NewSource == nil {
		d.NewSource = newTapSource
	}
	if d.detachMu == nil {
		d.detachMu = new(sync.Mutex)
	}
	if d.Scheme == "" {
		d.Scheme = "bc"
	}
	if d.Clock == nil {
		d.Clock = realClock{}
	}
	if d.Token == nil {
		d.Token = randomToken
	}
	if d.Listen == nil {
		d.Listen = func(addr string) (net.Listener, error) { return net.Listen("tcp", addr) }
	}
}

// randomToken is one opaque per-process token: 16 crypto-random bytes, hex.
func randomToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// Service is the HLS module: configuration, aliases and the private HTTP server.
type Service struct {
	cfg         *validated
	deps        Deps
	log         zerolog.Logger
	token       string
	limits      queueLimits
	retainBytes int
	maxWriters  int
	writeTime   time.Duration

	aliases map[string]*alias
	held    []*streams.Stream // protection holds, released by Close

	closed    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	unprotectOnce sync.Once

	ln  net.Listener
	srv *http.Server
}

// New validates the configuration and builds the service without any side
// effect: no listener, no attach, no timer, no goroutine.
func New(cfg Config, deps Deps) (*Service, error) {
	deps.fill()
	v, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	token, err := deps.Token()
	if err != nil {
		return nil, fmt.Errorf("livehls: token: %w", err)
	}

	s := &Service{
		cfg:         v,
		deps:        deps,
		log:         deps.Logger,
		token:       token,
		limits:      defaultLimits(),
		retainBytes: 64 << 20,
		maxWriters:  8,
		writeTime:   10 * time.Second,
		aliases:     map[string]*alias{},
		closed:      make(chan struct{}),
	}
	if deps.Limits != nil {
		s.limits = *deps.Limits
	}
	if deps.RetainBytes > 0 {
		s.retainBytes = deps.RetainBytes
	}
	if deps.MaxWriters > 0 {
		s.maxWriters = deps.MaxWriters
	}
	if deps.WriteTime > 0 {
		s.writeTime = deps.WriteTime
	}

	// Every alias protects its stream first (the source can then no longer
	// change, through any name, until the module is closed), then validates the
	// protected source: exactly one configured concrete source of the supported
	// scheme (bc://). The whole module is disabled otherwise, and the reason
	// never names the URL.
	fail := func(err error) (*Service, error) {
		s.unprotect()
		return nil, err
	}
	for name, ac := range v.Streams {
		stream, err := deps.Protect(ac.Stream)
		if err != nil || stream == nil {
			return fail(fmt.Errorf("livehls: alias %q: unknown stream", name))
		}
		s.held = append(s.held, stream)
		if err = validateStream(stream, deps.Scheme); err != nil {
			return fail(fmt.Errorf("livehls: alias %q: %w", name, err))
		}
		a, err := newAlias(s, name, ac, stream)
		if err != nil {
			return fail(err)
		}
		s.aliases[name] = a
	}
	return s, nil
}

// unprotect releases the protection holds this service took.
func (s *Service) unprotect() {
	for _, stream := range s.held {
		stream.Unprotect()
	}
	s.held = nil
}

// Handler is the HTTP handler of the private mux (for tests and the server).
func (s *Service) Handler() http.Handler { return http.HandlerFunc(s.serve) }

func (s *Service) isClosed() bool {
	select {
	case <-s.closed:
		return true
	default:
		return false
	}
}

// Start binds the listener, serves, and starts the warm aliases. A bind
// failure starts nothing.
func (s *Service) Start() error {
	ln, err := s.deps.Listen(s.cfg.Listen)
	if err != nil {
		// the cause is not wrapped: it can echo the configured address or name
		return errors.New("livehls: cannot listen on the configured address")
	}
	s.ln = ln
	s.srv = &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		// every request, `OPTIONS *` included, goes through the same peer/CORS rules
		DisableGeneralOptionsHandler: true,
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.log.Error().Err(err).Msg("[livehls] listener failed")
			// initiate the cleanup only: joining here would wait for this very
			// goroutine; the protection is released once the workers have joined
			s.shutdown()
			go func() {
				s.wg.Wait()
				s.unprotectOnce.Do(s.unprotect)
			}()
		}
	}()

	// every warm alias gets exactly one run, started once after the bind; a GET
	// that raced ahead and created a run already is not overwritten
	for _, a := range s.aliases {
		if a.cfg.Warm {
			a.mu.Lock()
			a.maybeStartLocked()
			a.mu.Unlock()
		}
	}
	return nil
}

// Addr returns the listening address (after Start).
func (s *Service) Addr() net.Addr {
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Close stops the listener, releases every alias (one RemoveConsumer per
// successful add) and joins all workers. It is safe to call repeatedly and
// after a listener failure.
func (s *Service) Close() {
	s.shutdown()
	s.wg.Wait()
	s.unprotectOnce.Do(s.unprotect)
}

// shutdown initiates the cleanup (idempotent) without joining anything, so it
// can also run on the serving goroutine itself.
func (s *Service) shutdown() {
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.srv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = s.srv.Shutdown(ctx)
			cancel()
		}
		for _, a := range s.aliases {
			a.mu.Lock()
			if a.timer != nil {
				a.timer.Stop()
				a.timer = nil
			}
			a.releaseLocked(a.now(), "shutdown")
			a.mu.Unlock()
		}
	})
}

// The module starts in two steps. Protect runs right after the streams module
// is initialised and before any other module can read or change a stream: it
// decodes and validates the configuration and protects every alias's stream.
// Init (late, after every source registrar) only starts the listener and the
// warm aliases of the service Protect built. A failed validation protects
// nothing and leaves Init with nothing to do.
var (
	early      *Service // built and protected by Protect, started by Init
	earlyDone  bool
	earlyMu    sync.Mutex
	earlyClose func() // releases the service (kept so the hold is always released)
)

func init() {
	// protection is installed inside streams.Init, after the configured
	// streams exist and before any API handler of the registry is reachable
	streams.OnLoaded(Protect)
}

// Protect is the early module step, see above.
func Protect() {
	earlyMu.Lock()
	defer earlyMu.Unlock()
	if earlyDone {
		return
	}
	earlyDone = true

	// the module list of the configuration still decides (the hook runs inside streams.Init)
	if app.Modules != nil && !slices.Contains(app.Modules, "livehls") {
		return
	}

	log := app.GetLogger("livehls")

	root := struct {
		LiveHLS Config `yaml:"livehls"`
	}{LiveHLS: defaultConfig()}
	if err := app.LoadConfigChecked(&root); err != nil {
		log.Error().Str("reason", safeConfigReason(err)).Msg("[livehls] invalid configuration, module disabled")
		return
	}
	if root.LiveHLS.Listen == "" {
		return
	}

	s, err := New(root.LiveHLS, Deps{Logger: log})
	if err != nil {
		log.Error().Str("reason", err.Error()).Msg("[livehls] invalid configuration, module disabled")
		return
	}
	early, earlyClose = s, s.Close
}

// Init is the late module entry point: start the service Protect built (running
// Protect first if the early step was not part of the module list).
func Init() {
	Protect()

	earlyMu.Lock()
	s := early
	early = nil
	earlyMu.Unlock()
	if s == nil {
		return
	}

	log := s.log
	if err := s.Start(); err != nil {
		log.Error().Str("reason", err.Error()).Msg("[livehls] start failed")
		s.Close()
		return
	}
	log.Info().Str("listen", s.Addr().String()).Int("aliases", len(s.aliases)).Msg("[livehls] started")
}

// Shutdown stops the service and releases its protection (for the process end and tests).
func Shutdown() {
	earlyMu.Lock()
	c := earlyClose
	earlyClose = nil
	early = nil
	earlyMu.Unlock()
	if c != nil {
		c()
	}
}
