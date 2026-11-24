package streams

import (
	"encoding/json"
	"sync"
	"sync/atomic"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type Stream struct {
	producers []*Producer
	consumers []core.Consumer
	mu        sync.Mutex
	pending   atomic.Int32

	protected atomic.Int32 // number of holds, see protect.go
	plays     atomic.Int32 // Play calls in flight (Protect refuses while any exists)
}

func NewStream(source any) *Stream {
	switch source := source.(type) {
	case string:
		return &Stream{
			producers: []*Producer{NewProducer(source)},
		}
	case []string:
		s := new(Stream)
		for _, str := range source {
			s.producers = append(s.producers, NewProducer(str))
		}
		return s
	case []any:
		s := new(Stream)
		for _, src := range source {
			str, ok := src.(string)
			if !ok {
				log.Error().Msgf("[stream] NewStream: Expected string, got %v", src)
				continue
			}
			s.producers = append(s.producers, NewProducer(str))
		}
		return s
	case map[string]any:
		return NewStream(source["url"])
	case nil:
		return new(Stream)
	default:
		panic(core.Caller())
	}
}

func (s *Stream) Sources() []string {
	producers := s.producerList()
	sources := make([]string, 0, len(producers))
	for _, prod := range producers {
		sources = append(sources, prod.URL())
	}
	return sources
}

// consumerList returns a snapshot of the consumers.
func (s *Stream) consumerList() []core.Consumer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]core.Consumer(nil), s.consumers...)
}

// producerList returns a snapshot of the producers: the list is changed by
// publisher registration and removal, so it is never ranged over unlocked. The
// lock is held only for the copy.
func (s *Stream) producerList() []*Producer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*Producer(nil), s.producers...)
}

// SetSource changes the source of every producer. The protection check and the
// change are one step under the stream's metadata lock, so a hold taken by
// Protect cannot slip in between; only leaf locks are taken inside.
func (s *Stream) SetSource(source string) error { return s.setSourceIf(source, nil) }

// testHookBeforeURLCommit lets tests run code between the validation of a PATCH and
// its URL commit (a PUT started there must wait for the commit).
var testHookBeforeURLCommit func()

// setSourceIf is SetSource with a name check that is part of the SAME metadata
// operation: valid (if not nil) validates the name -> stream mapping and returns
// with the registry lock HELD (done releases it), so a PUT or DELETE cannot slip
// in between the validation and the URL commit. Only leaf locks are taken inside
// (the URL locks of the producers): no transport work happens under the registry
// lock. Order: stream lock, then registry lock; nothing takes them the other way round.
func (s *Stream) setSourceIf(source string, valid func() (ok bool, done func())) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Protected() {
		return ErrProtected
	}
	if valid != nil {
		ok, done := valid()
		if !ok {
			return errNameChanged
		}
		defer done()
	}
	if testHookBeforeURLCommit != nil {
		testHookBeforeURLCommit()
	}
	for _, prod := range s.producers {
		prod.SetSource(source)
	}
	return nil
}

func (s *Stream) RemoveConsumer(cons core.Consumer) {
	_ = cons.Stop()

	s.mu.Lock()
	for i, consumer := range s.consumers {
		if consumer == cons {
			s.consumers = append(s.consumers[:i], s.consumers[i+1:]...)
			break
		}
	}
	s.mu.Unlock()

	s.stopProducers()
}

// AddProducer registers an external publisher. A protected stream refuses it
// (ErrProtected) before anything is changed.
func (s *Stream) AddProducer(prod core.Producer) error {
	producer := &Producer{conn: prod, state: stateExternal, url: "external"}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Protected() {
		return ErrProtected
	}
	s.producers = append(s.producers, producer)
	return nil
}

func (s *Stream) RemoveProducer(prod core.Producer) {
	var removed *Producer
	s.mu.Lock()
	for i, producer := range s.producers {
		// the connection is read under the producer's state lock (order: s.mu, then p.mu)
		if producer.currentConn() == prod {
			s.producers = append(s.producers[:i], s.producers[i+1:]...)
			removed = producer
			break
		}
	}
	s.mu.Unlock()

	// the publisher's tracks are gone from the stream: its readers end and the
	// per-track relays leave the physical receivers (nothing is retained)
	if removed != nil {
		removed.releaseBindings()
	}
}

func (s *Stream) stopProducers() {
	if s.pending.Load() > 0 {
		log.Trace().Msg("[streams] skip stop pending producer")
		return
	}

	// The stream's lock is held only for the snapshot: a producer that has to be
	// disposed waits for its own transport (a SETUP or a Stop in flight) outside
	// it, so attaches, publisher changes and the registry are never stalled by it.
	// The decision is made again right before the disposal, atomically with the
	// admission of readers (Producer.hold), and with the pending count.
	for _, producer := range s.producerList() {
		producer.stopIfIdle(func() bool { return s.pending.Load() == 0 })
	}
}

func (s *Stream) MarshalJSON() ([]byte, error) {
	var info = struct {
		Producers []*Producer     `json:"producers"`
		Consumers []core.Consumer `json:"consumers"`
	}{
		Producers: s.producerList(),
		Consumers: s.consumerList(),
	}
	return json.Marshal(info)
}
