package streams

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// The borrowed receiver remains usable during a failed redial. Observers of
// the failed stream must renegotiate, while ordinary readers on both streams
// can still receive the shared source until its replacement is committed.
func TestFailedRedialRetiresOnlyTheBorrowersTap(t *testing.T) {
	isolateRegistry(t, "tapretry")
	m := video("video", core.CodecH265)
	shared := core.NewReceiver(m, m.Codecs[0])
	publisher := newReconConn(m)
	publisher.fixed = shared
	owner := NewStream(nil)
	require.NoError(t, owner.AddProducer(publisher))
	other := &protReader{}
	require.NoError(t, owner.AddConsumer(other))
	defer owner.RemoveConsumer(other)

	first, last := newReconConn(m), newReconConn(m)
	first.fixed = shared
	next := &sharedConn{c: last}
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	var calls atomic.Int32
	HandleFunc("tapretry", func(string) (core.Producer, error) {
		switch calls.Add(1) {
		case 1:
			return &sharedConn{c: first}, nil
		case 2:
			return nil, errors.New("offline")
		default:
			<-resume
			return next, nil
		}
	})
	s := NewStream("tapretry://fixture")
	ordinary := &protReader{}
	require.NoError(t, s.AddConsumer(ordinary))
	defer s.RemoveConsumer(ordinary)
	defer release()
	p := s.producerList()[0]
	binding := getTrackOf(t, p, m)
	ended := make(chan *core.Receiver, 1)
	cancel := binding.Observe(nil, func(next *core.Receiver) { ended <- next })
	defer cancel()
	first.drop()
	select {
	case successor := <-ended:
		require.Nil(t, successor, "the failed dial has no successor")
	case <-time.After(3 * time.Second):
		t.Fatal("tap did not receive the failed redial")
	}
	require.True(t, binding.Terminal(), "an admission still holding the predecessor must retry")

	send(shared, 7)
	require.Eventually(t, func() bool {
		return bytes.Equal(ordinary.payloads(), []byte{7}) && bytes.Equal(other.payloads(), []byte{7})
	}, time.Second, time.Millisecond)

	// The retry timer commits a new receiver. The binding accepts new taps
	// again and the sender on the independent stream keeps its own source.
	release()
	waitConn(t, p, next)
	observed := make(chan byte, 2)
	fresh := getTrackOf(t, p, m)
	cancelFresh := fresh.Observe(func(pkt *core.Packet) { observed <- pkt.Payload[0] }, nil)
	defer cancelFresh()
	send(shared, 8)
	send(last.track(m.ID, m.Codecs[0].Name), 42)
	select {
	case b := <-observed:
		require.Equal(t, byte(42), b)
	case <-time.After(time.Second):
		t.Fatal("tap admitted after recovery received no packet")
	}
	require.Eventually(t, func() bool {
		return bytes.Equal(ordinary.payloads(), []byte{7, 42}) && bytes.Equal(other.payloads(), []byte{7, 8})
	}, time.Second, time.Millisecond)
}

// A non-closing connection borrows another publisher's HEVC receiver. Its
// replacement offers AVC. Both already-attached HEVC senders keep their old
// bytes, while the borrower's old binding rejects new taps and admissions.
func TestNonClosingCodecChangePreservesExistingOrdinarySenders(t *testing.T) {
	for _, recover := range []bool{false, true} {
		name := "last HEVC reader leaves"
		if recover {
			name = "HEVC returns"
		}
		t.Run(name, func(t *testing.T) {
			isolateRegistry(t, "retirefmt")
			hevc, avc := rawVideo(core.CodecH265, ""), rawVideo(core.CodecH264, "")
			physical := core.NewReceiver(hevc, hevc.Codecs[0])
			first, changed, restored := newReconConn(hevc), newReconConn(avc), newReconConn(hevc)
			first.fixed = physical
			HandleFunc("retirefmt", connQueue(first, changed, restored))
			other := NewStream(nil)
			require.NoError(t, other.AddProducer(first))
			independent := &protReader{}
			require.NoError(t, other.AddConsumer(independent))
			defer other.RemoveConsumer(independent)
			borrower := NewStream("retirefmt://fixture")
			reader := &protReader{}
			require.NoError(t, borrower.AddConsumer(reader))
			t.Cleanup(func() { borrower.RemoveConsumer(reader) })
			p := borrower.producerList()[0]
			binding := getTrackOf(t, p, hevc)
			ended := make(chan *core.Receiver, 1)
			cancel := binding.Observe(nil, func(next *core.Receiver) { ended <- next })
			defer cancel()
			send(physical, 6)
			first.drop()
			waitConn(t, p, changed)
			require.True(t, binding.Terminal())
			select {
			case successor := <-ended:
				require.Nil(t, successor)
			default:
				t.Fatal("missing terminal notification for the retired HEVC format")
			}
			fresh := &codecReader{&protReader{}, core.CodecH264}
			require.NoError(t, borrower.AddConsumer(fresh))
			defer borrower.RemoveConsumer(fresh)
			send(physical, 7)
			send(changed.track("", core.CodecH264), 42)
			require.Eventually(t, func() bool {
				return bytes.Equal(reader.payloads(), []byte{6, 7}) && bytes.Equal(independent.payloads(), []byte{6, 7}) &&
					bytes.Equal(fresh.payloads(), []byte{42})
			}, time.Second, time.Millisecond)
			if recover {
				changed.drop()
				waitConn(t, p, restored)
				send(restored.track("", core.CodecH265), 11)
				send(physical, 8)
				require.Eventually(t, func() bool {
					return bytes.Equal(reader.payloads(), []byte{6, 7, 11}) && bytes.Equal(independent.payloads(), []byte{6, 7, 8})
				}, time.Second, time.Millisecond)
				require.True(t, binding.Terminal(), "a stale admission still sees the retired binding")
			} else {
				borrower.RemoveConsumer(reader)
				p.mu.Lock()
				slots := len(p.receivers)
				p.mu.Unlock()
				require.Equal(t, 1, slots, "only the current AVC slot is retained")
			}
		})
	}
}

// SETUP failed during reconnect but succeeds when the tap renegotiates.
// Some producers return their same still-live receiver on that second call.
func TestTapCanRenegotiateAParkedReceiverAfterSetupRecovers(t *testing.T) {
	isolateRegistry(t, "tapsetup")
	m := video("video", core.CodecH265)
	old, next := newReconConn(m), newReconConn(m)
	old.fixed = core.NewReceiver(m, m.Codecs[0])
	next.fixed, next.failName = old.fixed, core.CodecH265
	HandleFunc("tapsetup", connQueue(old, next))
	s := NewStream("tapsetup://fixture")
	reader := &protReader{}
	require.NoError(t, s.AddConsumer(reader))
	defer s.RemoveConsumer(reader)
	p := s.producerList()[0]
	binding := getTrackOf(t, p, m)
	ended := make(chan *core.Receiver, 1)
	cancel := binding.Observe(nil, func(next *core.Receiver) { ended <- next })
	defer cancel()
	old.drop()
	waitConn(t, p, next)
	select {
	case successor := <-ended:
		require.Nil(t, successor)
	default:
		t.Fatal("no notification after SETUP failed")
	}
	next.mu.Lock()
	next.failName = ""
	next.mu.Unlock()
	fresh := getTrackOf(t, p, m)
	var packets atomic.Int32
	cancelFresh := fresh.Observe(func(*core.Packet) { packets.Add(1) }, nil)
	defer cancelFresh()
	send(next.fixed, 42)
	require.EqualValues(t, 1, packets.Load(), "the tap received an unavailable binding")
	require.Eventually(t, func() bool { return bytes.Equal(reader.payloads(), []byte{42}) }, time.Second, time.Millisecond)
}
