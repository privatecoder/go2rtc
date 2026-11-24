package streams

import (
	"errors"
	"fmt"
)

// ErrProtected is returned by every operation that would change the source of
// a protected stream. The HTTP API maps it to 409.
var ErrProtected = errors.New("streams: stream is protected")

// ErrBusy is returned by Protect while a Play or an attach is in flight on the
// stream: such an operation could still dial a source after the protection
// returned. It cannot happen at startup, where Protect runs before any API.
var ErrBusy = errors.New("streams: stream has operations in flight")

// protect takes one protection hold, ordered against publisher registration
// and Play entry (both check under s.mu). It refuses while a Play or an attach
// is in flight. It may wait for s.mu, so it must never be called under the
// registry lock.
func (s *Stream) protect() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.plays.Load() > 0 || s.pending.Load() > 0 {
		return ErrBusy
	}
	s.protected.Add(1)
	return nil
}

// Protect takes one protection hold on the stream: while any hold exists its
// source can no longer be changed through any name (PUT/PATCH/DELETE,
// SetSource, linking another name to it, replacing it in the registry), no
// external or internal publisher can be added and it cannot be the destination
// of Play. Everything else, readers included, behaves as on an unprotected
// stream. It fails with ErrBusy when operations are in flight.
func (s *Stream) Protect() error { return s.protect() }

// Unprotect releases one hold taken with Protect (a failed start, a shutdown).
func (s *Stream) Unprotect() {
	if s.protected.Add(-1) < 0 {
		s.protected.Store(0)
	}
}

// Protected reports whether at least one hold exists.
func (s *Stream) Protected() bool { return s.protected.Load() > 0 }

// Protect resolves a configured stream by name and takes a protection hold on
// it. The registry lock is held only for the lookup and the final check: the
// hold itself may wait for a stream that is tearing a producer down, and that
// wait must not stall unrelated names.
func Protect(name string) (*Stream, error) {
	for attempt := 0; attempt < 3; attempt++ {
		streamsMu.Lock()
		stream := streams[name]
		streamsMu.Unlock()
		if stream == nil {
			return nil, fmt.Errorf("streams: stream %q not found", name)
		}
		if err := stream.protect(); err != nil {
			return nil, err
		}
		// the name may have been re-pointed while we waited for the stream
		streamsMu.Lock()
		same := streams[name] == stream
		streamsMu.Unlock()
		if same {
			return stream, nil
		}
		stream.Unprotect()
	}
	return nil, fmt.Errorf("streams: stream %q keeps changing", name)
}

// protectedNameLocked reports whether the name currently resolves to a
// protected stream. streamsMu must be held.
func protectedNameLocked(name string) bool {
	stream := streams[name]
	return stream != nil && stream.Protected()
}
