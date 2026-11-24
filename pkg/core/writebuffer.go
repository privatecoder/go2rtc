package core

import (
	"bytes"
	"io"
	"net/http"
	"sync"
)

// WriteBuffer buffers output until Reset or WriteTo attaches a sink.
type WriteBuffer struct {
	io.Writer
	mu  sync.Mutex // serializes writes, flushes, and access to err
	err error

	stateMu sync.Mutex // lets Close interrupt the sink during any of those writes
	closed  bool
	done    chan struct{} // shared by waiters until the first error or Close
}

func NewWriteBuffer(wr io.Writer) *WriteBuffer {
	if wr == nil {
		wr = bytes.NewBuffer(nil)
	}
	return &WriteBuffer{Writer: wr}
}

func (w *WriteBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return 0, w.err
	}
	w.stateMu.Lock()
	closed := w.closed
	w.stateMu.Unlock()
	if closed {
		return 0, io.ErrClosedPipe
	}

	n, err := w.Writer.Write(p)
	if err != nil {
		w.fail(err)
	} else if f, ok := w.Writer.(http.Flusher); ok {
		f.Flush()
	}
	return n, err
}

func (w *WriteBuffer) WriteTo(wr io.Writer) (int64, error) {
	return w.WriteToWithPrefix(wr, nil)
}

// WriteToWithPrefix writes prefix as a separate message before any buffered or
// live data. Close can interrupt the sink as soon as it is attached.
func (w *WriteBuffer) WriteToWithPrefix(wr io.Writer, prefix []byte) (int64, error) {
	done, err := w.reset(wr, prefix)
	if err != nil {
		return 0, err
	}
	if done != nil {
		<-done
	}
	// The caller can release the sink when WriteTo returns. Join the last write
	// even when Close signalled completion while that write was still in flight.
	w.mu.Lock()
	defer w.mu.Unlock()
	return 0, w.err // TODO: fix counter
}

// Discard drops what was written but not yet handed to a writer (the buffer that
// WriteTo flushes first). It does nothing once a writer is attached.
func (w *WriteBuffer) Discard() {
	w.mu.Lock()
	if buf, ok := w.Writer.(*bytes.Buffer); ok {
		buf.Reset()
	}
	w.mu.Unlock()
}

// Rewrite replaces what was written but not yet handed to a writer by f's result
// (nothing happens once a writer is attached).
func (w *WriteBuffer) Rewrite(f func(data []byte) []byte) {
	w.mu.Lock()
	if buf, ok := w.Writer.(*bytes.Buffer); ok {
		data := bytes.Clone(buf.Bytes())
		buf.Reset()
		buf.Write(f(data))
	}
	w.mu.Unlock()
}

func (w *WriteBuffer) Close() error {
	w.stateMu.Lock()
	if w.closed {
		w.stateMu.Unlock()
		return nil
	}
	w.closed = true
	closer, _ := w.Writer.(io.Closer)
	w.notify()
	w.stateMu.Unlock()

	if closer != nil {
		return closer.Close()
	}
	return nil
}

func (w *WriteBuffer) Reset(wr io.Writer) {
	w.reset(wr, nil)
}

func (w *WriteBuffer) reset(wr io.Writer, prefix []byte) (<-chan struct{}, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.stateMu.Lock()
	if w.closed || w.err != nil {
		w.stateMu.Unlock()
		return nil, w.err
	}
	if w.done == nil {
		w.done = make(chan struct{})
	}
	done := w.done
	previous := w.Writer
	w.Writer = wr
	w.stateMu.Unlock()

	if len(prefix) > 0 {
		if _, err := wr.Write(prefix); err != nil {
			// An init-only reader can return EOF here. Leave buffered media
			// and the previous sink available for the next attachment.
			w.stateMu.Lock()
			w.Writer = previous
			w.stateMu.Unlock()
			return nil, err
		}
	}
	if buf, ok := previous.(*bytes.Buffer); ok && buf.Len() > 0 {
		if _, err := io.Copy(wr, buf); err != nil {
			w.fail(err)
		}
	}
	return done, nil
}

// fail records an output error while holding mu.
func (w *WriteBuffer) fail(err error) {
	w.err = err
	w.stateMu.Lock()
	w.notify()
	w.stateMu.Unlock()
}

// notify releases all waiters while holding stateMu.
func (w *WriteBuffer) notify() {
	if w.done != nil {
		close(w.done)
		w.done = nil
	}
}

// OnceBuffer will catch only first message
type OnceBuffer struct {
	buf []byte
}

func (o *OnceBuffer) Write(p []byte) (n int, err error) {
	if o.buf == nil {
		o.buf = p
	}
	return 0, io.EOF
}

func (o *OnceBuffer) WriteTo(w io.Writer) (n int64, err error) {
	return io.Copy(w, bytes.NewReader(o.buf))
}

func (o *OnceBuffer) Buffer() []byte {
	return o.buf
}

func (o *OnceBuffer) Len() int {
	return len(o.buf)
}
