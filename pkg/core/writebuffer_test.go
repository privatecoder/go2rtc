package core

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type flushPipe struct {
	*io.PipeWriter
	writing chan []byte
}

func (p *flushPipe) Write(b []byte) (int, error) {
	p.writing <- bytes.Clone(b)
	return p.PipeWriter.Write(b)
}

func TestWriteBufferCloseInterruptsBufferedFlush(t *testing.T) {
	b := NewWriteBuffer(nil)
	data := []byte("buffered fragment")
	_, err := b.Write(data)
	require.NoError(t, err)

	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	sink := &flushPipe{PipeWriter: writer, writing: make(chan []byte, 1)}
	written := make(chan struct{})
	go func() { _, _ = b.WriteTo(sink); close(written) }()
	select {
	case fragment := <-sink.writing:
		require.Equal(t, data, fragment)
	case <-time.After(2 * time.Second):
		t.Fatal("buffered fragment never reached the sink")
	}

	stopped := make(chan struct{})
	go func() { _ = b.Close(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Close waited for the peer during buffered flush")
	}
	select {
	case <-written:
	case <-time.After(2 * time.Second):
		t.Fatal("WriteTo did not return")
	}
}
