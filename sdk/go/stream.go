package xbus

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"time"
)

const (
	streamWindowBytes = 256 << 10
	streamChunk       = 32 << 10
)

// StreamError preserves an XBUS error code across a stream boundary.
type StreamError int32

func (e StreamError) Error() string { return fmt.Sprintf("xbus: stream error %d", int32(e)) }

// DuplexStream is a pair of independently flow-controlled byte streams.
// One goroutine may read while another writes. Always Close a client stream.
type DuplexStream struct {
	session    *session
	id         uint64
	ctx        context.Context
	cancel     context.CancelCauseFunc
	outputOnly bool
	mux        *MuxSession
	accepted   bool // protected by mu, true after the initial mux WINDOW
	// Only a client owns the connection and its reader goroutine.
	pumpDone chan struct{}

	mu                 sync.Mutex
	data               bytes.Buffer
	credit             uint32
	nextIn, nextOut    uint32
	eof, finished      bool
	readable, writable chan struct{}
	readMu, writeMu    sync.Mutex
	closeOnce          sync.Once
}

func newStream(parent context.Context, s *session, id uint64) *DuplexStream {
	ctx, cancel := context.WithCancelCause(parent)
	return &DuplexStream{session: s, id: id, ctx: ctx, cancel: cancel,
		readable: make(chan struct{}, 1), writable: make(chan struct{}, 1)}
}

// Context is cancelled on failure, cancellation or release of the stream.
func (d *DuplexStream) Context() context.Context { return d.ctx }

func signalReady(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Only the connection reader calls feed. It must never wait for the application
// to consume data, since WINDOW frames for both directions use the same socket.
func (d *DuplexStream) feed(f frame) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx.Err() != nil {
		return nil
	}
	if f.id != d.id || f.kind != streamError && f.get(errorCode) != nil {
		return errProtocol
	}
	window, chunk := uint32(streamWindowBytes), streamChunk
	if d.mux != nil {
		window, chunk = muxWindow, muxChunk
		if !d.accepted && f.kind != streamCancel && f.kind != streamError {
			if f.kind != streamWindow || f.streamValue != window {
				return errProtocol
			}
			d.accepted = true
		}
	}
	switch f.kind {
	case streamWindow:
		if f.streamValue == 0 || f.streamValue > window-d.credit {
			return errProtocol
		}
		d.credit += f.streamValue
		signalReady(d.writable)
	case streamData:
		if d.outputOnly {
			return StreamError(NotSupported)
		}
		b := f.get(body)
		if d.eof || f.streamValue != d.nextIn || len(b) == 0 || len(b) > chunk || d.data.Len()+len(b) > int(window) {
			return errProtocol
		}
		d.nextIn++
		d.data.Write(b)
		signalReady(d.readable)
	case streamEnd:
		if d.eof || f.streamValue != d.nextIn {
			return errProtocol
		}
		d.eof = true
		signalReady(d.readable)
	case streamCancel:
		d.cancel(context.Canceled)
	case streamError:
		d.cancel(remoteError(f))
	default:
		return errProtocol
	}
	return nil
}

func remoteError(f frame) error {
	code := int64(f.number(errorCode))
	if code == 0 || int64(int32(code)) != code {
		return errProtocol
	}
	return StreamError(code)
}

func (d *DuplexStream) send(kind uint16, value uint32, b []byte) error {
	f := frame{kind: kind, id: d.id, streamValue: value}
	f.set(body, b)
	if d.mux != nil {
		return d.mux.send(d, f)
	}
	if err := d.session.sendModule(f); err != nil {
		d.cancel(err)
		d.session.Close() // a partial frame invalidates the connection
		return err
	}
	return nil
}

// Read returns io.EOF once the peer has finished and all bytes have been read.
func (d *DuplexStream) Read(p []byte) (int, error) { return d.ReadContext(d.ctx, p) }

// ReadContext limits one wait. A timeout leaves the stream usable.
func (d *DuplexStream) ReadContext(ctx context.Context, p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	d.readMu.Lock()
	defer d.readMu.Unlock()
	for {
		if err := context.Cause(d.ctx); err != nil {
			return 0, err
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		d.mu.Lock()
		n, _ := d.data.Read(p)
		eof := d.eof
		d.mu.Unlock()
		if n > 0 {
			if !eof {
				return n, d.send(streamWindow, uint32(n), nil)
			}
			return n, nil
		}
		if eof {
			return 0, io.EOF
		}
		select {
		case <-d.readable:
		case <-d.ctx.Done():
		case <-ctx.Done():
		}
	}
}

// Write sends binary data in chunks and waits for peer credit.
func (d *DuplexStream) Write(p []byte) (int, error) { return d.WriteContext(d.ctx, p) }

// WriteContext limits waiting for credit. On error only p[:n] has been sent.
func (d *DuplexStream) WriteContext(ctx context.Context, p []byte) (int, error) {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	chunk := streamChunk
	if d.mux != nil {
		chunk = muxChunk
	}
	n := 0
	for n < len(p) {
		if err := context.Cause(d.ctx); err != nil {
			return n, err
		}
		if err := ctx.Err(); err != nil {
			return n, err
		}
		d.mu.Lock()
		if d.finished {
			d.mu.Unlock()
			return n, io.ErrClosedPipe
		}
		size := min(len(p)-n, chunk, int(d.credit))
		d.credit -= uint32(size)
		d.mu.Unlock()
		if size == 0 {
			timer := time.NewTimer(10 * time.Second)
			select {
			case <-d.writable:
			case <-d.ctx.Done():
			case <-ctx.Done():
			case <-timer.C:
				return n, context.DeadlineExceeded
			}
			timer.Stop()
			continue
		}
		if err := d.send(streamData, d.nextOut, p[n:n+size]); err != nil {
			return n, err
		}
		d.nextOut++
		n += size
	}
	return n, nil
}

// CloseWrite sends END without closing the receiving direction.
func (d *DuplexStream) CloseWrite() error {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	if err := context.Cause(d.ctx); err != nil {
		return err
	}
	d.mu.Lock()
	if d.finished {
		d.mu.Unlock()
		return nil
	}
	d.finished = true
	d.mu.Unlock()
	return d.send(streamEnd, d.nextOut, nil)
}

// Cancel stops both directions and wakes blocked readers and writers.
func (d *DuplexStream) Cancel() error { return d.Close() }

// Close releases an opened stream and cancels it if still active.
func (d *DuplexStream) Close() (err error) {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		active := !d.eof || !d.finished
		d.mu.Unlock()
		send := active && d.ctx.Err() == nil
		d.cancel(context.Canceled)
		if d.mux != nil {
			if send {
				err = d.mux.control(frame{kind: streamCancel, id: d.id})
			}
			if d.mux.handler == nil {
				d.mux.release(d)
			}
			return
		}
		if send {
			err = d.send(streamCancel, 0, nil)
		}
		if d.pumpDone != nil {
			d.session.Close()
			<-d.pumpDone
		}
	})
	return err
}
