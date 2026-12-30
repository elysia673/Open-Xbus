// Multiplexed binary streams over one ordered XBUS duplex stream.
// See sdk/mux.md for the shared Go/Rust wire contract.
package xbus

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"time"
)

const (
	muxHeader = 16
	muxWindow = 64 << 10
	muxChunk  = 16 << 10
	muxParams = 4096
	muxMax    = 256
)

// MuxHandler handles a logical stream. Request describes the outer OPEN;
// params belongs to this logical stream only. Handlers run concurrently.
type MuxHandler func(ctx context.Context, session Request, params json.RawMessage, stream *DuplexStream) error

type muxPacket struct {
	frame frame
	done  chan error
}

// MuxSession owns a single transport. Open is safe to call concurrently.
type MuxSession struct {
	request Request
	parent  *DuplexStream
	ctx     context.Context
	cancel  context.CancelCauseFunc
	limit   int
	handler MuxHandler
	out     chan muxPacket
	done    chan struct{}
	workers sync.WaitGroup
	mu      sync.Mutex
	last    uint64
	active  map[uint64]*DuplexStream
}

func newMux(p *DuplexStream, limit int, handler MuxHandler) *MuxSession {
	ctx, cancel := context.WithCancelCause(p.ctx)
	return &MuxSession{parent: p, ctx: ctx, cancel: cancel, limit: limit, handler: handler,
		out: make(chan muxPacket, 3*limit+16), done: make(chan struct{}), active: make(map[uint64]*DuplexStream)}
}

// OnMux registers an operation accepting up to limit simultaneous logical
// streams per session (1..256). Each stream has an independent 64 KiB window.
func (m *Module) OnMux(op string, limit int, h MuxHandler) error {
	if limit < 1 || limit > muxMax || h == nil {
		return StreamError(InvalidArg)
	}
	return m.OnStream(op, func(ctx context.Context, r Request, parent *DuplexStream) error {
		s := newMux(parent, limit, h)
		s.request = r
		s.run()
		return context.Cause(s.ctx)
	})
}

// OpenMux opens one physical stream. ctx controls the lifetime of the session.
// Call Close when done. limit is a local cap in the range 1..256.
func (c *Client) OpenMux(ctx context.Context, target, op string, params json.RawMessage, limit int) (*MuxSession, error) {
	if limit < 1 || limit > muxMax {
		return nil, StreamError(InvalidArg)
	}
	p, err := c.OpenStream(ctx, target, op, params)
	if err != nil {
		return nil, err
	}
	s := newMux(p, limit, nil)
	go s.run()
	return s, nil
}

func (s *MuxSession) Context() context.Context { return s.ctx }

func (s *MuxSession) Close() error {
	s.cancel(context.Canceled)
	<-s.done
	return nil
}

func (s *MuxSession) child(id uint64) *DuplexStream {
	d := newStream(s.ctx, nil, id)
	d.mux = s
	if s.handler != nil {
		d.accepted = true
		d.credit = muxWindow
	}
	s.active[id] = d
	return d
}

func (s *MuxSession) release(d *DuplexStream) {
	s.mu.Lock()
	delete(s.active, d.id)
	s.mu.Unlock()
}

// Open waits for the peer to admit a logical stream. ctx limits setup only.
// Always close the returned stream to release its slot.
func (s *MuxSession) Open(ctx context.Context, params json.RawMessage) (*DuplexStream, error) {
	if len(params) > muxParams {
		return nil, StreamError(TooLarge)
	}
	if len(params) > 0 && !json.Valid(params) {
		return nil, StreamError(InvalidArg)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	s.mu.Lock()
	if err := context.Cause(s.ctx); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	if len(s.active) >= s.limit || s.last == 0xffffffff {
		s.mu.Unlock()
		return nil, StreamError(Unavailable)
	}
	s.last++
	d := s.child(s.last)
	f := frame{kind: streamOpen, id: d.id}
	f.set(body, append([]byte(nil), params...))
	// Allocate and enqueue under the same lock to preserve monotonic IDs.
	err := s.control(f)
	s.mu.Unlock()
	if err == nil {
		select {
		case <-d.writable:
			return d, nil
		case <-ctx.Done():
			err = ctx.Err()
		case <-d.ctx.Done():
			err = context.Cause(d.ctx)
		}
	}
	d.Close()
	return nil, err
}

// Control frames must never block the transport reader. A peer that floods
// the bounded queue can only terminate its own session.
func (s *MuxSession) control(f frame) error {
	select {
	case s.out <- muxPacket{frame: f}:
		return nil
	case <-s.ctx.Done():
		return context.Cause(s.ctx)
	default:
		s.cancel(StreamError(Unavailable))
		return StreamError(Unavailable)
	}
}

// One pending chunk per writer. On completion the next chunk rejoins the
// tail of the FIFO, behind other streams and control messages.
func (s *MuxSession) send(d *DuplexStream, f frame) error {
	p := muxPacket{frame: f, done: make(chan error, 1)}
	// The caller may return on cancellation before the writer consumes it.
	fbody := f.get(body)
	if len(fbody) > 0 {
		p.frame.set(body, append([]byte(nil), fbody...))
	}
	select {
	case <-d.ctx.Done():
		return context.Cause(d.ctx)
	case s.out <- p:
	}
	select {
	case err := <-p.done:
		return err
	case <-d.ctx.Done():
		return context.Cause(d.ctx)
	}
}

func encodeMux(f frame) []byte {
	b := make([]byte, muxHeader, muxHeader+len(f.get(body)))
	copy(b, "XM\x01")
	b[3] = byte(f.kind)
	be.PutUint32(b[4:], uint32(f.id))
	value := f.streamValue
	if f.kind == streamError {
		value = uint32(f.number(errorCode))
	}
	be.PutUint32(b[8:], value)
	be.PutUint32(b[12:], uint32(len(f.get(body))))
	return append(b, f.get(body)...)
}

func readMux(r io.Reader) (frame, error) {
	var h [muxHeader]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return frame{}, err
	}
	f := frame{kind: uint16(h[3]), id: uint64(be.Uint32(h[4:])), streamValue: be.Uint32(h[8:])}
	n := be.Uint32(h[12:])
	if string(h[:3]) != "XM\x01" || (f.id == 0) != (f.kind == ping) {
		return frame{}, errProtocol
	}
	switch f.kind {
	case streamOpen:
		if n > muxParams || f.streamValue != 0 {
			return frame{}, errProtocol
		}
	case streamData:
		if n == 0 || n > muxChunk {
			return frame{}, errProtocol
		}
	case streamError:
		if n != 0 || int32(f.streamValue) >= 0 {
			return frame{}, errProtocol
		}
		f.set(errorCode, be.AppendUint64(nil, uint64(int64(int32(f.streamValue)))))
	case streamEnd, streamWindow:
		if n != 0 {
			return frame{}, errProtocol
		}
	case ping, streamCancel:
		if n != 0 || f.streamValue != 0 {
			return frame{}, errProtocol
		}
	default:
		return frame{}, errProtocol
	}
	if n != 0 {
		b := make([]byte, n)
		if _, err := io.ReadFull(r, b); err != nil {
			return frame{}, err
		}
		f.set(body, b)
	}
	return f, nil
}

func (s *MuxSession) writeLoop() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for s.ctx.Err() == nil {
		var p muxPacket
		select {
		case <-s.ctx.Done():
			return
		case p = <-s.out:
		case <-ticker.C:
			s.mu.Lock()
			idle := len(s.active) == 0
			s.mu.Unlock()
			if idle {
				continue
			}
			p.frame.kind = ping
		}
		_, err := s.parent.WriteContext(s.ctx, encodeMux(p.frame))
		if p.done != nil {
			p.done <- err
		}
		if err != nil {
			s.cancel(err)
			return
		}
	}
}

func (s *MuxSession) run() {
	defer close(s.done)
	s.workers.Add(1)
	go func() { defer s.workers.Done(); s.writeLoop() }()
	// Wake Read even when a local Close or a writer failure ends the session.
	stop := context.AfterFunc(s.ctx, func() { s.parent.Close() })
	for s.ctx.Err() == nil {
		f, err := readMux(s.parent)
		if err == nil {
			err = s.receive(f)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			s.cancel(err)
			break
		}
	}
	stop()
	s.parent.Close()
	s.workers.Wait()
}

func (s *MuxSession) reject(id uint64, code int32) error {
	if code >= 0 {
		code = Internal
	}
	f := frame{id: id, kind: streamError}
	f.set(errorCode, be.AppendUint64(nil, uint64(int64(code))))
	return s.control(f)
}

func (s *MuxSession) receive(f frame) error {
	if f.kind == ping {
		return nil
	}
	s.mu.Lock()
	if f.kind == streamOpen {
		if s.handler == nil || f.id != s.last+1 {
			s.mu.Unlock()
			return errProtocol
		}
		s.last = f.id
		if len(s.active) >= s.limit {
			s.mu.Unlock()
			return s.reject(f.id, Unavailable)
		}
		if b := f.get(body); len(b) > 0 && !json.Valid(b) {
			s.mu.Unlock()
			return s.reject(f.id, InvalidArg)
		}
		d := s.child(f.id)
		s.mu.Unlock()
		if err := s.control(frame{id: f.id, kind: streamWindow, streamValue: muxWindow}); err != nil {
			return err
		}
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			defer s.release(d)
			defer d.cancel(context.Canceled)
			err := invokeStream(func(d *DuplexStream) error {
				r := s.request
				r.Body = append(json.RawMessage(nil), r.Body...)
				return s.handler(d.ctx, r, f.get(body), d)
			}, d)
			if d.ctx.Err() == nil {
				if err == nil {
					_ = d.CloseWrite()
				} else {
					_ = s.reject(d.id, streamCode(err))
				}
			}
		}()
		return nil
	}
	d := s.active[f.id]
	last := s.last
	s.mu.Unlock()
	if f.id > last {
		return errProtocol
	}
	if d != nil {
		if err := d.feed(f); err != nil {
			d.cancel(err)
			return s.reject(f.id, streamCode(err))
		}
	}
	return nil
}
