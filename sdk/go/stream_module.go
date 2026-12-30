package xbus

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
)

// StreamHandler handles one OPEN. Request.Body holds the JSON parameters.
// Returning nil ends output. Return StreamError to send an XBUS error code.
type StreamHandler func(context.Context, Request, *DuplexStream) error

// OnStream registers a binary duplex operation. Stream handlers run concurrently
// with each other and RPC handlers, independently of the RPC worker pool.
func (m *Module) OnStream(op string, h StreamHandler) error {
	return m.register(op, operationHandler{stream: h})
}

// OnOutput registers a download or subscription that rejects incoming data.
func (m *Module) OnOutput(op string, h func(context.Context, Request, io.Writer) error) error {
	if h == nil {
		return errors.New("xbus: nil output handler")
	}
	return m.register(op, operationHandler{
		outputOnly: true,
		stream:     func(ctx context.Context, r Request, d *DuplexStream) error { return h(ctx, r, d) },
	})
}

// EnableLargeReplies enables windowed JSON responses up to 16 MiB to compatible
// callers. Registering a stream operation also enables this capability.
func (m *Module) EnableLargeReplies() { m.streamsEnabled = true }

type streamSet struct {
	ctx    context.Context
	cancel context.CancelFunc
	s      *session
	mu     sync.Mutex
	active map[uint64]*DuplexStream
	wg     sync.WaitGroup
}

func newStreamSet(ctx context.Context, s *session) *streamSet {
	ctx, cancel := context.WithCancel(ctx)
	return &streamSet{ctx: ctx, cancel: cancel, s: s, active: make(map[uint64]*DuplexStream)}
}

func (ss *streamSet) stop() {
	ss.cancel()
	ss.s.Close()
	ss.wg.Wait()
}

func (s *session) respond(id uint64, r Reply) error {
	if s.streams != nil && r.Code == 0 && len(r.Body) > maxFrame-headerSize-4 && len(r.Body) <= 16<<20 && json.Valid(r.Body) {
		return s.streams.begin(id, uint32(len(r.Body)), true, func(d *DuplexStream) error {
			_, err := d.Write(r.Body)
			return err
		})
	}
	return s.sendModule(response(id, r))
}

func streamCode(err error) int32 {
	var code StreamError
	switch {
	case errors.As(err, &code) && code != 0:
		return int32(code)
	case errors.Is(err, context.DeadlineExceeded):
		return Timeout
	case errors.Is(err, context.Canceled):
		return -4
	case errors.Is(err, errProtocol):
		return -10
	default:
		return Internal
	}
}

func (ss *streamSet) reject(id uint64, code int32) error {
	f := frame{id: id, kind: streamError}
	f.set(errorCode, be.AppendUint64(nil, uint64(int64(code))))
	return ss.s.sendModule(f)
}

func (ss *streamSet) receive(m *Module, c *Client, f frame) error {
	if f.kind == streamOpen {
		if f.streamValue != 0 || f.get(errorCode) != nil {
			return ss.reject(f.id, NotSupported)
		}
		h, r, code := m.lookup(f, c)
		if code != 0 {
			return ss.reject(f.id, code)
		}
		if h.stream == nil {
			return ss.reject(f.id, NotSupported)
		}
		return ss.begin(f.id, 0, h.outputOnly, func(d *DuplexStream) error { return h.stream(d.ctx, r, d) })
	}
	ss.mu.Lock()
	d := ss.active[f.id]
	ss.mu.Unlock()
	// In-flight WINDOW/CANCEL frames can arrive after a handler exits.
	if d != nil {
		if err := d.feed(f); err != nil {
			d.cancel(err)
			return ss.reject(f.id, streamCode(err))
		}
	}
	return nil
}

func (ss *streamSet) begin(id uint64, total uint32, outputOnly bool, run func(*DuplexStream) error) error {
	ss.mu.Lock()
	if len(ss.active) >= 32 || ss.active[id] != nil {
		ss.mu.Unlock()
		return ss.reject(id, Unavailable)
	}
	d := newStream(ss.ctx, ss.s, id)
	d.outputOnly = outputOnly
	ss.active[id] = d
	ss.mu.Unlock()
	ss.wg.Add(1)
	go func() {
		defer ss.wg.Done()
		defer func() {
			d.cancel(context.Canceled)
			ss.mu.Lock()
			delete(ss.active, id)
			ss.mu.Unlock()
		}()
		kind, value := uint16(streamWindow), uint32(streamWindowBytes)
		if total != 0 {
			kind, value = streamOpen, total
		}
		if d.send(kind, value, nil) != nil || d.ctx.Err() != nil {
			return
		}
		err := invokeStream(run, d)
		if d.ctx.Err() != nil {
			return
		}
		if err == nil {
			_ = d.CloseWrite()
		} else if ss.reject(id, streamCode(err)) != nil {
			ss.s.Close()
		}
	}()
	return nil
}

func invokeStream(run func(*DuplexStream) error, d *DuplexStream) (err error) {
	defer func() {
		if recover() != nil {
			err = StreamError(Internal)
		}
	}()
	return run(d)
}
