package xbus

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Client calls modules by name. Concurrent calls use separate connections.
// A successful exchange leaves at most one idle connection for reuse.
type Client struct {
	path, name string
	mu         sync.Mutex
	idle       *session
	closed     bool
}

// NewClient creates a lazy client. Choose a name distinct from registered modules.
// An empty path uses XIYA_SOCKET or /tmp/xiya.sock.
func NewClient(path, name string) *Client {
	return &Client{path: socketPath(path), name: name}
}

// Close releases the idle connection and prevents new calls. In-flight calls finish normally.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.idle != nil {
		s := c.idle
		c.idle = nil
		return s.Close()
	}
	return nil
}

// Call returns broker and application errors in Reply.Code. Local errors are
// returned separately. The default timeout is five seconds without a deadline.
func (c *Client) Call(ctx context.Context, target, op string, data json.RawMessage) (Reply, error) {
	return c.exchange(ctx, request, target, op, data)
}

// Notify writes a one-way message. Success does not confirm remote delivery.
func (c *Client) Notify(ctx context.Context, target, op string, data json.RawMessage) error {
	_, err := c.exchange(ctx, notify, target, op, data)
	return err
}

func validRoute(s string) bool {
	if len(s) == 0 || len(s) > 64 || !utf8.ValidString(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] <= 0x20 || s[i] == 0x7f {
			return false
		}
	}
	return true
}

func (c *Client) validate(ctx context.Context, target, op string, data json.RawMessage) (time.Time, error) {
	if !validName(c.name) || !validRoute(target) || strings.Contains(target, ".") || !validRoute(op) ||
		len(data) > maxFrame || len(data) > 0 && !json.Valid(data) {
		return time.Time{}, errors.New("xbus: invalid client, target, operation or JSON body")
	}
	if ctx.Err() != nil {
		return time.Time{}, ctx.Err()
	}
	end, ok := ctx.Deadline()
	if !ok {
		end = time.Now().Add(5 * time.Second)
	}

	return end, nil
}

func (c *Client) exchange(ctx context.Context, kind uint16, target, op string, data json.RawMessage) (result Reply, err error) {
	end, err := c.validate(ctx, target, op, data)
	if err != nil {
		return Reply{}, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return Reply{}, net.ErrClosed
	}
	s := c.idle
	c.idle = nil
	c.mu.Unlock()
	fresh := s == nil
	if fresh {
		dialer := net.Dialer{Deadline: end}
		conn, e := dialer.DialContext(ctx, "unix", c.path)
		if e != nil {
			return Reply{}, e
		}
		s = &session{Conn: conn, input: bufio.NewReaderSize(conn, 8192)}
	}
	stop := context.AfterFunc(ctx, func() { s.Close() })
	defer func() {
		// Never put a cancelled or partially read exchange back into the pool.
		if stop() && err == nil {
			c.mu.Lock()
			if !c.closed && c.idle == nil {
				c.idle = s
				c.mu.Unlock()
				return
			}
			c.mu.Unlock()
		}
		s.Close()
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			} else if errors.Is(err, os.ErrDeadlineExceeded) {
				err = context.DeadlineExceeded
			}
		}
	}()
	if err = s.SetDeadline(end); err != nil {
		return Reply{}, err
	}
	if fresh {
		err = s.handshake(map[string]any{"xbus": 1, "ver": []int{1, 1}, "role": "client", "name": c.name, "feat": 0x20})
		if err != nil {
			return Reply{}, err
		}
	}
	return s.transfer(kind, target, op, data, end)
}

func (s *session) transfer(kind uint16, target, op string, data json.RawMessage, end time.Time) (Reply, error) {
	f := frame{kind: kind}
	f.set(destination, []byte(target))
	f.set(operation, []byte(op))
	f.set(body, data)
	if kind == request {
		left := time.Until(end)
		if left <= 0 {
			return Reply{}, context.DeadlineExceeded
		}
		ms := min(max(left.Milliseconds(), 1), 0xfffffffe)
		f.set(timeout, be.AppendUint64(nil, uint64(ms)))
		f.id = uint64(s.seq) + 1
	}
	if err := s.send(f); err != nil || kind == notify {
		return Reply{}, err
	}
	r, err := readFrame(s.input)
	if err != nil {
		return Reply{}, err
	}
	code := int64(r.number(errorCode))
	b := r.get(body)
	if r.kind != reply || r.id != f.id || int64(int32(code)) != code || len(b) > 0 && !json.Valid(b) {
		return Reply{}, errProtocol
	}
	return Reply{Code: int32(code), Body: b}, nil
}
