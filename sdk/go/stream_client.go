package xbus

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"time"
)

// OpenStream opens an independent connection. Without a deadline, setup is
// limited to five seconds. The caller's context controls the stream lifetime.
// The returned stream must be closed, even after both sides finish writing.
func (c *Client) OpenStream(ctx context.Context, target, op string, data json.RawMessage) (stream *DuplexStream, err error) {
	end, err := c.validate(ctx, target, op, data)
	if err != nil {
		return nil, err
	}
	if len(data) > 64000 {
		return nil, StreamError(TooLarge)
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, net.ErrClosed
	}
	dialer := net.Dialer{Deadline: end}
	conn, err := dialer.DialContext(ctx, "unix", c.path)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer func() {
		if err != nil {
			stop()
			conn.Close()
			if ctx.Err() != nil {
				err = ctx.Err()
			} else if errors.Is(err, os.ErrDeadlineExceeded) {
				err = context.DeadlineExceeded
			}
		}
	}()
	s := &session{Conn: conn, input: bufio.NewReaderSize(conn, 8192)}
	if err = s.SetDeadline(end); err != nil {
		return nil, err
	}
	if err = s.handshake(map[string]any{"xbus": 1, "ver": []int{1, 1}, "role": "client", "name": c.name, "feat": 0x20 | streamFeature}); err != nil {
		return nil, err
	}
	if s.features&streamFeature == 0 {
		return nil, StreamError(NotSupported)
	}
	left := time.Until(end)
	if left <= 0 {
		return nil, context.DeadlineExceeded
	}
	f := frame{kind: streamOpen, id: 1}
	f.set(destination, []byte(target))
	f.set(operation, []byte(op))
	f.set(body, data)
	f.set(timeout, be.AppendUint64(nil, uint64(min(max(left.Milliseconds(), 1), 0xfffffffe))))
	if err = s.send(f); err != nil {
		return nil, err
	}
	if err = s.send(frame{kind: streamWindow, id: f.id, streamValue: streamWindowBytes}); err != nil {
		return nil, err
	}
	ack, err := readFrame(s.input)
	if err != nil {
		return nil, err
	}
	if ack.id != f.id {
		return nil, errProtocol
	}
	if ack.kind == streamError || ack.kind == reply {
		return nil, remoteError(ack)
	}
	if ack.kind != streamWindow || ack.get(errorCode) != nil || ack.streamValue == 0 || ack.streamValue > streamWindowBytes {
		return nil, errProtocol
	}
	if err = s.SetDeadline(time.Time{}); err != nil {
		return nil, err
	}
	d := newStream(ctx, s, f.id)
	d.credit = ack.streamValue
	d.startPump(stop)
	return d, nil
}

func (d *DuplexStream) startPump(stop func() bool) {
	d.pumpDone = make(chan struct{})
	go func() {
		defer close(d.pumpDone)
		defer stop()
		defer d.session.Close()
		for {
			f, err := readFrame(d.session.input)
			if err == io.EOF {
				// Only END is a successful end-of-stream. A socket close
				// before END must not look like a complete download.
				d.mu.Lock()
				done := d.eof && d.finished
				d.mu.Unlock()
				if done {
					return
				}
				err = io.ErrUnexpectedEOF
			}
			if err == nil {
				err = d.feed(f)
			}
			if err != nil {
				d.cancel(err)
				return
			}
			if f.kind == streamError || f.kind == streamCancel {
				return
			}
		}
	}()
}
