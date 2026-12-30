package xbus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/iotest"
	"time"
)

// Connect two physical XBUS pumps over net.Pipe without a running broker.
func muxPair(t *testing.T, clientLimit, serverLimit int, handler MuxHandler) *MuxSession {
	t.Helper()
	left, right := streamPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	start := func(s *session, limit int, h MuxHandler) *MuxSession {
		p := newStream(ctx, s, 1)
		p.credit = streamWindowBytes
		p.startPump(context.AfterFunc(ctx, func() { s.Close() }))
		m := newMux(p, limit, h)
		go m.run()
		return m
	}
	client := start(left, clientLimit, nil)
	server := start(right, serverLimit, handler)
	t.Cleanup(func() { client.Close(); server.Close(); cancel() })
	return client
}

func muxEcho(ctx context.Context, r Request, params json.RawMessage, d *DuplexStream) error {
	_, err := io.Copy(d, d)
	return err
}

func TestMuxConcurrent(t *testing.T) {
	const count = 40
	m := muxPair(t, count, count, muxEcho)
	var wg sync.WaitGroup
	ready := make(chan struct{}, count)
	start := make(chan struct{})
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			d, err := m.Open(m.ctx, []byte("{}"))
			ready <- struct{}{}
			if err != nil {
				t.Error(err)
				return
			}
			defer d.Close()
			<-start
			b := bytes.Repeat([]byte{byte(i), 0xff, 0}, muxWindow)
			done := make(chan error, 1)
			go func() {
				_, err := d.Write(b)
				if err == nil {
					err = d.CloseWrite()
				}
				done <- err
			}()
			got, err := io.ReadAll(d)
			if err != nil || !bytes.Equal(got, b) {
				t.Errorf("stream %d: %d bytes, %v", i, len(got), err)
			}
			if err := <-done; err != nil {
				t.Error(err)
			}
		}(i)
	}
	for i := 0; i < count; i++ {
		<-ready
	}
	if _, err := m.Open(m.ctx, nil); !errors.Is(err, StreamError(Unavailable)) {
		t.Errorf("local limit: %v", err)
	}
	close(start)
	wg.Wait()
}

func TestMuxRemoteLimitAndCancellation(t *testing.T) {
	m := muxPair(t, 4, 2, muxEcho)
	slow, err := m.Open(m.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	fast, err := m.Open(m.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Open(m.ctx, nil); !errors.Is(err, StreamError(Unavailable)) {
		t.Fatalf("remote limit: %v", err)
	}
	// The first channel's reader never drains the echo, so the server
	// eventually stops returning credit. Other channels must still advance.
	timeout, cancel := context.WithTimeout(m.ctx, 100*time.Millisecond)
	defer cancel()
	n, err := slow.WriteContext(timeout, make([]byte, 4*muxWindow))
	if n == 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("backpressure: %d %v", n, err)
	}
	if _, err := fast.Write([]byte("live")); err != nil {
		t.Fatal(err)
	}
	if err := fast.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(fast)
	if err != nil || string(got) != "live" {
		t.Fatalf("echo: %v %v", got, err)
	}
	fast.Close()
	wait := make(chan error, 1)
	go func() { _, err := slow.Write(make([]byte, 4*muxWindow)); wait <- err }()
	if err := slow.Cancel(); err != nil {
		t.Fatal(err)
	}
	if err := <-wait; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	again, err := m.Open(m.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.Close()
	if _, err := again.Read(make([]byte, 1)); err == nil {
		t.Fatal("session close left a channel open")
	}
	again.Close()
}

func TestMuxCodec(t *testing.T) {
	f := frame{kind: streamData, id: 0x01020304, streamValue: 5}
	f.set(body, []byte{0, 255})
	want := []byte{'X', 'M', 1, 10, 1, 2, 3, 4, 0, 0, 0, 5, 0, 0, 0, 2, 0, 255}
	if !bytes.Equal(encodeMux(f), want) {
		t.Fatal("wire layout")
	}
	reader := iotest.OneByteReader(bytes.NewReader(append(want, encodeMux(frame{kind: ping})...)))
	got, err := readMux(reader)
	if err != nil || got.id != f.id || got.streamValue != 5 || !bytes.Equal(got.get(body), f.get(body)) {
		t.Fatal("fragmented frame")
	}
	if next, err := readMux(reader); err != nil || next.kind != ping {
		t.Fatal("lost next frame")
	}
	for _, offset := range []int{0, 2, 3, 12} {
		bad := bytes.Clone(want)
		bad[offset] = 255
		if _, err := readMux(bytes.NewReader(bad)); err != errProtocol {
			t.Fatalf("invalid offset %d", offset)
		}
	}
}

func TestMuxErrors(t *testing.T) {
	m := muxPair(t, 3, 3, func(ctx context.Context, r Request, params json.RawMessage, d *DuplexStream) error {
		if string(params) == "true" {
			return StreamError(-12)
		}
		return muxEcho(ctx, r, params, d)
	})
	if _, err := m.Open(m.ctx, []byte("{")); !errors.Is(err, StreamError(InvalidArg)) {
		t.Fatal(err)
	}
	if _, err := m.Open(m.ctx, make([]byte, muxParams+1)); !errors.Is(err, StreamError(TooLarge)) {
		t.Fatal(err)
	}
	d, err := m.Open(m.ctx, []byte("true"))
	if err == nil {
		_, err = d.Read(make([]byte, 1))
		d.Close()
	}
	if !errors.Is(err, StreamError(-12)) {
		t.Fatalf("error not preserved: %v", err)
	}
	d, err = m.Open(m.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	m.parent.session.Close()
	if _, err := d.Read(make([]byte, 1)); err == nil || errors.Is(err, io.EOF) {
		t.Fatal("truncation reported as EOF")
	}
}

func TestMuxOpenTimeout(t *testing.T) {
	// Deliberately leave the control queue unserviced to simulate a missing ACK.
	m := newMux(newStream(context.Background(), nil, 1), 1, nil)
	defer m.cancel(context.Canceled)
	ctx, cancel := context.WithTimeout(m.ctx, 25*time.Millisecond)
	defer cancel()
	if _, err := m.Open(ctx, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if len(m.active) != 0 || len(m.out) != 2 {
		t.Fatal("timed-out OPEN leaked a slot or missed cancellation")
	}
	open, abort := <-m.out, <-m.out
	if open.frame.kind != streamOpen || abort.frame.kind != streamCancel || open.frame.id != abort.frame.id {
		t.Fatal("unexpected control frames")
	}
	if err := m.receive(frame{id: open.frame.id, kind: streamWindow, streamValue: muxWindow}); err != nil {
		t.Fatal(err)
	}
}

func TestMuxBadSequenceIsIsolated(t *testing.T) {
	m := newMux(newStream(context.Background(), nil, 1), 2, nil)
	defer m.cancel(context.Canceled)
	m.last = 2
	a, b := m.child(1), m.child(2)
	for _, d := range []*DuplexStream{a, b} {
		if err := m.receive(frame{id: d.id, kind: streamWindow, streamValue: muxWindow}); err != nil {
			t.Fatal(err)
		}
	}
	bad := frame{id: a.id, kind: streamData, streamValue: 42}
	bad.set(body, []byte{1})
	if err := m.receive(bad); err != nil {
		t.Fatal(err)
	}
	if context.Cause(a.ctx) != errProtocol || b.ctx.Err() != nil || m.ctx.Err() != nil {
		t.Fatal("wrong channel cancelled")
	}
	if len(m.out) != 1 || (<-m.out).frame.kind != streamError {
		t.Fatal("missing error frame")
	}
}
