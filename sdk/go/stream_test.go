package xbus

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func streamPair(t *testing.T) (*session, *session) {
	t.Helper()
	left, right := net.Pipe()
	t.Cleanup(func() { left.Close(); right.Close() })
	for _, c := range []net.Conn{left, right} {
		if err := c.SetDeadline(time.Now().Add(4 * time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	return &session{Conn: left, input: bufio.NewReader(left)}, &session{Conn: right, input: bufio.NewReader(right)}
}

// Exercise both connection readers, including credit returned from Read while
// Write is blocked. A single buffered frame in each direction cannot pass this.
func TestStreamDuplex(t *testing.T) {
	m := Module{Name: "echo"}
	if err := m.OnStream("open.echo", func(ctx context.Context, r Request, d *DuplexStream) error {
		if string(r.Body) != "{}" || r.Op != "open.echo" {
			return StreamError(InvalidArg)
		}
		if _, err := d.Write([]byte("ready")); err != nil {
			return err
		}
		if _, err := io.Copy(d, d); err != nil {
			return err
		}
		_, err := d.Write([]byte("done"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !m.streamsEnabled || m.On("open.echo", func(context.Context, Request) Reply { return Reply{} }) == nil {
		t.Fatal("stream registration")
	}
	client, server := streamPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	server.streams = newStreamSet(ctx, server)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		defer server.streams.stop()
		for {
			f, err := readFrame(server.input)
			if err != nil {
				return
			}
			if err = server.streams.receive(&m, nil, f); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	open := frame{kind: streamOpen, method: 1, id: 9}
	open.set(body, []byte("{}"))
	if err := client.send(open); err != nil {
		t.Fatal(err)
	}
	d := newStream(ctx, client, open.id)
	d.startPump(context.AfterFunc(ctx, func() { client.Close() }))
	defer func() { d.Close(); <-stopped }()
	if err := d.send(streamWindow, streamWindowBytes, nil); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{0, 255, 17, 12}, streamWindowBytes)
	wrote := make(chan error, 1)
	go func() {
		_, err := d.Write(payload)
		if err == nil {
			err = d.CloseWrite()
		}
		wrote <- err
	}()
	got, err := io.ReadAll(d)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte("ready"), payload...), []byte("done")...)
	if !bytes.Equal(got, want) {
		t.Fatalf("wrong echo: %d bytes", len(got))
	}
	if err := d.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write([]byte("late")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}

func TestStreamTimeoutAndCancel(t *testing.T) {
	s, peer := streamPair(t)
	d := newStream(context.Background(), s, 1)
	d.startPump(func() bool { return true })
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if _, err := d.ReadContext(ctx, make([]byte, 1)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if _, err := d.WriteContext(ctx, []byte("test")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if d.Context().Err() != nil {
		t.Fatal("per-call timeout cancelled stream")
	}
	result := make(chan error, 2)
	go func() { _, err := d.Read(make([]byte, 1)); result <- err }()
	go func() { _, err := d.Write([]byte("blocked")); result <- err }()
	if err := peer.send(frame{kind: streamCancel, id: 1}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("blocked after cancellation")
		}
	}
}

func TestStreamRejectsInvalidFrames(t *testing.T) {
	d := newStream(context.Background(), nil, 3)
	defer d.cancel(nil)
	for _, f := range []frame{
		{id: 4, kind: streamEnd}, {id: 3, kind: streamWindow}, {id: 3, kind: streamWindow, streamValue: streamWindowBytes + 1},
		{id: 3, kind: streamData}, {id: 3, kind: streamEnd, streamValue: 1},
	} {
		if d.feed(f) != errProtocol {
			t.Fatalf("accepted %+v", f)
		}
	}
	data := frame{kind: streamData, id: 3}
	data.set(body, make([]byte, streamChunk+1))
	if d.feed(data) != errProtocol {
		t.Fatal("oversized chunk")
	}
	data.set(body, make([]byte, streamChunk))
	for i := 0; i < streamWindowBytes/streamChunk; i++ {
		data.streamValue = uint32(i)
		if err := d.feed(data); err != nil {
			t.Fatal(err)
		}
		if d.feed(data) != errProtocol {
			t.Fatal("duplicate chunk")
		}
	}
	data.streamValue++
	if d.feed(data) != errProtocol {
		t.Fatal("window exceeded")
	}
}

func TestStreamOutputAndErrors(t *testing.T) {
	m := Module{Name: "source"}
	if err := m.OnOutput("subscribe", func(ctx context.Context, r Request, w io.Writer) error {
		<-ctx.Done()
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.OnStream("open", func(context.Context, Request, *DuplexStream) error {
		return StreamError(-12)
	}); err != nil {
		t.Fatal(err)
	}
	s, peer := streamPair(t)
	ss := newStreamSet(context.Background(), s)
	defer ss.stop()
	for _, tc := range []struct {
		method uint32
		code   int32
	}{{1, NotSupported}, {2, -12}} {
		id := uint64(tc.method)
		if err := ss.receive(&m, nil, frame{kind: streamOpen, id: id, method: tc.method}); err != nil {
			t.Fatal(err)
		}
		if ack, err := readFrame(peer.input); err != nil || ack.kind != streamWindow {
			t.Fatalf("open: %v %v", ack, err)
		}
		if tc.method == 1 {
			f := frame{kind: streamData, id: id}
			f.set(body, []byte{1})
			go func() { _ = ss.receive(&m, nil, f) }()
		}
		f, err := readFrame(peer.input)
		if err != nil || f.kind != streamError || !errors.Is(remoteError(f), StreamError(tc.code)) {
			t.Fatalf("error frame: %v %v", f, err)
		}
	}
}

func TestStreamLargeReply(t *testing.T) {
	s, peer := streamPair(t)
	s.streams = newStreamSet(context.Background(), s)
	defer s.streams.stop()
	b := bytes.Repeat([]byte(" "), streamWindowBytes+100)
	b[0] = '0'
	if err := s.respond(1, Reply{Body: b}); err != nil {
		t.Fatal(err)
	}
	f, err := readFrame(peer.input)
	if err != nil || f.kind != streamOpen || int(f.streamValue) != len(b) {
		t.Fatal("missing length")
	}
	var data []byte
	var seq uint32
	for len(data) < len(b) {
		if err := s.streams.receive(nil, nil, frame{kind: streamWindow, id: 1, streamValue: streamChunk}); err != nil {
			t.Fatal(err)
		}
		f, err = readFrame(peer.input)
		if err != nil || f.kind != streamData || f.streamValue != seq {
			t.Fatalf("chunk %d: %v", seq, err)
		}
		data = append(data, f.get(body)...)
		seq++
	}
	f, err = readFrame(peer.input)
	if err != nil || f.kind != streamEnd || f.streamValue != seq || !bytes.Equal(data, b) {
		t.Fatalf("large reply: %v", err)
	}
}

func TestClientStreamCancelAndTruncation(t *testing.T) {
	t.Run("local cancel", func(t *testing.T) {
		s, peer := streamPair(t)
		d := newStream(context.Background(), s, 7)
		d.startPump(func() bool { return true })
		done := make(chan error, 1)
		go func() { done <- d.Cancel() }()
		f, err := readFrame(peer.input)
		if err != nil || f.id != 7 || f.kind != streamCancel {
			t.Fatalf("cancel: %v %v", f, err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("lost connection", func(t *testing.T) {
		s, peer := streamPair(t)
		d := newStream(context.Background(), s, 1)
		d.startPump(func() bool { return true })
		defer d.Close()
		peer.Close()
		if _, err := io.ReadAll(d); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
	})
}

func TestOpenStreamValidation(t *testing.T) {
	c := NewClient("/unused", "caller")
	if _, err := c.OpenStream(context.Background(), "echo", "open", []byte("{")); err == nil {
		t.Fatal("invalid JSON")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.OpenStream(ctx, "echo", "open", nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	c.Close()
	if _, err := c.OpenStream(context.Background(), "echo", "open", nil); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}
