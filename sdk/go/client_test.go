package xbus

import (
	"bufio"
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func testClient(t *testing.T) (*Client, net.Conn) {
	t.Helper()
	left, right := net.Pipe()
	c := NewClient("/unused", "caller")
	c.idle = &session{Conn: left, input: bufio.NewReader(left)}
	t.Cleanup(func() { c.Close(); right.Close() })
	return c, right
}

func TestRejectBadReply(t *testing.T) {
	c, peer := testClient(t)
	go func() {
		defer peer.Close()
		f, err := readFrame(peer)
		if err != nil {
			return
		}
		s := session{Conn: peer}
		_ = s.send(response(f.id+1, Reply{}))
	}()
	if _, err := c.Call(context.Background(), "echo", "read", nil); !errors.Is(err, errProtocol) || c.idle != nil {
		t.Fatalf("mismatched reply: %v", err)
	}
}

func TestCallCancellation(t *testing.T) {
	c, peer := testClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	received := make(chan frame, 1)
	go func() {
		f, _ := readFrame(peer)
		received <- f
		cancel()
	}()
	if _, err := c.Call(ctx, "node/echo", "read", []byte("{}")); !errors.Is(err, context.Canceled) || c.idle != nil {
		t.Fatalf("cancelled call: %v", err)
	}
	f := <-received
	if f.kind != request || f.id == 0 || string(f.get(destination)) != "node/echo" || f.number(timeout) == 0 || f.number(timeout) > 1000 {
		t.Fatalf("bad request: %+v", f)
	}
}

func TestClientValidation(t *testing.T) {
	c, _ := testClient(t)
	for _, test := range [][3]string{{"", "read", "{}"}, {"m.op", "read", "{}"}, {"m", "read temp", "{}"}, {"m", "read", "{"}} {
		if err := c.Notify(context.Background(), test[0], test[1], []byte(test[2])); err == nil || c.idle == nil {
			t.Fatalf("invalid notification: %v", test)
		}
	}
	c.Close()
	if _, err := c.Call(context.Background(), "m", "state", nil); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}
