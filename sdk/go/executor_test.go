package xbus

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestExecutionLimits(t *testing.T) {
	m := Module{Name: "example", MaxConcurrency: 4}
	for _, args := range [][]string{
		{"example", "--local", "5", "16"}, {"example", "--local", "0", "1"},
		{"example", "--local", "2", "65537"}, {"example", "--local", "2"},
		{"other", "--local", "2", "16"},
	} {
		if m.supervised(args) == nil {
			t.Fatalf("accepted %v", args)
		}
	}
	if m.supervised([]string{"example", "--local", "2", "16"}) != nil || *m.Execution != (Execution{2, 16}) {
		t.Fatal("valid limits")
	}
	if m.supervised([]string{"example"}) != nil || m.Execution != nil {
		t.Fatal("expected inline")
	}
}

func TestLocalPool(t *testing.T) {
	m := Module{Name: "example", MaxConcurrency: 2, Execution: &Execution{2, 4}}
	entered := make(chan uint64, 2)
	release := make(chan struct{})
	if err := m.On("read", func(ctx context.Context, r Request) Reply {
		entered <- r.ID
		if r.ID == 1 {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return Reply{Body: r.Body}
	}); err != nil {
		t.Fatal(err)
	}
	left, right := net.Pipe()
	defer right.Close()
	if err := right.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	s := &session{Conn: left}
	jobs, stop := m.workers(context.Background(), nil, s)
	defer stop()
	enqueue := func(id uint64, age time.Duration) {
		f := frame{kind: request, id: id, method: 1}
		f.set(timeout, be.AppendUint64(nil, 1000))
		f.set(body, []byte("{}"))
		jobs <- job{f, time.Now().Add(-age)}
	}
	enqueue(1, 0)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	enqueue(2, 0)
	expect := func(id uint64, code int64) {
		r, err := readFrame(right)
		if err != nil || r.id != id || int64(r.number(errorCode)) != code {
			t.Fatalf("reply %d: %+v %v", id, r, err)
		}
	}
	expect(2, 0)
	enqueue(3, 2*time.Second)
	expect(3, Timeout)
	close(release)
	expect(1, 0)
	if len(entered) != 1 || <-entered != 2 {
		t.Fatal("expired handler ran")
	}
}
