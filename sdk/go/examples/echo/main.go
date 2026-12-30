package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"sync"
	"time"

	xbus "xbus.local/module"
)

const peer = "rust_echo"

func forward(op string, limit time.Duration) xbus.Handler {
	return func(ctx context.Context, r xbus.Request) xbus.Reply {
		ctx, cancel := context.WithTimeout(ctx, limit)
		defer cancel()
		reply, err := r.Client.Call(ctx, peer, op, r.Body)
		if errors.Is(err, context.DeadlineExceeded) {
			return xbus.Reply{Code: xbus.Timeout}
		}
		if err != nil {
			return xbus.Reply{Code: xbus.Internal}
		}
		return reply
	}
}

func main() {
	m := xbus.Module{Name: "go_echo", Version: "1.3.0", MaxConcurrency: 8}
	on := func(op string, h xbus.Handler) {
		if err := m.On(op, h); err != nil {
			log.Fatal(err)
		}
	}
	on("read", func(_ context.Context, r xbus.Request) xbus.Reply {
		return xbus.Reply{Body: r.Body}
	})
	on("read.execution", func(_ context.Context, r xbus.Request) xbus.Reply {
		data, _ := json.Marshal([2]int{r.Execution.Concurrency, r.Execution.QueueCapacity})
		return xbus.Reply{Body: data}
	})
	on("read.caller", func(_ context.Context, r xbus.Request) xbus.Reply {
		data, _ := json.Marshal(r.Source)
		return xbus.Reply{Body: data}
	})
	on("read.denied", func(_ context.Context, r xbus.Request) xbus.Reply {
		return xbus.Reply{Code: -12, Body: r.Body}
	})
	on("read.slow", func(_ context.Context, r xbus.Request) xbus.Reply {
		time.Sleep(120 * time.Millisecond)
		return xbus.Reply{Body: r.Body}
	})
	on("read.peer", forward("read", time.Second))
	on("read.cycle", forward("read.peer", time.Second))
	on("read.peer.caller", forward("read.caller", time.Second))
	on("read.peer.denied", forward("read.denied", time.Second))
	on("read.peer.slow", forward("read.slow", 30*time.Millisecond))

	var last json.RawMessage
	var mu sync.Mutex
	on("write", func(_ context.Context, r xbus.Request) xbus.Reply {
		if r.Notify {
			mu.Lock()
			last = r.Body
			mu.Unlock()
		}
		return xbus.Reply{}
	})
	on("read.last", func(_ context.Context, _ xbus.Request) xbus.Reply {
		mu.Lock()
		defer mu.Unlock()
		return xbus.Reply{Body: last}
	})
	on("write.peer", func(ctx context.Context, r xbus.Request) xbus.Reply {
		if err := r.Client.Notify(ctx, peer, "write", r.Body); err != nil {
			return xbus.Reply{Code: xbus.Internal}
		}
		return xbus.Reply{}
	})
	if err := m.RunWithConfig(func(data json.RawMessage) error {
		cfg := struct {
			Greeting struct {
				Text string `json:"text"`
			} `json:"greeting"`
		}{}
		if err := json.Unmarshal(data, &cfg); err != nil {
			return err
		}
		text, _ := json.Marshal(cfg.Greeting.Text)
		on("read.greeting", func(_ context.Context, _ xbus.Request) xbus.Reply { return xbus.Reply{Body: text} })
		on("read.peer.stream", streamPeer)
		on("read.peer.mux", muxPeer)
		if err := m.OnMux("open.mux", 8, func(ctx context.Context, r xbus.Request, params json.RawMessage, s *xbus.DuplexStream) error {
			if string(r.Body) != "{}" || string(params) != "{}" {
				return xbus.StreamError(xbus.InvalidArg)
			}
			_, err := io.Copy(s, s)
			return err
		}); err != nil {
			return err
		}
		return m.OnStream("open.echo", func(_ context.Context, _ xbus.Request, stream *xbus.DuplexStream) error {
			_, err := io.Copy(stream, stream)
			return err
		})
	}); err != nil {
		log.Fatal(err)
	}
}

// The request fits in one window. Use concurrent reads and writes for larger transfers.
func streamPeer(ctx context.Context, r xbus.Request) xbus.Reply {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	failed := xbus.Reply{Code: xbus.Internal}
	s, err := r.Client.OpenStream(ctx, peer, "open.echo", json.RawMessage("{}"))
	if err != nil {
		return failed
	}
	defer s.Close()
	return roundTrip(s, r.Body)
}

// Leave the first channel's receive window full while the second echoes.
func muxPeer(ctx context.Context, r xbus.Request) xbus.Reply {
	failed := xbus.Reply{Code: xbus.Internal}
	mux, err := r.Client.OpenMux(ctx, peer, "open.mux", json.RawMessage("{}"), 8)
	if err != nil {
		return failed
	}
	defer mux.Close()
	slow, err := mux.Open(ctx, json.RawMessage("{}"))
	if err != nil {
		return failed
	}
	defer slow.Close()
	if _, err := slow.Write(make([]byte, 64<<10)); err != nil {
		return failed
	}
	fast, err := mux.Open(ctx, json.RawMessage("{}"))
	if err != nil {
		return failed
	}
	defer fast.Close()
	reply := roundTrip(fast, r.Body)
	if reply.Code != 0 || slow.Cancel() != nil {
		return failed
	}
	again, err := mux.Open(ctx, json.RawMessage("{}"))
	if err != nil {
		return failed
	}
	defer again.Close()
	return roundTrip(again, r.Body)
}

func roundTrip(s *xbus.DuplexStream, body json.RawMessage) xbus.Reply {
	failed := xbus.Reply{Code: xbus.Internal}
	packet := append([]byte{0, 255}, body...)
	if _, err := s.Write(packet); err != nil || s.CloseWrite() != nil {
		return failed
	}
	echo, err := io.ReadAll(io.LimitReader(s, int64(len(packet)+1)))
	if err != nil || !bytes.Equal(echo, packet) {
		return failed
	}
	return xbus.Reply{Body: echo[2:]}
}
