// Package xbus implements XBUS v1 JSON calls and binary streams over Unix sockets.
package xbus

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"
)

const (
	InvalidArg   = -1
	NoTarget     = -2
	Timeout      = -3
	Unavailable  = -5
	TooLarge     = -6
	NotSupported = -11
	Internal     = -100
)

// Request carries the unmodified JSON body and routing metadata. TimeoutMS may
// be zero (unspecified) or 0xffffffff (infinite). OperationID is caller supplied.
type Request struct {
	// Execution is a copy of the effective pool limits, or zero for inline.
	Execution Execution
	// Client uses the same broker as this module. Serve owns its lifetime.
	Client                       *Client
	ID                           uint64
	Source, Op                   string
	Body                         json.RawMessage
	Notify                       bool
	TimeoutMS                    uint32
	OperationID, OperationSource string
}

// Reply.Code is zero on success. A nonempty Body must contain one JSON value.
type Reply struct {
	Body json.RawMessage
	Code int32
}
type Handler func(context.Context, Request) Reply

// Module is configured before Run or Serve. Handlers execute serially by default.
type Module struct {
	Name, Version string
	Contract      json.RawMessage
	// MaxConcurrency is the module author's safety limit. Zero permits one handler.
	MaxConcurrency int
	// Nil selects inline dispatch. Supervised mode uses the host configuration.
	Execution      *Execution
	ops, verbs     []string
	handlers       []operationHandler
	streamsEnabled bool
}

func validName(s string) bool {
	if len(s) < 1 || len(s) > 64 {
		return false
	}
	for _, c := range []byte(s) {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

type operationHandler struct {
	rpc        Handler
	stream     StreamHandler
	outputOnly bool
}

// On registers an operation. Registration order defines 1-based method IDs.
func (m *Module) On(op string, h Handler) error {
	return m.register(op, operationHandler{rpc: h})
}

func (m *Module) register(op string, h operationHandler) error {
	verb, _, _ := strings.Cut(op, ".")
	switch verb {
	case "open", "close", "read", "write", "delete", "search", "start", "stop", "update", "list", "execute", "subscribe", "unsubscribe":
	default:
		return fmt.Errorf("xbus: unsupported verb %q", verb)
	}
	if len(op) > 64 || (h.rpc == nil && h.stream == nil) || slices.Contains(m.ops, op) || len(m.ops) >= 32 {
		return fmt.Errorf("xbus: duplicate, invalid or excess operation %q", op)
	}
	for _, v := range strings.Split(op, ".") {
		if !validName(v) {
			return fmt.Errorf("xbus: invalid op %q", op)
		}
	}
	if !slices.Contains(m.verbs, verb) {
		m.verbs = append(m.verbs, verb)
	}
	m.ops = append(m.ops, op)
	m.handlers = append(m.handlers, h)
	if h.stream != nil {
		m.streamsEnabled = true
	}
	return nil
}

func socketPath(path string) string {
	if path != "" {
		return path
	}
	if env := os.Getenv("XIYA_SOCKET"); env != "" {
		return env
	}
	return "/tmp/xiya.sock"
}

// Run handles CLI args, supervisor readiness and SIGINT/SIGTERM. Call once in main.
func (m *Module) Run() error { return m.RunWithConfig(nil) }

// RunWithConfig requests the effective JSON options over the private supervisor
// socket before connecting to XBUS. A standalone run supplies an empty object.
func (m *Module) RunWithConfig(configure func(json.RawMessage) error) error {
	config := json.RawMessage("{}")
	args := os.Args[1:]
	path := ""
	var onReady func() error
	switch {
	case len(args) == 0:
	case len(args) == 1 && args[0] == "--help":
		fmt.Fprintf(os.Stderr, "Usage: %s [socket-path]\n", os.Args[0])
		return nil
	case len(args) == 1 && args[0] != "" && !strings.HasPrefix(args[0], "-"):
		path = args[0]
	case len(args) >= 2 && args[0] == "--supervised" && args[1] != "":
		if err := m.supervised(args[2:]); err != nil {
			return err
		}
		path = args[1]
		pipe := os.Stdout
		os.Stdout = os.Stderr
		defer pipe.Close()
		if configure != nil {
			if _, err := pipe.Write([]byte{'C'}); err != nil {
				return err
			}
			data, err := io.ReadAll(io.LimitReader(pipe, (1<<20)+1))
			if err != nil {
				return err
			}
			if len(data) > 1<<20 || !json.Valid(data) || bytes.TrimSpace(data)[0] != '{' {
				return errors.New("xbus: invalid supervisor configuration")
			}
			config = data
		}
		onReady = func() error { _, err := pipe.Write([]byte{'R'}); return err }
	default:
		return errors.New("xbus: invalid arguments")
	}
	if configure != nil {
		if err := configure(config); err != nil {
			return err
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := m.Serve(ctx, path, onReady)
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// Serve returns on cancellation or connection loss. Reconnection is managed by Xiya.
func (m *Module) Serve(ctx context.Context, path string, onReady func() error) error {
	if !validName(m.Name) || len(m.ops) == 0 || len(m.Version) > 63 {
		return errors.New("xbus: invalid module name, version or empty handler table")
	}
	if err := m.checkExecution(); err != nil {
		return err
	}
	hello := map[string]any{"xbus": 1, "ver": []int{1, 1}, "role": "module", "name": m.Name, "ops": m.ops,
		"verbs": m.verbs, "feat": 0x20 | heartbeat, "ready": false}
	if m.streamsEnabled {
		hello["feat"] = 0x20 | heartbeat | streamFeature
	}
	if m.Version != "" {
		hello["module_version"] = m.Version
	}
	if len(m.Contract) > 0 {
		if len(m.Contract) > 4096 || !json.Valid(m.Contract) {
			return errors.New("xbus: invalid contract")
		}
		hello["contract"] = string(m.Contract)
	}
	dialer := net.Dialer{Timeout: 3 * time.Second}
	path = socketPath(path)
	clientName := m.Name[:min(60, len(m.Name))] + "-rpc"
	if clientName == m.Name {
		clientName = clientName[:60]
	}
	client := NewClient(path, clientName)
	defer client.Close()
	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		return err
	}
	defer conn.Close()
	cancel := context.AfterFunc(ctx, func() { conn.Close() })
	defer cancel()
	s := session{Conn: conn, input: bufio.NewReaderSize(conn, 8192)}
	if err = conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	if err = s.handshake(hello); err != nil {
		return err
	}
	if m.streamsEnabled && s.features&streamFeature != 0 {
		s.streams = newStreamSet(ctx, &s)
		defer s.streams.stop()
	}
	var jobs chan<- job
	if m.Execution != nil {
		var stop func()
		jobs, stop = m.workers(ctx, client, &s)
		defer stop()
	}
	if err = s.sendModule(frame{kind: ready}); err != nil {
		return err
	}
	if onReady != nil {
		if err = onReady(); err != nil {
			return err
		}
	}
	next := time.Now().Add(5 * time.Second)
	for ctx.Err() == nil {
		if s.features&heartbeat != 0 && !time.Now().Before(next) {
			if err = s.sendModule(frame{kind: ping}); err != nil {
				return err
			}
			next = time.Now().Add(5 * time.Second)
		}
		var idle time.Time
		if s.features&heartbeat != 0 {
			idle = next
		}
		if err = conn.SetReadDeadline(idle); err != nil {
			return err
		}
		// Wait for the first byte without consuming any part of the frame on idle timeout.
		if _, err = s.input.Peek(1); err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				continue
			}
			return err
		}
		if err = conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		f, err := readFrame(s.input)
		if err != nil {
			return err
		}
		if f.kind == pong {
			continue
		}
		if s.streams != nil && f.kind >= streamOpen && f.kind <= streamError {
			if err = s.streams.receive(m, client, f); err != nil {
				return err
			}
			continue
		}
		if (f.kind != request && f.kind != notify) || f.get(errorCode) != nil {
			return errProtocol
		}
		if jobs != nil {
			select {
			case jobs <- job{f, time.Now()}:
			default:
				if f.kind == request {
					if err = s.sendModule(response(f.id, Reply{Code: Unavailable})); err != nil {
						return err
					}
				}
			}
			continue
		}
		result := m.dispatch(ctx, f, client)
		if f.kind == notify {
			continue
		}
		if err = s.respond(f.id, result); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (m *Module) lookup(f frame, client *Client) (operationHandler, Request, int32) {
	op := string(f.get(operation))
	i := slices.Index(m.ops, op)
	if f.method != 0 {
		if f.method > uint32(len(m.ops)) {
			return operationHandler{}, Request{}, NotSupported
		}
		i = int(f.method) - 1
		if op != "" && op != m.ops[i] {
			return operationHandler{}, Request{}, NotSupported
		}
	}
	if i < 0 {
		return operationHandler{}, Request{}, NotSupported
	}
	req := Request{Client: client, ID: f.id, Op: m.ops[i], Source: string(f.get(source)), Body: f.get(body), Notify: f.kind == notify,
		TimeoutMS: uint32(f.number(timeout)), OperationID: string(f.get(operationID)), OperationSource: string(f.get(operationSource))}
	if m.Execution != nil {
		req.Execution = *m.Execution
	}
	if len(req.Body) > 0 && !json.Valid(req.Body) {
		return operationHandler{}, Request{}, InvalidArg
	}
	return m.handlers[i], req, 0
}

func (m *Module) dispatch(ctx context.Context, f frame, client *Client) (result Reply) {
	h, req, code := m.lookup(f, client)
	if code != 0 {
		return Reply{Code: code}
	}
	if h.rpc == nil {
		return Reply{Code: NotSupported}
	}
	if req.TimeoutMS > 0 && req.TimeoutMS != 0xffffffff {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond)
		defer cancel()
	}
	defer func() {
		if recover() != nil {
			result = Reply{Code: Internal}
		}
	}()
	return h.rpc(ctx, req)
}

func response(id uint64, r Reply) frame {
	size := headerSize + 4 + len(r.Body)
	if r.Code != 0 {
		size += 12
	}
	if size > maxFrame {
		r = Reply{Code: TooLarge}
	} else if len(r.Body) > 0 && !json.Valid(r.Body) {
		r = Reply{Code: Internal}
	}
	f := frame{kind: reply, id: id}
	f.set(body, r.Body)
	if r.Code != 0 {
		f.set(errorCode, be.AppendUint64(nil, uint64(int64(r.Code))))
	}
	return f
}
