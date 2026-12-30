package xbus

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"
)

// Execution selects a process-local pool. QueueCapacity counts waiting frames only.
type Execution struct {
	Concurrency   int
	QueueCapacity int
}

func (m *Module) checkExecution() error {
	if m.MaxConcurrency < 0 || m.MaxConcurrency > 256 {
		return errors.New("xbus: invalid MaxConcurrency")
	}
	e := m.Execution
	if e != nil && (e.Concurrency < 1 || e.Concurrency > max(1, m.MaxConcurrency) ||
		e.QueueCapacity < 1 || e.QueueCapacity > 65536) {
		return errors.New("xbus: local execution exceeds module or queue limits")
	}
	return nil
}

func (m *Module) supervised(args []string) error {
	m.Execution = nil // Only an explicit supervisor option can enable the pool.
	if len(args) == 0 {
		return nil
	}
	if args[0] != m.Name {
		return errors.New("xbus: package module name mismatch")
	}
	if len(args) == 1 {
		return nil
	}
	if len(args) != 4 || args[1] != "--local" {
		return errors.New("xbus: invalid supervisor options")
	}
	n, e1 := strconv.ParseUint(args[2], 10, 32)
	q, e2 := strconv.ParseUint(args[3], 10, 32)
	if e1 != nil || e2 != nil {
		return errors.New("xbus: invalid execution limits")
	}
	m.Execution = &Execution{int(n), int(q)}
	return m.checkExecution()
}

type job struct {
	frame    frame
	received time.Time
}

// Charge queue time to the upstream deadline before creating the handler context.
func (j job) run(ctx context.Context, m *Module, client *Client) Reply {
	f := j.frame
	if ms := f.number(timeout); ms != 0 && ms != 0xffffffff {
		spent := uint64(time.Since(j.received) / time.Millisecond)
		if spent >= ms {
			return Reply{Code: Timeout}
		}
		f.set(timeout, be.AppendUint64(nil, ms-spent))
	}
	return m.dispatch(ctx, f, client)
}

func (m *Module) workers(parent context.Context, client *Client, s *session) (chan<- job, func()) {
	ctx, cancel := context.WithCancel(parent)
	jobs := make(chan job, m.Execution.QueueCapacity)
	var wg sync.WaitGroup
	for i := 0; i < m.Execution.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if ctx.Err() != nil {
					return
				}
				result := j.run(ctx, m, client)
				if j.frame.kind == request && ctx.Err() == nil {
					if err := s.respond(j.frame.id, result); err != nil {
						cancel()
						s.Close() // wake the reader on a failed asynchronous write
						return
					}
				}
			}
		}()
	}
	return jobs, func() {
		cancel()
		close(jobs)
		s.Close()
		wg.Wait()
	}
}
