package executor

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var ErrPoolClosed = errors.New("pool is closed")

type Result struct {
	ID  string
	Err error
}

type work struct {
	id   string
	task Task
}

type Pool struct {
	ctx     context.Context
	jobs    chan work
	results chan Result
	wg      sync.WaitGroup
	once    sync.Once
	mu      sync.RWMutex
	done    bool
}

func NewPool(ctx context.Context, workers, capacity int) *Pool {
	if workers < 1 {
		workers = 1
	}
	if capacity < workers {
		capacity = workers
	}

	p := &Pool{
		ctx:     ctx,
		jobs:    make(chan work, workers),
		results: make(chan Result, capacity),
	}

	for range workers {
		p.wg.Go(func() {
			for w := range p.jobs {
				err := p.execute(w)
				p.results <- Result{ID: w.id, Err: err}
			}
		})
	}

	go func() {
		p.wg.Wait()
		close(p.results)
	}()

	return p
}

func (p *Pool) execute(w work) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("task panicked: %v", r)
		}
	}()
	return w.task.Execute(p.ctx)
}

func (p *Pool) Submit(id string, task Task) error {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.done {
		return ErrPoolClosed
	}

	select {
	case p.jobs <- work{id: id, task: task}:
		return nil
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
}

func (p *Pool) Close() {
	p.once.Do(func() {
		p.mu.Lock()
		p.done = true
		close(p.jobs)
		p.mu.Unlock()
	})
}

func (p *Pool) Results() <-chan Result {
	return p.results
}
