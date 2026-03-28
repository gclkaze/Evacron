package executor

import "sync"

type ExecutorRegistry struct {
	mu   sync.RWMutex
	jobs map[string]*OnceExecutor
}

func NewExecutorRegistry() *ExecutorRegistry {
	return &ExecutorRegistry{
		jobs: make(map[string]*OnceExecutor),
	}
}

func (r *ExecutorRegistry) Register(jobID string, ex *OnceExecutor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobs[jobID] = ex
}

func (r *ExecutorRegistry) Remove(jobID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.jobs, jobID)
}

func (r *ExecutorRegistry) Get(jobID string) (*OnceExecutor, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ex, ok := r.jobs[jobID]
	return ex, ok
}
