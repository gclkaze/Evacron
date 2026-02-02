package services

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gclkaze/evacron/internal/config"
	"github.com/gclkaze/evacron/pkg/models"
	"github.com/robfig/cron/v3"
)

// Logger is intentionally tiny so you can back it with logrus, slog, zap, etc.
type Logger interface {
	Printf(format string, args ...any)
}

// JobSchedulerService schedules and runs jobs using robfig/cron.
type JobSchedulerService struct {
	mu     sync.RWMutex
	cron   *cron.Cron
	log    Logger
	runner models.Runner

	entries map[string]cron.EntryID // jobID -> cron entry
	started bool
}

// Options control scheduler behavior.
type Options struct {
	WithSeconds bool           // enable 6-field cron specs (recommended for your use case)
	Location    *time.Location // if nil, time.Local is used by cron
	Logger      Logger

	// Global overlap policy (per-job can override in a more advanced variant).
	SkipIfStillRunning bool // true => skip overlapping runs
	RecoverPanics      bool
}

// NewJobSchedulerService creates a scheduler service.
// Runner is required; Logger optional.
func NewJobSchedulerService(runner models.Runner, opt Options) (*JobSchedulerService, error) {
	if runner == nil {
		return nil, fmt.Errorf("runner is required")
	}

	var cronOpts []cron.Option
	if opt.Location != nil {
		cronOpts = append(cronOpts, cron.WithLocation(opt.Location))
	}

	// Choose parser:
	// - WithSeconds: "second minute hour dom month dow"
	// - Default:     "minute hour dom month dow"
	if opt.WithSeconds {
		parser := cron.NewParser(
			cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
		)
		cronOpts = append(cronOpts, cron.WithParser(parser))
	} else {
		// default parser already includes Descriptor
		parser := cron.NewParser(
			cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
		)
		cronOpts = append(cronOpts, cron.WithParser(parser))
	}

	// Chain: overlap control + recover panics
	var wrappers []cron.JobWrapper
	if opt.SkipIfStillRunning {
		wrappers = append(wrappers, cron.SkipIfStillRunning(cron.DefaultLogger))
	}
	if opt.RecoverPanics {
		wrappers = append(wrappers, cron.Recover(cron.DefaultLogger))
	}
	if len(wrappers) > 0 {
		cronOpts = append(cronOpts, cron.WithChain(wrappers...))
	}

	c := cron.New(cronOpts...)

	return &JobSchedulerService{
		cron:    c,
		log:     opt.Logger,
		runner:  runner,
		entries: make(map[string]cron.EntryID),
	}, nil
}

// Start begins scheduling in the background.
func (s *JobSchedulerService) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return
	}
	s.cron.Start()
	s.started = true
}

// Stop stops the scheduler and waits for running jobs to finish.
func (s *JobSchedulerService) Stop() context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started {
		return nil
	}
	ctx := s.cron.Stop()
	<-ctx.Done()
	s.started = false
	return ctx
}

// AddJob schedules a job. If a job with the same ID exists, it returns an error.
// You can call Start() before or after AddJob.
func (s *JobSchedulerService) AddJob(job models.Job) error {
	if job.ID == "" {
		return fmt.Errorf("job.id is required")
	}
	if job.Schedule == "" {
		return fmt.Errorf("job.schedule is required (jobID=%s)", job.ID)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.entries[job.ID]; exists {
		return fmt.Errorf("job already scheduled: %s", job.ID)
	}

	entryID, err := s.cron.AddJob(job.Schedule, cronJob{
		job:    job,
		runner: s.runner,
		log:    s.log,
	})
	if err != nil {
		return fmt.Errorf("add job %s (%q): %w", job.ID, job.Schedule, err)
	}

	s.entries[job.ID] = entryID
	return nil
}

// ReplaceJob removes existing job by ID (if present) and adds the new definition.
func (s *JobSchedulerService) ReplaceJob(job models.Job) error {
	_ = s.RemoveJob(job.ID)
	return s.AddJob(job)
}

// RemoveJob unschedules a job by ID. It is safe to call even if missing.
func (s *JobSchedulerService) RemoveJob(jobID string) error {
	if jobID == "" {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	id, ok := s.entries[jobID]
	if !ok {
		return nil
	}
	s.cron.Remove(id)
	delete(s.entries, jobID)
	return nil
}

// ListJobIDs returns scheduled job IDs.
func (s *JobSchedulerService) ListJobIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]string, 0, len(s.entries))
	for k := range s.entries {
		out = append(out, k)
	}
	return out
}

// NextRun returns the next scheduled run time for a job.
func (s *JobSchedulerService) NextRun(jobID string) (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	id, ok := s.entries[jobID]
	if !ok {
		return time.Time{}, false
	}
	e := s.cron.Entry(id)
	if e.ID == 0 {
		return time.Time{}, false
	}
	return e.Next, true
}

// ---- internal cron job wrapper ----

type cronJob struct {
	job    models.Job
	runner models.Runner
	log    Logger
}

func (j cronJob) Run() {
	// Cron runs jobs in goroutines; runner must be thread-safe.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	if j.log != nil {
		j.log.Printf("job start: %s", j.job.ID)
	}

	if err := j.runner.Run(ctx, j.job); err != nil && j.log != nil {
		j.log.Printf("job error: %s: %v", j.job.ID, err)
	} else if j.log != nil {
		j.log.Printf("job end: %s", j.job.ID)
	}
}

// LoadJobsFromFile loads and validates jobs from a JSON file.
// It returns the jobs but does NOT schedule them automatically.
func (s *JobSchedulerService) LoadJobsFromFile(path string) ([]models.Job, error) {
	absPath, err := s.normalizePath(path)
	if err != nil {
		return nil, err
	}

	data, err := s.readFile(absPath)
	if err != nil {
		return nil, err
	}

	jf, err := s.parseJobsFileStrict(data, absPath)
	if err != nil {
		return nil, err
	}

	baseDir := filepath.Dir(absPath)
	jobs, err := s.convertAndValidateJobs(jf, baseDir)
	if err != nil {
		return nil, err
	}

	return jobs, nil
}

// LoadAndScheduleJobsFromFile loads jobs and schedules them immediately.
func (s *JobSchedulerService) LoadAndScheduleJobsFromFile(path string) ([]models.Job, error) {
	jobs, err := s.LoadJobsFromFile(path)
	if err != nil {
		return nil, err
	}
	for _, j := range jobs {
		if err := s.AddJob(j); err != nil {
			return nil, fmt.Errorf("schedule job %q: %w", j.ID, err)
		}
	}
	return jobs, nil
}

// ---------- helpers ----------

func (s *JobSchedulerService) normalizePath(path string) (string, error) {
	p := strings.TrimSpace(path)
	if p == "" {
		return "", fmt.Errorf("jobs file path is empty")
	}

	expanded, err := expandUser(p)
	if err != nil {
		return "", err
	}

	abs, err := filepath.Abs(expanded)
	if err != nil {
		return "", fmt.Errorf("abs(%q): %w", expanded, err)
	}

	return abs, nil
}

func (s *JobSchedulerService) readFile(absPath string) ([]byte, error) {
	b, err := os.ReadFile(absPath)
	if err != nil {
		return nil, fmt.Errorf("read %q: %w", absPath, err)
	}
	return b, nil
}

func (s *JobSchedulerService) parseJobsFileStrict(data []byte, absPath string) (*config.JobsFile, error) {
	var jf config.JobsFile

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	if err := dec.Decode(&jf); err != nil {
		return nil, fmt.Errorf("parse %q: %w", absPath, err)
	}

	if len(jf.Jobs) == 0 {
		return nil, fmt.Errorf("no jobs defined in %q", absPath)
	}

	return &jf, nil
}

func (s *JobSchedulerService) convertAndValidateJobs(jf *config.JobsFile, baseDir string) ([]models.Job, error) {
	out := make([]models.Job, 0, len(jf.Jobs))

	seen := make(map[string]struct{}, len(jf.Jobs))

	for i, e := range jf.Jobs {
		if err := validateJobEntry(i, e); err != nil {
			return nil, err
		}
		if _, ok := seen[e.ID]; ok {
			return nil, fmt.Errorf("jobs[%d].id duplicate: %q", i, e.ID)
		}
		seen[e.ID] = struct{}{}

		scriptAbs, err := resolveScriptPath(baseDir, e.Script)
		if err != nil {
			return nil, fmt.Errorf("jobs[%d].script: %w", i, err)
		}
		if err := ensureFileExists(scriptAbs); err != nil {
			return nil, fmt.Errorf("jobs[%d].script: %w", i, err)
		}

		out = append(out, models.Job{
			ID:           e.ID,
			Schedule:     e.Schedule,
			ScriptPath:   scriptAbs,
			Args:         e.Args,
			Description:  e.Description,
			Tags:         e.Tags,
			AllowOverlap: e.AllowOverlap,
		})
	}

	return out, nil
}

func validateJobEntry(i int, e config.JobEntry) error {
	if strings.TrimSpace(e.ID) == "" {
		return fmt.Errorf("jobs[%d].id is required", i)
	}
	if strings.TrimSpace(e.Schedule) == "" {
		return fmt.Errorf("jobs[%d].schedule is required (jobID=%s)", i, e.ID)
	}
	if strings.TrimSpace(e.Script) == "" {
		return fmt.Errorf("jobs[%d].script is required (jobID=%s)", i, e.ID)
	}
	return nil
}

func resolveScriptPath(baseDir, script string) (string, error) {
	s := strings.TrimSpace(script)

	expanded, err := expandUser(s)
	if err != nil {
		return "", err
	}

	if !filepath.IsAbs(expanded) {
		expanded = filepath.Join(baseDir, expanded)
	}

	abs, err := filepath.Abs(expanded)
	if err != nil {
		return "", fmt.Errorf("abs(%q): %w", expanded, err)
	}

	return abs, nil
}

func ensureFileExists(absPath string) error {
	st, err := os.Stat(absPath)
	if err != nil {
		return fmt.Errorf("not found: %q (%v)", absPath, err)
	}
	if st.IsDir() {
		return fmt.Errorf("is a directory: %q", absPath)
	}
	return nil
}

// expandUser supports "~" and "~/" on Unix-like environments.
// It's harmless on Windows if "~" isn't used.
func expandUser(p string) (string, error) {
	p = strings.TrimSpace(p)
	if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("get home dir: %w", err)
		}
		if p == "~" {
			return home, nil
		}
		return filepath.Join(home, p[2:]), nil
	}
	return p, nil
}
