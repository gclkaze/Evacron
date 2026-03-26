package services

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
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

	theJobs map[string]models.Job
	path    string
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
		theJobs: make(map[string]models.Job),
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

func (s *JobSchedulerService) CommitJobs() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var jobs []models.Job
	for k := range s.theJobs {
		jobs = append(jobs, s.theJobs[k])
	}

	return s.SaveJobsToFile(s.path, jobs)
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
	s.theJobs[job.ID] = job
	return nil
}

// ReplaceJob removes existing job by ID (if present) and adds the new definition.
func (s *JobSchedulerService) ReplaceJob(job models.Job) error {
	_ = s.RemoveJob(job.ID)
	return s.AddJob(job)
}

func (s *JobSchedulerService) JobExists(jobID string) bool {
	_, ok := s.theJobs[jobID]
	if !ok {
		return false
	}

	_, ok = s.entries[jobID]
	return ok
}

func (s *JobSchedulerService) JobsExist(jobIDs []string) map[string]bool {
	exist := make(map[string]bool)
	for i := range jobIDs {
		res := s.JobExists(jobIDs[i])
		exist[jobIDs[i]] = res
	}
	return exist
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
	delete(s.theJobs, jobID)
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

	s.path = absPath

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

func (s *JobSchedulerService) SaveJobsToFile(path string, jobs []models.Job) error {
	absPath, err := s.normalizePath(path)
	if err != nil {
		return err
	}

	// Validate + normalize jobs before writing (stable output)
	if err := s.validateJobsForSave(jobs); err != nil {
		return err
	}

	jf := s.convertJobsToFile(jobs)

	// Pretty JSON, deterministic formatting
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	if err := enc.Encode(jf); err != nil {
		return fmt.Errorf("encode jobs file: %w", err)
	}

	// Ensure parent dir exists
	if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", filepath.Dir(absPath), err)
	}

	// Atomic write (write temp then rename)
	if err := atomicWriteFile(absPath, buf.Bytes(), 0o644); err != nil {
		return err
	}

	return nil
}
func (s *JobSchedulerService) validateJobsForSave(jobs []models.Job) error {
	seen := make(map[string]struct{}, len(jobs))

	for i, j := range jobs {
		j.ID = strings.TrimSpace(j.ID)
		j.Schedule = strings.TrimSpace(j.Schedule)
		j.ScriptPath = strings.TrimSpace(j.ScriptPath)

		if j.ID == "" {
			return fmt.Errorf("jobs[%d]: id is required", i)
		}
		if _, ok := seen[j.ID]; ok {
			return fmt.Errorf("duplicate job id: %q", j.ID)
		}
		seen[j.ID] = struct{}{}

		if j.Schedule == "" {
			return fmt.Errorf("jobs[%d] (%s): schedule is required", i, j.ID)
		}
		// Optional: if you already have schedule validation in your loader, reuse it here.
		// e.g. s.validateSchedule(j.Schedule)

		if j.ScriptPath == "" {
			return fmt.Errorf("jobs[%d] (%s): scriptPath is required", i, j.ID)
		}

		// Optional: if you want to ensure absolute paths (recommended)
		if !filepath.IsAbs(j.ScriptPath) {
			return fmt.Errorf("jobs[%d] (%s): scriptPath must be absolute, got %q", i, j.ID, j.ScriptPath)
		}
	}

	return nil
}

func (s *JobSchedulerService) convertJobsToFile(jobs []models.Job) config.JobsFile {
	// Make output stable: sort by ID (or Schedule, etc.)
	cp := make([]models.Job, 0, len(jobs))
	cp = append(cp, jobs...)

	sort.Slice(cp, func(i, j int) bool { return cp[i].ID < cp[j].ID })

	out := config.JobsFile{
		Jobs: make([]config.JobEntry, 0, len(cp)),
	}

	for _, j := range cp {
		out.Jobs = append(out.Jobs, config.JobEntry{
			ID:           j.ID,
			Schedule:     j.Schedule,
			Script:       j.ScriptPath,
			Description:  j.Description,
			Tags:         nilIfEmpty(j.Tags),
			Args:         nilIfEmpty(j.Args),
			AllowOverlap: j.AllowOverlap,
		})
	}

	return out
}

func nilIfEmpty[T any](s []T) []T {
	if len(s) == 0 {
		return nil
	}
	return s
}
func atomicWriteFile(dst string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dst)

	tmp, err := os.CreateTemp(dir, ".tmp-jobs-*.json")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpName := tmp.Name()

	// Always cleanup temp on failure
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()

	if err := tmp.Chmod(perm); err != nil {
		return fmt.Errorf("chmod temp file: %w", err)
	}

	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write temp file: %w", err)
	}

	// Ensure data hits disk before rename (best effort; especially useful on *nix)
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync temp file: %w", err)
	}

	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}

	// Rename is atomic on same filesystem
	if err := os.Rename(tmpName, dst); err != nil {
		return fmt.Errorf("rename temp -> dst: %w", err)
	}

	return nil
}
