// services/job_ring_logger.go
package services

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gclkaze/evacron/internal/output"
	"github.com/gclkaze/evacron/pkg/models"
	"github.com/magiconair/properties"
	"gopkg.in/natefinch/lumberjack.v2"
)

// ExecutionLoggers holds per-job loggers and their folder path.
type ExecutionLoggers struct {
	executionPath string
	access        *log.Logger
	error         *log.Logger
}

// JobRingLogger maintains rotating loggers per job ID.
type JobRingLogger struct {
	props *properties.Properties

	logPath       string
	errorLogName  string
	accessLogName string

	// Rotation config (lumberjack)
	maxSizeMB  int  // ring_max_size (MB)
	maxBackups int  // ring_max_backups (count)
	maxAgeDays int  // ring_max_age (days)
	compress   bool // ring_max_compress (bool)

	mu      sync.RWMutex
	loggers map[string]*ExecutionLoggers

	logger output.Printer
}

// NewJobRingLogger constructs a JobRingLogger and reads filenames + ring settings from properties.
//
// Filenames:
// - cron_circular_error_filename default: "error.log"
// - cron_circular_log_filename   default: "logs.log"
//
// Rotation keys:
// - ring_max_size      (MB)   default: 10
// - ring_max_backups   (cnt)  default: 5
// - ring_max_age       (days) default: 30
// - ring_max_compress  (bool) default: true
func NewJobRingLogger(props *properties.Properties, logPath string, logger output.Printer) (*JobRingLogger, error) {
	if props == nil {
		return nil, fmt.Errorf("props is nil")
	}
	if strings.TrimSpace(logPath) == "" {
		return nil, fmt.Errorf("logPath is empty")
	}

	abs, err := filepath.Abs(logPath)
	if err != nil {
		return nil, fmt.Errorf("abs(logPath): %w", err)
	}

	// Ensure base log dir exists
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir logPath: %w", err)
	}

	l := &JobRingLogger{
		props:         props,
		logPath:       abs,
		errorLogName:  strings.TrimSpace(props.GetString("cron_circular_error_filename", "error.log")),
		accessLogName: strings.TrimSpace(props.GetString("cron_circular_log_filename", "logs.log")),

		maxSizeMB:  props.GetInt("ring_max_size", 10),
		maxBackups: props.GetInt("ring_max_backups", 5),
		maxAgeDays: props.GetInt("ring_max_age", 30),
		compress:   props.GetBool("ring_max_compress", true),

		loggers: make(map[string]*ExecutionLoggers),
		logger:  logger,
	}

	// Defensive defaults if config returns empty
	if l.errorLogName == "" {
		l.errorLogName = "error.log"
	}
	if l.accessLogName == "" {
		l.accessLogName = "logs.log"
	}

	// Defensive bounds for rotation settings
	if l.maxSizeMB <= 0 {
		l.maxSizeMB = 10
	}
	if l.maxBackups < 0 {
		l.maxBackups = 0
	}
	if l.maxAgeDays < 0 {
		l.maxAgeDays = 0
	}

	return l, nil
}

// RegisterJob registers a jobID and creates its rotating loggers if not already registered.
//
// Files:
//
//	{{logPath}}/{{JobId}}/{{cron_circular_log_filename}}
//	{{logPath}}/{{JobId}}/{{cron_circular_error_filename}}
func (r *JobRingLogger) RegisterJob(jobID string) error {
	jobID = strings.TrimSpace(jobID)
	if jobID == "" {
		return fmt.Errorf("jobID is empty")
	}
	if err := models.ValidateJobID(jobID); err != nil {
		return fmt.Errorf("invalid jobID %q: %w", jobID, err)
	}

	// Fast path: already exists
	r.mu.RLock()
	if _, ok := r.loggers[jobID]; ok {
		r.mu.RUnlock()
		return nil
	}
	r.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()

	// Double-check under write lock
	if _, ok := r.loggers[jobID]; ok {
		return nil
	}

	jobDir := filepath.Join(r.logPath, jobID)
	if err := os.MkdirAll(jobDir, 0o755); err != nil {
		return fmt.Errorf("mkdir job log dir %q: %w", jobDir, err)
	}

	accessFile := filepath.Join(jobDir, r.accessLogName)
	errorFile := filepath.Join(jobDir, r.errorLogName)

	accessWriter := &lumberjack.Logger{
		Filename:   accessFile,
		MaxSize:    r.maxSizeMB,
		MaxBackups: r.maxBackups,
		MaxAge:     r.maxAgeDays,
		Compress:   r.compress,
	}
	errorWriter := &lumberjack.Logger{
		Filename:   errorFile,
		MaxSize:    r.maxSizeMB,
		MaxBackups: r.maxBackups,
		MaxAge:     r.maxAgeDays,
		Compress:   r.compress,
	}

	// We add our own timestamp for consistent UTC output.
	accessLogger := log.New(accessWriter, "", 0)
	errorLogger := log.New(errorWriter, "", 0)

	r.loggers[jobID] = &ExecutionLoggers{
		executionPath: jobDir,
		access:        accessLogger,
		error:         errorLogger,
	}

	return nil
}

// AddLog writes an access/info log line for a registered jobID.
func (r *JobRingLogger) AddLog(jobID string, msg string) error {
	lg, ok := r.getLoggers(jobID)
	if !ok {
		return fmt.Errorf("jobID %q not registered", jobID)
	}
	lg.access.Println(formatLogLine(msg))
	return nil
}

// AddErrorLog writes an error log line for a registered jobID.
func (r *JobRingLogger) AddErrorLog(jobID string, msg string) error {
	lg, ok := r.getLoggers(jobID)
	if !ok {
		return fmt.Errorf("jobID %q not registered", jobID)
	}
	lg.error.Println(formatLogLine(msg))
	return nil
}

// jobExists checks if a jobID is present in the internal map.
func (r *JobRingLogger) jobExists(jobID string) bool {
	jobID = strings.TrimSpace(jobID)
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.loggers[jobID]
	return ok
}

func (r *JobRingLogger) getLoggers(jobID string) (*ExecutionLoggers, bool) {
	jobID = strings.TrimSpace(jobID)
	if jobID == "" {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	lg, ok := r.loggers[jobID]
	return lg, ok
}

func formatLogLine(msg string) string {
	msg = strings.TrimRight(msg, "\r\n")
	return fmt.Sprintf("%s %s", time.Now().UTC().Format(time.RFC3339), msg)
}
