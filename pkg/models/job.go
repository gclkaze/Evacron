package models

import (
	"context"
	"time"
)

// ValueType describes the kind of value a job emits for a series/variable.
type ValueType string

const (
	ValueTypeBoolean ValueType = "boolean"
	ValueTypeInteger ValueType = "integer"
)

// Sample is a single time-series point produced by a job.
type Sample struct {
	Seq       uint64    // filled by your history/dispatcher (optional)
	Time      time.Time // timestamp (prefer time.Now().UTC())
	JobID     string
	Series    string // e.g. "soilcrates-up"
	ValueType ValueType
	BoolValue *bool
	IntValue  *int64
	Meta      map[string]string // optional extra info
}

// Job defines a scheduled unit of work.
type Job struct {
	ID          string // stable identifier, e.g. "soilcrates"
	Schedule    string // cron spec or @every spec, e.g. "@every 10s" or "*/10 * * * * *"
	ScriptPath  string // absolute path (recommended)
	Description string
	Tags        []string
	Args        []string // optional

	// Optional: if true, allow overlapping runs (generally false).
	AllowOverlap bool
}

// Runner executes a Job once.
type Runner interface {
	Run(ctx context.Context, job Job) error
}
