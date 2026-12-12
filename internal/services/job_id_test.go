package services

import "testing"

func TestRingLoggerRefusesEscapingJobID(t *testing.T) {
	r := &JobRingLogger{logPath: t.TempDir(), loggers: map[string]*ExecutionLoggers{}}
	for _, id := range []string{"../x", `..\x`, "a/b"} {
		if err := r.RegisterJob(id); err == nil {
			t.Errorf("%q accepted", id)
		}
	}
}
