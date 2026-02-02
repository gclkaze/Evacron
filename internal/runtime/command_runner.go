package runtime

import (
	"bufio"
	"context"
	"fmt"
	"os/exec"
	"runtime"
	"sync"
	"time"

	"github.com/gclkaze/evacron/internal/events"
	"github.com/gclkaze/evacron/pkg/models"
)

type CommandRunner struct {
	Bus *events.Bus
}

func NewCommandRunner(bus *events.Bus) *CommandRunner {
	return &CommandRunner{Bus: bus}
}

func (r *CommandRunner) Run(ctx context.Context, job models.Job) error {
	if r.Bus == nil {
		return fmt.Errorf("CommandRunner.Bus is nil")
	}
	if job.ID == "" {
		return fmt.Errorf("job.ID is required")
	}
	if job.ScriptPath == "" {
		return fmt.Errorf("job.ScriptPath is required")
	}

	// On Windows, scripts often need to run via cmd.exe /C or powershell.
	// If job.ScriptPath points to an .exe, exec.Command works directly.
	// If it points to .bat/.cmd, use cmd.exe.
	cmd := buildCommand(job)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("stderr pipe: %w", err)
	}

	r.Bus.Publish(events.ScriptEvent{
		JobID: job.ID,
		Type:  events.EventStarted,
		Time:  time.Now().UTC(),
		Text:  job.ScriptPath,
	})

	if err := cmd.Start(); err != nil {
		r.Bus.Publish(events.ScriptEvent{
			JobID: job.ID,
			Type:  events.EventError,
			Time:  time.Now().UTC(),
			Text:  fmt.Sprintf("start failed: %v", err),
		})
		return fmt.Errorf("start: %w", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		streamLines(ctx, r.Bus, job.ID, events.EventStdout, stdout)
	}()
	go func() {
		defer wg.Done()
		streamLines(ctx, r.Bus, job.ID, events.EventStderr, stderr)
	}()

	waitErr := cmd.Wait()
	wg.Wait()

	exitCode := 0
	if cmd.ProcessState != nil {
		exitCode = cmd.ProcessState.ExitCode()
	}
	r.Bus.Publish(events.ScriptEvent{
		JobID:    job.ID,
		Type:     events.EventExited,
		Time:     time.Now().UTC(),
		ExitCode: &exitCode,
		Text:     "process exited",
	})

	if waitErr != nil {
		r.Bus.Publish(events.ScriptEvent{
			JobID: job.ID,
			Type:  events.EventError,
			Time:  time.Now().UTC(),
			Text:  fmt.Sprintf("wait error: %v", waitErr),
		})
		return fmt.Errorf("wait: %w", waitErr)
	}

	return nil
}

func streamLines(ctx context.Context, bus *events.Bus, jobID string, typ events.EventType, rc interface{ Read([]byte) (int, error) }) {
	sc := bufio.NewScanner(rc)
	// Increase token limit (default 64K) to avoid truncation for long lines.
	buf := make([]byte, 0, 64*1024)
	sc.Buffer(buf, 1024*1024)

	for sc.Scan() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		bus.Publish(events.ScriptEvent{
			JobID: jobID,
			Type:  typ,
			Time:  time.Now().UTC(),
			Text:  sc.Text(),
		})
	}
	if err := sc.Err(); err != nil {
		bus.Publish(events.ScriptEvent{
			JobID: jobID,
			Type:  events.EventError,
			Time:  time.Now().UTC(),
			Text:  fmt.Sprintf("%s scanner error: %v", typ, err),
		})
	}
}

func buildCommand(job models.Job) *exec.Cmd {
	// If you *know* ScriptPath is always an exe, you can just do:
	// return exec.CommandContext(ctx, job.ScriptPath, job.Args...)
	//
	// But scripts on Windows often need cmd.exe /C.
	// Here we do a simple extension-based approach.
	ext := ""
	if len(job.ScriptPath) >= 4 {
		ext = job.ScriptPath[len(job.ScriptPath)-4:]
	}
	switch runtime.GOOS {
	case "windows":
		// .bat/.cmd need cmd.exe /C
		if endsWithIgnoreCase(job.ScriptPath, ".bat") || endsWithIgnoreCase(job.ScriptPath, ".cmd") {
			args := append([]string{"/C", job.ScriptPath}, job.Args...)
			return exec.Command("cmd.exe", args...)
		}
		// PowerShell scripts
		if endsWithIgnoreCase(job.ScriptPath, ".ps1") {
			args := append([]string{"-NoProfile", "-ExecutionPolicy", "Bypass", "-File", job.ScriptPath}, job.Args...)
			return exec.Command("powershell.exe", args...)
		}
		_ = ext
		return exec.Command(job.ScriptPath, job.Args...)
	default:
		return exec.Command(job.ScriptPath, job.Args...)
	}
}

func endsWithIgnoreCase(s, suffix string) bool {
	if len(s) < len(suffix) {
		return false
	}
	a := s[len(s)-len(suffix):]
	// cheap ascii-only case fold good enough for file extensions
	for i := 0; i < len(a); i++ {
		c1 := a[i]
		c2 := suffix[i]
		if c1 >= 'A' && c1 <= 'Z' {
			c1 = c1 - 'A' + 'a'
		}
		if c2 >= 'A' && c2 <= 'Z' {
			c2 = c2 - 'A' + 'a'
		}
		if c1 != c2 {
			return false
		}
	}
	return true
}
