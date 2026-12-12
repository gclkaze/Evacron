package runtime

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"time"

	"github.com/gclkaze/evacron/internal/events"
	"github.com/gclkaze/evacron/internal/services"
	"github.com/gclkaze/evacron/pkg/models"
)

type CommandRunner struct {
	Bus     *events.Bus
	evaPath string
	evaArgs []string
	logger  *services.JobRingLogger
}

func NewCommandRunner(bus *events.Bus) *CommandRunner {
	return &CommandRunner{Bus: bus}
}

func (r *CommandRunner) Listen(jobID string, b int) (<-chan events.ScriptEvent, func()) {
	return r.Bus.Subscribe(jobID, b)
}

func (r *CommandRunner) Setup(path string, evaArgs []string, logger *services.JobRingLogger) {
	r.evaArgs = evaArgs
	r.evaPath = path
	r.logger = logger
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

	if err := models.ValidateJobID(job.ID); err != nil {
		return fmt.Errorf("invalid job.ID %q: %w", job.ID, err)
	}

	r.logger.RegisterJob(job.ID)

	// On Windows, scripts often need to run via cmd.exe /C or powershell.
	// If job.ScriptPath points to an .exe, exec.Command works directly.
	// If it points to .bat/.cmd, use cmd.exe.
	cmd := r.buildCommand(job)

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

	go func() {
		<-ctx.Done()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		streamLines(ctx, r.Bus, job.ID, events.EventStdout, stdout, r.logger)
	}()
	go func() {
		defer wg.Done()
		streamLines(ctx, r.Bus, job.ID, events.EventStderr, stderr, r.logger)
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

/*func streamLines(ctx context.Context, bus *events.Bus, jobID string, typ events.EventType, rc interface{ Read([]byte) (int, error) }) {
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
}*/

func streamLinesOld(ctx context.Context, bus *events.Bus, jobID string, typ events.EventType, r io.Reader) {
	sc := bufio.NewScanner(r)
	buf := make([]byte, 64*1024)
	sc.Buffer(buf, 1024*1024)

	canceled := false

	for sc.Scan() {
		if !canceled {
			select {
			case <-ctx.Done():
				canceled = true
				bus.Publish(events.ScriptEvent{
					JobID: jobID,
					Type:  events.EventError,
					Time:  time.Now().UTC(),
					Text:  "stream canceled: " + ctx.Err().Error(),
				})
			default:
			}
		}

		// Still publish lines even after cancel (or you can skip publishing but MUST drain)
		bus.Publish(events.ScriptEvent{
			JobID: jobID,
			Type:  typ,
			Time:  time.Now().UTC(),
			Text:  sc.Text(),
		})

		fmt.Print(sc.Text())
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

func streamLines(
	ctx context.Context,
	bus *events.Bus,
	jobID string,
	typ events.EventType,
	rc io.ReadCloser,
	logger *services.JobRingLogger,
) {
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = rc.Close()
		case <-done:
		}
	}()
	defer close(done)
	// Ensure we always close the stream reader.
	// Closing rc will unblock the scanner if ctx cancels.
	defer func() { _ = rc.Close() }()

	sc := bufio.NewScanner(rc)

	// If lines can be long, increase token size.
	// Default is ~64K; raise to 1MB (tune as needed).
	sc.Buffer(make([]byte, 64*1024), 1024*1024)

	// Trim trailing '\r' on Windows CRLF
	sc.Split(splitLinesTrimCR)

	for {
		// If canceled, stop (and rc will be closed by defer).
		select {
		case <-ctx.Done():
			bus.Publish(events.ScriptEvent{
				JobID: jobID,
				Type:  events.EventError, // or EventDebug if you have it
				Time:  time.Now().UTC(),
				Text:  fmt.Sprintf("%s stream canceled: %v", typ, ctx.Err()),
			})
			return
		default:
		}

		// Read next line. Scan() blocks until it has a token or EOF/error.
		if !sc.Scan() {
			// EOF or scanner error
			if err := sc.Err(); err != nil {
				bus.Publish(events.ScriptEvent{
					JobID: jobID,
					Type:  events.EventError,
					Time:  time.Now().UTC(),
					Text:  fmt.Sprintf("%s scanner error: %v", typ, err),
				})
			}
			return
		}

		// Publish line immediately
		bus.Publish(events.ScriptEvent{
			JobID: jobID,
			Type:  typ,
			Time:  time.Now().UTC(),
			Text:  sc.Text(),
		})

		logger.AddLog(jobID, sc.Text())
		//		fmt.Println(sc.Text())
	}
}

// splitLinesTrimCR is like bufio.ScanLines but removes a trailing '\r' (Windows CRLF).
func splitLinesTrimCR(data []byte, atEOF bool) (advance int, token []byte, err error) {
	adv, tok, err := bufio.ScanLines(data, atEOF)
	if err != nil || tok == nil {
		return adv, tok, err
	}
	tok = bytes.TrimSuffix(tok, []byte{'\r'})
	return adv, tok, nil
}

// buildCommand builds the child process with a minimal environment (see
// ChildEnvAllowlist): the parent's secrets are not inherited.
func (r *CommandRunner) buildCommand(job models.Job) *exec.Cmd {
	cmd := r.buildCommandRaw(job)
	cmd.Env = childEnv(os.Environ())
	return cmd
}

func (r *CommandRunner) buildCommandRaw(job models.Job) *exec.Cmd {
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
		return getEvaCommand(r.evaPath, r.evaArgs, job)
		//return exec.Command(job.ScriptPath, job.Args...)
	default:
		return exec.Command(job.ScriptPath, job.Args...)
	}
}

func getEvaCommand(evaExec string, globalArgs []string, job models.Job) *exec.Cmd {
	var args []string

	args = append(args, job.ScriptPath)
	args = append(args, globalArgs...)
	args = append(args, job.Args...)
	cmd := exec.Command(evaExec, args...)
	/*	cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr*/
	return cmd
	//	return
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
