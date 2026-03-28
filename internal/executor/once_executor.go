package executor

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/gclkaze/evacron/pkg/models"
)

type OnceExecutor struct {
	trigger  models.TriggerOperationMsg
	builder  CommandBuilder
	outputCh chan models.ExecutionOutput
	doneCh   chan models.ExecutionResult
}

func NewOnceExecutor(trigger models.TriggerOperationMsg, builder CommandBuilder) *OnceExecutor {
	return &OnceExecutor{
		trigger:  trigger,
		builder:  builder,
		outputCh: make(chan models.ExecutionOutput, 32),
		doneCh:   make(chan models.ExecutionResult, 1),
	}
}

func (e *OnceExecutor) OutputCh() <-chan models.ExecutionOutput {
	return e.outputCh
}

func (e *OnceExecutor) DoneCh() <-chan models.ExecutionResult {
	return e.doneCh
}
func (e *OnceExecutor) Run(ctx context.Context) {
	defer close(e.outputCh)

	for _, filePath := range e.trigger.Files {
		if err := e.runFile(ctx, filePath); err != nil {
			e.doneCh <- models.ExecutionResult{
				JobID:   e.trigger.JobID,
				Success: false,
				Error:   err.Error(),
			}
			return
		}
	}

	e.doneCh <- models.ExecutionResult{
		JobID:   e.trigger.JobID,
		Success: true,
	}
}
func (e *OnceExecutor) runFile(ctx context.Context, filePath string) error {
	cmd := e.builder.Build(filePath)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("stdout pipe: %w", err)
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start: %w", err)
	}

	go func() {
		<-ctx.Done()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}()

	e.streamPipes(filePath, stdout, stderr)
	return cmd.Wait()
}
func (e *OnceExecutor) streamPipes(filePath string, stdout, stderr io.ReadCloser) {
	var wg sync.WaitGroup
	wg.Add(2)
	go e.streamPipe(&wg, filePath, "stdout", stdout)
	go e.streamPipe(&wg, filePath, "stderr", stderr)
	wg.Wait()
}

func (e *OnceExecutor) streamPipe(wg *sync.WaitGroup, filePath, stream string, pipe io.ReadCloser) {
	defer wg.Done()
	scanner := bufio.NewScanner(pipe)
	for scanner.Scan() {
		e.outputCh <- models.ExecutionOutput{
			JobID:    e.trigger.JobID,
			FilePath: filePath,
			Stream:   stream,
			Line:     scanner.Text(),
		}
	}
}
