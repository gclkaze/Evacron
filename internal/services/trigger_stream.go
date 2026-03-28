package services

import (
	"context"
	"encoding/json"

	"github.com/coder/websocket"
	"github.com/gclkaze/evacron/internal/executor"
	"github.com/gclkaze/evacron/pkg/models"
)

type triggerStreamer struct {
	conn     *websocket.Conn
	executor *executor.OnceExecutor
}

func newTriggerStreamer(conn *websocket.Conn, ex *executor.OnceExecutor) *triggerStreamer {
	return &triggerStreamer{conn: conn, executor: ex}
}

func (t *triggerStreamer) writeLine(ctx context.Context, line models.ExecutionOutput) error {
	b, _ := json.Marshal(line)
	return t.conn.Write(ctx, websocket.MessageText, b)
}

func (t *triggerStreamer) writeResult(ctx context.Context, result models.ExecutionResult) error {
	b, _ := json.Marshal(result)
	return t.conn.Write(ctx, websocket.MessageText, b)
}
func (t *triggerStreamer) drainOutput(ctx context.Context) error {
	for line := range t.executor.OutputCh() {
		if err := t.writeLine(ctx, line); err != nil {
			return err
		}
	}
	return nil
}

func (t *triggerStreamer) stream(ctx context.Context) error {
	for {
		select {
		case line, ok := <-t.executor.OutputCh():
			if !ok {
				continue
			}
			if err := t.writeLine(ctx, line); err != nil {
				return err
			}
		case result := <-t.executor.DoneCh():
			if err := t.drainOutput(ctx); err != nil {
				return err
			}
			return t.writeResult(ctx, result)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
