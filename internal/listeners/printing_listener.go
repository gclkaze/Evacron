package listeners

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/gclkaze/evacron/internal/events"
)

type PrintingListener struct {
	Out io.Writer
}

func NewPrintingListener(out io.Writer) *PrintingListener {
	return &PrintingListener{Out: out}
}

func (l *PrintingListener) Listen(ctx context.Context, bus *events.Bus) {
	if l.Out == nil {
		return
	}
	ch, unsub := bus.SubscribeAll(256)
	defer unsub()

	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-ch:
			if !ok {
				return
			}
			l.printEvent(e)
		}
	}
}

func (l *PrintingListener) printEvent(e events.ScriptEvent) {
	ts := e.Time
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	switch e.Type {
	case events.EventStarted:
		fmt.Fprintf(l.Out, "[%s] job=%s START %s\n", ts.Format(time.RFC3339Nano), e.JobID, e.Text)
	case events.EventStdout:
		fmt.Fprintf(l.Out, "[%s] job=%s STDOUT %s\n", ts.Format(time.RFC3339Nano), e.JobID, e.Text)
	case events.EventStderr:
		fmt.Fprintf(l.Out, "[%s] job=%s STDERR %s\n", ts.Format(time.RFC3339Nano), e.JobID, e.Text)
	case events.EventExited:
		code := -1
		if e.ExitCode != nil {
			code = *e.ExitCode
		}
		fmt.Fprintf(l.Out, "[%s] job=%s EXIT code=%d\n", ts.Format(time.RFC3339Nano), e.JobID, code)
	case events.EventError:
		fmt.Fprintf(l.Out, "[%s] job=%s ERROR %s\n", ts.Format(time.RFC3339Nano), e.JobID, e.Text)
	default:
		fmt.Fprintf(l.Out, "[%s] job=%s %s %s\n", ts.Format(time.RFC3339Nano), e.JobID, e.Type, e.Text)
	}
}
