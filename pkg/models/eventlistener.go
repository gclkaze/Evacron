package models

import "github.com/gclkaze/evacron/internal/events"

type EventListener interface {
	Listen(jobID string, b int) (<-chan events.ScriptEvent, func())
}
