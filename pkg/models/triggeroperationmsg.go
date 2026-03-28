package models

type TriggerOperationStatus string

const (
	TriggerOperationStatusPending TriggerOperationStatus = "PENDING"
	TriggerOperationStatusAck     TriggerOperationStatus = "ACK"
	TriggerOperationStatusDone    TriggerOperationStatus = "DONE"
)

type TriggerOperationMsg struct {
	ID        string                 `json:"id"`
	Type      string                 `json:"type"`
	JobID     string                 `json:"jobId"`
	RuleID    string                 `json:"ruleId"`
	Files     []string               `json:"files"`
	Status    TriggerOperationStatus `json:"status"`
	DiagramID TriggerOperationStatus `json:"diagramID"`
}
