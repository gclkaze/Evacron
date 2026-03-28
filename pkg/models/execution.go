package models

type ExecutionOutput struct {
	JobID    string `json:"jobId"`
	FilePath string `json:"filePath"`
	Stream   string `json:"stream"` // "stdout" or "stderr"
	Line     string `json:"line"`
}

type ExecutionResult struct {
	JobID   string `json:"jobId"`
	Success bool   `json:"success"`
	Error   string `json:"error,omitempty"`
}
