package config

type JobsFile struct {
	Jobs []JobEntry `json:"jobs"`
}

type JobEntry struct {
	ID           string   `json:"id"`
	Schedule     string   `json:"schedule"`
	Script       string   `json:"script"`
	Args         []string `json:"args,omitempty"`
	Description  string   `json:"description,omitempty"`
	Tags         []string `json:"tags,omitempty"`
	AllowOverlap bool     `json:"allowOverlap,omitempty"`
}
