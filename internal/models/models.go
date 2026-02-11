package models

import "time"

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusTimeout   = "timeout"
)

type Submission struct {
	ID         string    `json:"id"`
	Username   string    `json:"username"`
	Code       string    `json:"code"`
	Status     string    `json:"status"`
	Stdout     string    `json:"stdout,omitempty"`
	Stderr     string    `json:"stderr,omitempty"`
	ExitCode   int       `json:"exit_code"`
	ExecTimeMs int64     `json:"exec_time_ms"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type SubmitRequest struct {
	Username string `json:"username"`
	Code     string `json:"code"`
}

type SubmitResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

type SubmissionMessage struct {
	ID       string `json:"id"`
	Username string `json:"username"`
	Code     string `json:"code"`
}

type ResultMessage struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	Stdout     string `json:"stdout,omitempty"`
	Stderr     string `json:"stderr,omitempty"`
	ExitCode   int    `json:"exit_code"`
	ExecTimeMs int64  `json:"exec_time_ms"`
}

type ExecutionResult struct {
	Stdout     string
	Stderr     string
	ExitCode   int
	ExecTimeMs int64
	TimedOut   bool
}

type LeaderboardEntry struct {
	Rank       int    `json:"rank"`
	ID         string `json:"id"`
	Username   string `json:"username"`
	ExecTimeMs int64  `json:"exec_time_ms"`
	Status     string `json:"status"`
}
