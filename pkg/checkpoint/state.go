package checkpoint

import "time"

type TaskStatus int

const (
	Pending TaskStatus = iota
	Running
	Completed
	Failed
	Skipped
)

func (s TaskStatus) String() string {
	switch s {
	case Pending:
		return "pending"
	case Running:
		return "running"
	case Completed:
		return "completed"
	case Failed:
		return "failed"
	case Skipped:
		return "skipped"
	default:
		return "unknown"
	}
}

type State struct {
	DAGID     string                `json:"dag_id"`
	Tasks     map[string]TaskStatus `json:"tasks"`
	Errors    map[string]string     `json:"errors"`
	StartedAt time.Time             `json:"started_at"`
	UpdatedAt time.Time             `json:"updated_at"`
}
