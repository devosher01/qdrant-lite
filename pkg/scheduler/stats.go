package scheduler

import "sync/atomic"

type Stats struct {
	TasksExecuted      atomic.Uint64
	TasksFailed        atomic.Uint64
	TasksSkipped       atomic.Uint64
	CheckpointsWritten atomic.Uint64
}

type StatsSnapshot struct {
	TasksExecuted      uint64
	TasksFailed        uint64
	TasksSkipped       uint64
	CheckpointsWritten uint64
}

func (s *Stats) Snapshot() StatsSnapshot {
	return StatsSnapshot{
		TasksExecuted:      s.TasksExecuted.Load(),
		TasksFailed:        s.TasksFailed.Load(),
		TasksSkipped:       s.TasksSkipped.Load(),
		CheckpointsWritten: s.CheckpointsWritten.Load(),
	}
}
