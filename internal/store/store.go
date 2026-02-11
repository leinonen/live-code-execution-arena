package store

import (
	"sort"
	"sync"
	"time"

	"live-code-execution-area/internal/models"
)

type Store struct {
	mu          sync.RWMutex
	submissions map[string]*models.Submission
}

func New() *Store {
	return &Store{
		submissions: make(map[string]*models.Submission),
	}
}

func (s *Store) Save(sub *models.Submission) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submissions[sub.ID] = sub
}

func (s *Store) Get(id string) (*models.Submission, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sub, ok := s.submissions[id]
	if !ok {
		return nil, false
	}
	copy := *sub
	return &copy, true
}

func (s *Store) UpdateFromResult(result *models.ResultMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.submissions[result.ID]
	if !ok {
		return
	}
	sub.Status = result.Status
	sub.Stdout = result.Stdout
	sub.Stderr = result.Stderr
	sub.ExitCode = result.ExitCode
	sub.ExecTimeMs = result.ExecTimeMs
	sub.UpdatedAt = time.Now()
}

func (s *Store) Leaderboard() []models.LeaderboardEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var completed []*models.Submission
	for _, sub := range s.submissions {
		if sub.Status == models.StatusCompleted {
			completed = append(completed, sub)
		}
	}

	sort.Slice(completed, func(i, j int) bool {
		return completed[i].ExecTimeMs < completed[j].ExecTimeMs
	})

	entries := make([]models.LeaderboardEntry, len(completed))
	for i, sub := range completed {
		entries[i] = models.LeaderboardEntry{
			Rank:       i + 1,
			ID:         sub.ID,
			Username:   sub.Username,
			ExecTimeMs: sub.ExecTimeMs,
			Status:     sub.Status,
		}
	}
	return entries
}
