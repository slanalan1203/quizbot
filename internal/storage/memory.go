//go:build !solution

package storage

import (
	"context"
	"errors"
	"sync"

	"gitlab.com/slon/shad-go/Exam-1-QuizBot/quizbot/internal/quiz"
)

// MemoryStorage реализует Storage в памяти.
type MemoryStorage struct {
	mu      sync.RWMutex
	quizzes map[string]*quiz.Quiz
	runs    map[string]*quiz.QuizRun
}

// NewMemoryStorage создаёт новый MemoryStorage.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		quizzes: make(map[string]*quiz.Quiz),
		runs:    make(map[string]*quiz.QuizRun),
	}
}

// SaveQuiz сохраняет квиз.
func (s *MemoryStorage) SaveQuiz(ctx context.Context, q *quiz.Quiz) error {
	_ = ctx

	if q == nil {
		return errors.New("quiz is nil")
	}

	if q.ID == "" {
		return errors.New("quiz id is empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.quizzes[q.ID] = cloneQuiz(q)

	return nil
}

// GetQuiz возвращает квиз по ID.
func (s *MemoryStorage) GetQuiz(ctx context.Context, id string) (*quiz.Quiz, error) {
	_ = ctx

	s.mu.RLock()
	defer s.mu.RUnlock()

	q, ok := s.quizzes[id]
	if !ok {
		return nil, errors.New("quiz not found")
	}

	return cloneQuiz(q), nil
}

// ListQuizzes возвращает список квизов пользователя.
func (s *MemoryStorage) ListQuizzes(ctx context.Context, ownerID int64) ([]*quiz.Quiz, error) {
	_ = ctx

	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*quiz.Quiz, 0)

	for _, q := range s.quizzes {
		if q.OwnerID == ownerID {
			result = append(result, cloneQuiz(q))
		}
	}

	return result, nil
}

// DeleteQuiz удаляет квиз.
func (s *MemoryStorage) DeleteQuiz(ctx context.Context, id string) error {
	_ = ctx

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.quizzes[id]; !ok {
		return errors.New("quiz not found")
	}

	delete(s.quizzes, id)

	return nil
}

// SaveRun сохраняет запуск квиза.
func (s *MemoryStorage) SaveRun(ctx context.Context, run *quiz.QuizRun) error {
	_ = ctx

	if run == nil {
		return errors.New("run is nil")
	}

	if run.ID == "" {
		return errors.New("run id is empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.runs[run.ID] = cloneRun(run)

	return nil
}

// GetRun возвращает запуск по ID.
func (s *MemoryStorage) GetRun(ctx context.Context, id string) (*quiz.QuizRun, error) {
	_ = ctx

	s.mu.RLock()
	defer s.mu.RUnlock()

	run, ok := s.runs[id]
	if !ok {
		return nil, errors.New("run not found")
	}

	return cloneRun(run), nil
}

// ListRuns возвращает список запусков квиза.
func (s *MemoryStorage) ListRuns(ctx context.Context, quizID string) ([]*quiz.QuizRun, error) {
	_ = ctx

	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*quiz.QuizRun, 0)

	for _, run := range s.runs {
		if run.QuizID == quizID {
			result = append(result, cloneRun(run))
		}
	}

	return result, nil
}

// UpdateRun обновляет данные запуска.
func (s *MemoryStorage) UpdateRun(ctx context.Context, run *quiz.QuizRun) error {
	_ = ctx

	if run == nil {
		return errors.New("run is nil")
	}

	if run.ID == "" {
		return errors.New("run id is empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.runs[run.ID]; !ok {
		return errors.New("run not found")
	}

	s.runs[run.ID] = cloneRun(run)

	return nil
}

func cloneQuiz(src *quiz.Quiz) *quiz.Quiz {
	if src == nil {
		return nil
	}

	dst := *src
	if src.Settings.Registration != nil {
		dst.Settings.Registration = append([]string(nil), src.Settings.Registration...)
	}

	if src.Questions != nil {
		dst.Questions = make([]quiz.Question, len(src.Questions))
		for i, q := range src.Questions {
			copied := q
			if q.Options != nil {
				copied.Options = append([]string(nil), q.Options...)
			}

			if q.Shuffle != nil {
				val := *q.Shuffle
				copied.Shuffle = &val
			}

			dst.Questions[i] = copied
		}
	}

	return &dst
}

func cloneRun(src *quiz.QuizRun) *quiz.QuizRun {
	if src == nil {
		return nil
	}

	dst := *src
	if src.Participants != nil {
		dst.Participants = make(map[int64]*quiz.Participant, len(src.Participants))
		for id, p := range src.Participants {
			cp := *p
			if cp.RegData != nil {
				cp.RegData = copyStringMap(cp.RegData)
			}

			dst.Participants[id] = &cp
		}
	}

	if src.Answers != nil {
		dst.Answers = make(map[int64][]quiz.Answer, len(src.Answers))
		for id, answers := range src.Answers {
			dst.Answers[id] = append([]quiz.Answer(nil), answers...)
		}
	}

	return &dst
}

func copyStringMap(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}

	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}

	return dst
}
