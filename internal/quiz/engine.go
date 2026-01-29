//go:build !solution

package quiz

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Engine реализует QuizEngine.
type Engine struct {
	mu        sync.RWMutex
	runs      map[string]*runState
	idCounter int64
	randMu    sync.Mutex
	rand      *rand.Rand
}

type runState struct {
	mu                 sync.Mutex
	quiz               *Quiz
	run                *QuizRun
	currentQuestion    int
	questionStartTimes []time.Time
	questionDurations  []time.Duration
	expectedCount      int
	answered           map[int64]struct{}
	events             chan QuizEvent
	notifyCh           chan struct{}
	ctx                context.Context
	cancel             context.CancelFunc
}

// NewEngine создаёт новый QuizEngine.
func NewEngine() *Engine {
	return &Engine{
		runs: make(map[string]*runState),
		rand: rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// LoadQuiz парсит JSON и создаёт квиз.
func (e *Engine) LoadQuiz(data []byte) (*Quiz, error) {
	var payload struct {
		Title     string     `json:"title"`
		Settings  Settings   `json:"settings"`
		Questions []Question `json:"questions"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, err
	}

	title := strings.TrimSpace(payload.Title)
	if title == "" {
		return nil, errors.New("title is required")
	}

	if payload.Settings.TimePerQuestion <= 0 {
		return nil, errors.New("time_per_question is required")
	}

	if payload.Settings.MaxParticipants < 0 {
		return nil, errors.New("max_participants must be >= 0")
	}

	if len(payload.Questions) == 0 {
		return nil, errors.New("questions are required")
	}

	if payload.Settings.Registration == nil {
		payload.Settings.Registration = []string{}
	}

	for i := range payload.Questions {
		q := &payload.Questions[i]
		if strings.TrimSpace(q.Text) == "" {
			return nil, fmt.Errorf("question %d: text is required", i)
		}

		if len(q.Options) < 2 || len(q.Options) > len(AnswerLetters) {
			return nil, fmt.Errorf("question %d: options must be 2-6", i)
		}

		if q.Correct < 0 || q.Correct >= len(q.Options) {
			return nil, fmt.Errorf("question %d: invalid correct index", i)
		}

		if q.Points < 0 {
			return nil, fmt.Errorf("question %d: points must be >= 0", i)
		}

		if q.Points == 0 {
			q.Points = 1
		}

		if q.Time < 0 {
			return nil, fmt.Errorf("question %d: time must be >= 0", i)
		}

		if q.Time == 0 {
			q.Time = payload.Settings.TimePerQuestion
		}

		if q.Shuffle == nil {
			val := payload.Settings.ShuffleAnswers
			q.Shuffle = &val
		}
	}

	quiz := &Quiz{
		ID:        e.nextID("quiz"),
		Title:     title,
		Settings:  payload.Settings,
		Questions: payload.Questions,
		CreatedAt: time.Now(),
	}

	return quiz, nil
}

// StartRun создаёт новый запуск квиза.
func (e *Engine) StartRun(ctx context.Context, quiz *Quiz) (*QuizRun, error) {
	_ = ctx

	if quiz == nil {
		return nil, errors.New("quiz is nil")
	}

	if len(quiz.Questions) == 0 {
		return nil, errors.New("quiz has no questions")
	}

	prepared := e.prepareQuizForRun(quiz)
	if prepared == nil {
		return nil, errors.New("failed to prepare quiz")
	}

	run := &QuizRun{
		ID:           e.nextID("run"),
		QuizID:       quiz.ID,
		Status:       RunStatusLobby,
		Participants: make(map[int64]*Participant),
		Answers:      make(map[int64][]Answer),
	}

	state := &runState{
		quiz:            prepared,
		run:             run,
		currentQuestion: -1,
		notifyCh:        make(chan struct{}, 1),
	}

	e.mu.Lock()
	e.runs[run.ID] = state
	e.mu.Unlock()

	return run, nil
}

// JoinRun добавляет участника в запуск квиза.
func (e *Engine) JoinRun(ctx context.Context, runID string, participant *Participant) error {
	_ = ctx

	if participant == nil {
		return errors.New("participant is nil")
	}

	state := e.getRunState(runID)
	if state == nil {
		return errors.New("run not found")
	}

	state.mu.Lock()
	defer state.mu.Unlock()

	if state.run.Status == RunStatusFinished {
		return errors.New("run is finished")
	}

	if _, exists := state.run.Participants[participant.TelegramID]; exists {
		return errors.New("participant already joined")
	}

	if state.quiz.Settings.MaxParticipants > 0 &&
		len(state.run.Participants) >= state.quiz.Settings.MaxParticipants {
		return errors.New("participants limit reached")
	}

	copyParticipant := *participant
	if copyParticipant.JoinedAt.IsZero() {
		copyParticipant.JoinedAt = time.Now()
	}

	if copyParticipant.RegData != nil {
		copyParticipant.RegData = copyStringMap(copyParticipant.RegData)
	} else {
		copyParticipant.RegData = map[string]string{}
	}

	state.run.Participants[participant.TelegramID] = &copyParticipant
	if state.run.Answers == nil {
		state.run.Answers = make(map[int64][]Answer)
	}

	state.run.Answers[participant.TelegramID] = []Answer{}

	return nil
}

// GetParticipantCount возвращает текущее количество участников.
func (e *Engine) GetParticipantCount(runID string) int {
	state := e.getRunState(runID)
	if state == nil {
		return 0
	}

	state.mu.Lock()
	defer state.mu.Unlock()

	return len(state.run.Participants)
}

// StartQuiz запускает квиз.
func (e *Engine) StartQuiz(ctx context.Context, runID string) (<-chan QuizEvent, error) {
	state := e.getRunState(runID)
	if state == nil {
		return nil, errors.New("run not found")
	}

	state.mu.Lock()

	if state.run.Status != RunStatusLobby {
		state.mu.Unlock()
		return nil, errors.New("run is not in lobby")
	}

	state.run.Status = RunStatusRunning
	state.run.StartedAt = time.Now()
	state.currentQuestion = -1

	questionCount := len(state.quiz.Questions)
	state.questionStartTimes = make([]time.Time, questionCount)

	state.questionDurations = make([]time.Duration, questionCount)
	for i, q := range state.quiz.Questions {
		duration := time.Duration(q.Time) * time.Second
		if duration <= 0 {
			duration = time.Duration(state.quiz.Settings.TimePerQuestion) * time.Second
		}

		state.questionDurations[i] = duration
	}

	events := make(chan QuizEvent, questionCount*2+1)
	runCtx, cancel := context.WithCancel(ctx)
	state.events = events
	state.ctx = runCtx
	state.cancel = cancel
	state.mu.Unlock()

	go e.runQuizLoop(state)

	return events, nil
}

// SubmitAnswer регистрирует ответ участника.
func (e *Engine) SubmitAnswer(
	ctx context.Context,
	runID string,
	participantID int64,
	questionIdx int,
	answerIdx int,
) error {
	_ = ctx

	state := e.getRunState(runID)
	if state == nil {
		return errors.New("run not found")
	}

	state.mu.Lock()

	if state.run.Status != RunStatusRunning {
		state.mu.Unlock()
		return errors.New("run is not running")
	}

	if questionIdx < 0 || questionIdx >= len(state.quiz.Questions) {
		state.mu.Unlock()
		return errors.New("invalid question index")
	}

	if answerIdx < 0 || answerIdx >= len(state.quiz.Questions[questionIdx].Options) {
		state.mu.Unlock()
		return errors.New("invalid answer index")
	}

	if questionIdx != state.currentQuestion {
		state.mu.Unlock()
		return errors.New("question is not active")
	}

	if _, ok := state.run.Participants[participantID]; !ok {
		state.mu.Unlock()
		return errors.New("participant not found")
	}

	if state.answered == nil {
		state.answered = make(map[int64]struct{})
	}

	if _, ok := state.answered[participantID]; ok {
		state.mu.Unlock()
		return errors.New("participant already answered")
	}

	question := state.quiz.Questions[questionIdx]
	isCorrect := answerIdx == question.Correct

	points := 0
	if isCorrect {
		points = question.Points
	}

	answer := Answer{
		QuestionIdx: questionIdx,
		AnswerIdx:   answerIdx,
		IsCorrect:   isCorrect,
		Points:      points,
		AnsweredAt:  time.Now(),
	}
	if state.run.Answers == nil {
		state.run.Answers = make(map[int64][]Answer)
	}

	state.run.Answers[participantID] = append(state.run.Answers[participantID], answer)
	state.answered[participantID] = struct{}{}
	state.mu.Unlock()

	select {
	case state.notifyCh <- struct{}{}:
	default:
	}

	return nil
}

// SubmitAnswerByLetter регистрирует ответ участника по букве.
func (e *Engine) SubmitAnswerByLetter(
	ctx context.Context,
	runID string,
	participantID int64,
	letter string,
) error {
	letter = strings.TrimSpace(strings.ToUpper(letter))

	answerIdx, ok := LetterToIndex(letter)
	if !ok {
		return errors.New("invalid answer letter")
	}

	questionIdx := e.GetCurrentQuestion(runID)
	if questionIdx < 0 {
		return errors.New("quiz is not running")
	}

	return e.SubmitAnswer(ctx, runID, participantID, questionIdx, answerIdx)
}

// GetCurrentQuestion возвращает текущий номер вопроса.
func (e *Engine) GetCurrentQuestion(runID string) int {
	state := e.getRunState(runID)
	if state == nil {
		return -1
	}

	state.mu.Lock()
	defer state.mu.Unlock()

	if state.run.Status != RunStatusRunning {
		return -1
	}

	return state.currentQuestion
}

// GetResults возвращает результаты квиза.
func (e *Engine) GetResults(runID string) (*QuizResults, error) {
	state := e.getRunState(runID)
	if state == nil {
		return nil, errors.New("run not found")
	}

	state.mu.Lock()

	if state.run.Status != RunStatusFinished {
		state.mu.Unlock()
		return nil, errors.New("run is not finished")
	}

	run := state.run
	quiz := state.quiz

	participants := make(map[int64]*Participant, len(run.Participants))
	for id, p := range run.Participants {
		cp := *p
		if cp.RegData != nil {
			cp.RegData = copyStringMap(cp.RegData)
		}
		participants[id] = &cp
	}
	for id, p := range run.Participants {
		cp := *p
		if cp.RegData != nil {
			cp.RegData = copyStringMap(cp.RegData)
		}
		participants[id] = &cp
	}

	answers := make(map[int64][]Answer, len(run.Answers))
	for id, ans := range run.Answers {
		answers[id] = append([]Answer(nil), ans...)
	}

	startTimes := append([]time.Time(nil), state.questionStartTimes...)
	durations := append([]time.Duration(nil), state.questionDurations...)
	state.mu.Unlock()

	entries := make([]LeaderboardEntry, 0, len(participants))

	totalQuizTime := time.Duration(0)
	for _, d := range durations {
		totalQuizTime += d
	}

	for id, participant := range participants {
		ansSlice := answers[id]
		ansByQuestion := make(map[int]Answer, len(ansSlice))
		score := 0
		correctCount := 0

		for _, ans := range ansSlice {
			ansByQuestion[ans.QuestionIdx] = ans
			if ans.IsCorrect {
				score += ans.Points
				correctCount++
			}
		}

		totalTime := time.Duration(0)

		for i := range quiz.Questions {
			duration := durations[i]
			if duration <= 0 {
				duration = time.Duration(quiz.Questions[i].Time) * time.Second
			}

			if ans, ok := ansByQuestion[i]; ok {
				start := startTimes[i]
				if start.IsZero() {
					totalTime += duration
					continue
				}

				used := ans.AnsweredAt.Sub(start)
				if used < 0 {
					used = 0
				}

				if used > duration {
					used = duration
				}

				totalTime += used

				continue
			}

			totalTime += duration
		}

		entries = append(entries, LeaderboardEntry{
			Participant:  participant,
			Score:        score,
			CorrectCount: correctCount,
			TotalTime:    totalTime,
		})
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Score != entries[j].Score {
			return entries[i].Score > entries[j].Score
		}

		if entries[i].TotalTime != entries[j].TotalTime {
			return entries[i].TotalTime < entries[j].TotalTime
		}

		return entries[i].Participant.TelegramID < entries[j].Participant.TelegramID
	})

	for i := range entries {
		entries[i].Rank = i + 1
	}

	return &QuizResults{
		RunID:       run.ID,
		QuizTitle:   quiz.Title,
		Leaderboard: entries,
		TotalTime:   totalQuizTime,
	}, nil
}

// ExportCSV экспортирует результаты в CSV.
func (e *Engine) ExportCSV(runID string) ([]byte, error) {
	results, err := e.GetResults(runID)
	if err != nil {
		return nil, err
	}

	regFields := []string{}

	if state := e.getRunState(runID); state != nil {
		state.mu.Lock()

		if state.quiz != nil && len(state.quiz.Settings.Registration) > 0 {
			regFields = append([]string(nil), state.quiz.Settings.Registration...)
		}

		state.mu.Unlock()
	}

	var buf bytes.Buffer

	writer := csv.NewWriter(&buf)

	header := []string{
		"Rank",
		"TelegramID",
		"Username",
		"FirstName",
		"LastName",
	}
	for _, field := range regFields {
		header = append(header, "Reg:"+field)
	}

	header = append(header, "Score", "CorrectCount", "TotalTime")
	if err := writer.Write(header); err != nil {
		return nil, err
	}

	for _, entry := range results.Leaderboard {
		p := entry.Participant
		if p == nil {
			p = &Participant{}
		}

		record := []string{
			strconv.Itoa(entry.Rank),
			strconv.FormatInt(p.TelegramID, 10),
			p.Username,
			p.FirstName,
			p.LastName,
		}

		for _, field := range regFields {
			value := ""
			if p.RegData != nil {
				value = p.RegData[field]
			}

			record = append(record, value)
		}

		record = append(
			record,
			strconv.Itoa(entry.Score),
			strconv.Itoa(entry.CorrectCount),
			entry.TotalTime.String(),
		)
		if err := writer.Write(record); err != nil {
			return nil, err
		}
	}

	writer.Flush()

	if err := writer.Error(); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// GetRun возвращает запуск по ID.
func (e *Engine) GetRun(runID string) (*QuizRun, error) {
	state := e.getRunState(runID)
	if state == nil {
		return nil, errors.New("run not found")
	}

	state.mu.Lock()
	defer state.mu.Unlock()

	return state.run, nil
}

func (e *Engine) getRunState(runID string) *runState {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.runs[runID]
}

func (e *Engine) nextID(prefix string) string {
	id := atomic.AddInt64(&e.idCounter, 1)
	return fmt.Sprintf("%s_%d", prefix, id)
}

func (e *Engine) prepareQuizForRun(quiz *Quiz) *Quiz {
	copyQuiz := cloneQuiz(quiz)
	if copyQuiz == nil {
		return nil
	}

	if copyQuiz.Settings.ShuffleQuestions {
		e.shuffleQuestions(copyQuiz)
	}

	for i := range copyQuiz.Questions {
		q := &copyQuiz.Questions[i]

		shuffle := copyQuiz.Settings.ShuffleAnswers
		if q.Shuffle != nil {
			shuffle = *q.Shuffle
		}

		if shuffle {
			e.shuffleOptions(q)
		}
	}

	return copyQuiz
}

func (e *Engine) shuffleQuestions(quiz *Quiz) {
	if len(quiz.Questions) < 2 {
		return
	}

	e.randMu.Lock()
	defer e.randMu.Unlock()

	e.rand.Shuffle(len(quiz.Questions), func(i, j int) {
		quiz.Questions[i], quiz.Questions[j] = quiz.Questions[j], quiz.Questions[i]
	})
}

func (e *Engine) shuffleOptions(q *Question) {
	if len(q.Options) < 2 {
		return
	}

	perm := make([]int, len(q.Options))
	for i := range perm {
		perm[i] = i
	}

	e.randMu.Lock()
	e.rand.Shuffle(len(perm), func(i, j int) {
		perm[i], perm[j] = perm[j], perm[i]
	})
	e.randMu.Unlock()

	newOptions := make([]string, len(q.Options))
	newCorrect := 0

	for i, idx := range perm {
		newOptions[i] = q.Options[idx]
		if idx == q.Correct {
			newCorrect = i
		}
	}

	q.Options = newOptions
	q.Correct = newCorrect
}

func (e *Engine) runQuizLoop(state *runState) {
	defer close(state.events)

	for i := 0; i < len(state.quiz.Questions); i++ {
		state.mu.Lock()
		state.currentQuestion = i
		state.questionStartTimes[i] = time.Now()
		state.expectedCount = len(state.run.Participants)
		state.answered = make(map[int64]struct{})
		question := &state.quiz.Questions[i]
		state.mu.Unlock()

		if !e.sendEvent(state, QuizEvent{
			Type:        EventTypeQuestion,
			QuestionIdx: i,
			Question:    question,
		}) {
			return
		}

		timer := time.NewTimer(state.questionDurations[i])
		timedOut := false

		for {
			state.mu.Lock()
			expected := state.expectedCount
			answered := len(state.answered)
			state.mu.Unlock()

			if expected > 0 && answered >= expected {
				if !timer.Stop() {
					<-timer.C
				}

				break
			}

			select {
			case <-state.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
				timedOut = true
			case <-state.notifyCh:
			}

			if timedOut {
				break
			}
		}

		if timedOut {
			if !e.sendEvent(state, QuizEvent{
				Type:        EventTypeTimeUp,
				QuestionIdx: i,
			}) {
				return
			}
		}
	}

	state.mu.Lock()
	state.run.Status = RunStatusFinished
	state.run.FinishedAt = time.Now()
	state.currentQuestion = -1
	state.mu.Unlock()

	results, _ := e.GetResults(state.run.ID)
	_ = e.sendEvent(state, QuizEvent{
		Type:    EventTypeFinished,
		Results: results,
	})
}

func (e *Engine) sendEvent(state *runState, event QuizEvent) bool {
	select {
	case state.events <- event:
		return true
	case <-state.ctx.Done():
		return false
	}
}

func cloneQuiz(src *Quiz) *Quiz {
	if src == nil {
		return nil
	}

	dst := *src
	if src.Settings.Registration != nil {
		dst.Settings.Registration = append([]string(nil), src.Settings.Registration...)
	}

	if src.Questions != nil {
		dst.Questions = make([]Question, len(src.Questions))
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
