//go:build !solution

package telegram

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gitlab.com/slon/shad-go/Exam-1-QuizBot/quizbot/internal/quiz"
	"gitlab.com/slon/shad-go/Exam-1-QuizBot/quizbot/internal/storage"
)

// Bot реализует Telegram бота для квизов.
type Bot struct {
	client      Client
	engine      quiz.QuizEngine
	storage     storage.Storage
	botUsername string // Username бота для формирования ссылок (например, "my_quiz_bot")
	mu          sync.RWMutex
	runs        map[string]*runSession
	userRuns    map[int64]string
	pendingRegs map[int64]*registrationState
}

type runSession struct {
	mu             sync.Mutex
	runID          string
	quiz           *quiz.Quiz
	teacherID      int64
	teacherChatID  int64
	lobbyMessageID int
	lobbyStop      chan struct{}
	lobbyStopOnce  sync.Once
	events         <-chan quiz.QuizEvent
	participants   map[int64]*quiz.Participant
}

type registrationState struct {
	runID  string
	fields []string
}

// NewBot создаёт нового бота.
// botUsername — username бота без @ (например, "my_quiz_bot").
// Используется для формирования ссылок: https://t.me/<botUsername>?start=join_<runID>
func NewBot(client Client, engine quiz.QuizEngine, store storage.Storage, botUsername string) *Bot {
	return &Bot{
		client:      client,
		engine:      engine,
		storage:     store,
		botUsername: botUsername,
		runs:        make(map[string]*runSession),
		userRuns:    make(map[int64]string),
		pendingRegs: make(map[int64]*registrationState),
	}
}

// Run запускает бота (long polling).
func (b *Bot) Run() error {
	offset := 0
	for {
		updates, err := b.client.GetUpdates(offset, 30)
		if err != nil {
			return err
		}

		for _, update := range updates {
			if update.UpdateID >= offset {
				offset = update.UpdateID + 1
			}

			if err := b.HandleUpdate(update); err != nil {
				return err
			}
		}
	}
}

// HandleUpdate обрабатывает одно обновление.
func (b *Bot) HandleUpdate(update Update) error {
	if update.CallbackQuery != nil {
		return b.handleCallback(update.CallbackQuery)
	}

	if update.Message == nil {
		return nil
	}

	msg := update.Message
	if msg.Document != nil {
		return b.handleQuizUpload(msg)
	}

	if msg.Text == "" {
		return nil
	}

	text := strings.TrimSpace(msg.Text)
	if cmd, args := parseCommand(text); cmd != "" {
		switch cmd {
		case "/start":
			return b.handleStart(msg)
		case "/help":
			return b.sendHelp(msg.Chat.ID)
		case "/quizzes":
			return b.handleListQuizzes(msg)
		case "/quiz":
			return b.handleExportQuiz(msg, args)
		case "/run":
			return b.handleStartRunFromStored(msg, args)
		case "/runs":
			return b.handleRunsHistory(msg, args)
		case "/results":
			return b.handleRunResults(msg, args)
		}
	}

	if b.handleRegistration(msg) {
		return nil
	}

	return b.handleAnswer(msg)
}

func (b *Bot) handleQuizUpload(msg *Message) error {
	if msg.From == nil || msg.Document == nil {
		return nil
	}

	filePath, err := b.client.GetFile(msg.Document.FileID)
	if err != nil {
		return b.sendText(msg.Chat.ID, "Не могу получить файл. Попробуйте отправить его ещё раз.")
	}

	data, err := b.client.DownloadFile(filePath)
	if err != nil {
		return b.sendText(msg.Chat.ID, "Не удалось скачать файл. Попробуйте ещё раз.")
	}

	quizData, err := b.engine.LoadQuiz(data)
	if err != nil {
		return b.sendText(msg.Chat.ID, "JSON не читается. Проверьте формат квиза.")
	}

	quizData.OwnerID = msg.From.ID
	if err = b.saveQuiz(context.Background(), quizData); err != nil {
		return b.sendText(msg.Chat.ID, "Не удалось сохранить квиз. Попробуйте ещё раз.")
	}

	run, err := b.engine.StartRun(context.Background(), quizData)
	if err != nil {
		return b.sendText(msg.Chat.ID, "Не удалось запустить квиз. Попробуйте ещё раз.")
	}

	b.saveRun(context.Background(), run)

	session := &runSession{
		runID:         run.ID,
		quiz:          quizData,
		teacherID:     msg.From.ID,
		teacherChatID: msg.Chat.ID,
		lobbyStop:     make(chan struct{}),
		participants:  make(map[int64]*quiz.Participant),
	}

	b.mu.Lock()
	b.runs[run.ID] = session
	b.mu.Unlock()

	link := b.joinLink(run.ID)
	text := b.lobbyText(session, 0, link)
	replyMarkup := b.startKeyboard(run.ID)

	created, err := b.client.SendMessage(msg.Chat.ID, text, &SendOptions{
		ReplyMarkup: replyMarkup,
	})
	if err != nil {
		return err
	}

	session.lobbyMessageID = created.MessageID

	go b.lobbyLoop(session, link)

	return nil
}

func (b *Bot) handleStart(msg *Message) error {
	if msg.From == nil {
		return nil
	}

	fields := strings.Fields(msg.Text)

	param := ""
	if len(fields) > 1 {
		param = fields[1]
	}

	param = strings.TrimSpace(param)

	if strings.HasPrefix(param, "join_") {
		runID := strings.TrimPrefix(param, "join_")
		return b.joinRun(msg, runID)
	}

	return b.sendText(msg.Chat.ID, "Пришлите JSON файл с квизом, и я создам запуск.")
}

func (b *Bot) handleRegistration(msg *Message) bool {
	if msg.From == nil {
		return false
	}

	state := b.getPendingRegistration(msg.From.ID)
	if state == nil {
		return false
	}

	values := parseRegistrationValues(msg.Text)
	if len(values) < len(state.fields) {
		_ = b.sendText(msg.Chat.ID, "Нужно заполнить все поля. Пришлите значения по порядку.")
		return true
	}

	regData := make(map[string]string, len(state.fields))
	for i, field := range state.fields {
		regData[field] = strings.TrimSpace(values[i])
	}

	if err := b.joinRunWithData(msg, state.runID, regData); err != nil {
		_ = b.sendText(msg.Chat.ID, "Не удалось присоединиться. Попробуйте ещё раз.")
		return true
	}

	b.clearPendingRegistration(msg.From.ID)

	return true
}

func (b *Bot) handleAnswer(msg *Message) error {
	if msg.From == nil {
		return nil
	}

	runID := b.getUserRun(msg.From.ID)
	if runID == "" {
		return nil
	}

	err := b.engine.SubmitAnswerByLetter(context.Background(), runID, msg.From.ID, msg.Text)
	if err != nil {
		return b.sendText(msg.Chat.ID, "Ответ не принят. Проверьте букву.")
	}

	return b.sendText(msg.Chat.ID, "Ответ принят!")
}

func (b *Bot) handleCallback(cb *CallbackQuery) error {
	if cb.From == nil || cb.Message == nil {
		return nil
	}

	data := strings.TrimSpace(cb.Data)
	if !strings.HasPrefix(data, "start_") {
		return b.client.AnswerCallback(cb.ID, "Не понимаю это действие.")
	}

	runID := strings.TrimPrefix(data, "start_")

	session := b.getRun(runID)
	if session == nil {
		return b.client.AnswerCallback(cb.ID, "Запуск не найден.")
	}

	if cb.From.ID != session.teacherID {
		return b.client.AnswerCallback(cb.ID, "Это может сделать только преподаватель.")
	}

	events, err := b.engine.StartQuiz(context.Background(), runID)
	if err != nil {
		return b.client.AnswerCallback(cb.ID, "Не удалось начать квиз.")
	}

	session.events = events
	session.stopLobby()

	_ = b.client.AnswerCallback(cb.ID, "Квиз запущен!")
	b.saveRunSnapshot(context.Background(), runID)

	go b.runSession(session)

	return nil
}

func (b *Bot) joinRun(msg *Message, runID string) error {
	session := b.getRun(runID)
	if session == nil {
		return b.sendText(msg.Chat.ID, "Такого запуска нет.")
	}

	if len(session.quiz.Settings.Registration) > 0 {
		b.setPendingRegistration(msg.From.ID, runID, session.quiz.Settings.Registration)
		fields := strings.Join(session.quiz.Settings.Registration, ", ")

		return b.sendText(
			msg.Chat.ID,
			"Нужно заполнить регистрацию. Пришлите данные в порядке: "+fields,
		)
	}

	return b.joinRunWithData(msg, runID, nil)
}

func (b *Bot) joinRunWithData(msg *Message, runID string, regData map[string]string) error {
	participant := &quiz.Participant{
		TelegramID: msg.From.ID,
		Username:   msg.From.Username,
		FirstName:  msg.From.FirstName,
		LastName:   msg.From.LastName,
		RegData:    regData,
		JoinedAt:   time.Now(),
	}

	if err := b.engine.JoinRun(context.Background(), runID, participant); err != nil {
		return b.sendText(msg.Chat.ID, "Не удалось присоединиться.")
	}

	session := b.getRun(runID)
	if session != nil {
		session.mu.Lock()
		session.participants[participant.TelegramID] = participant
		session.mu.Unlock()
	}

	b.setUserRun(msg.From.ID, runID)

	return b.sendText(msg.Chat.ID, "Вы присоединились. Ждите начала квиза.")
}

func (b *Bot) runSession(session *runSession) {
	for event := range session.events {
		switch event.Type {
		case quiz.EventTypeQuestion:
			b.broadcastQuestion(session, event.QuestionIdx, event.Question)
		case quiz.EventTypeTimeUp:
			b.broadcastText(
				session,
				fmt.Sprintf("Время на вопрос %d истекло.", event.QuestionIdx+1),
			)
		case quiz.EventTypeFinished:
			b.broadcastResults(session, event.Results)
			b.saveRunSnapshot(context.Background(), session.runID)
			b.cleanupSession(session)
		}
	}
}

func (b *Bot) broadcastQuestion(session *runSession, idx int, question *quiz.Question) {
	if question == nil {
		return
	}

	text := formatQuestion(question, idx)
	b.broadcastText(session, text)
}

func (b *Bot) broadcastResults(session *runSession, results *quiz.QuizResults) {
	if results == nil {
		fetched, err := b.engine.GetResults(session.runID)
		if err != nil {
			return
		}

		results = fetched
	}

	session.mu.Lock()

	participants := make([]*quiz.Participant, 0, len(session.participants))
	for _, p := range session.participants {
		participants = append(participants, p)
	}

	session.mu.Unlock()

	for _, p := range participants {
		text := formatResults(results, p.TelegramID)
		_ = b.sendText(p.TelegramID, text)
	}

	_ = b.sendText(session.teacherChatID, formatResults(results, session.teacherID))
	if sender, ok := b.client.(interface {
		SendDocument(chatID int64, fileName string, data []byte) error
	}); ok {
		if csvData, err := b.engine.ExportCSV(session.runID); err == nil {
			_ = sender.SendDocument(session.teacherChatID, "results.csv", csvData)
		}
	}
}

func (b *Bot) broadcastText(session *runSession, text string) {
	session.mu.Lock()

	participants := make([]*quiz.Participant, 0, len(session.participants))
	for _, p := range session.participants {
		participants = append(participants, p)
	}

	session.mu.Unlock()

	for _, participant := range participants {
		_ = b.sendText(participant.TelegramID, text)
	}
}

func (b *Bot) lobbyLoop(session *runSession, link string) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			count := b.engine.GetParticipantCount(session.runID)
			text := b.lobbyText(session, count, link)
			opts := &SendOptions{ReplyMarkup: b.startKeyboard(session.runID)}
			_ = b.client.EditMessage(session.teacherChatID, session.lobbyMessageID, text, opts)
		case <-session.lobbyStop:
			return
		}
	}
}

func (b *Bot) lobbyText(session *runSession, count int, link string) string {
	title := ""
	quizID := ""

	if session.quiz != nil {
		title = session.quiz.Title
		quizID = session.quiz.ID
	}

	lines := make([]string, 0, 6)
	if title != "" {
		lines = append(lines, "Квиз: "+title)
	}

	if quizID != "" {
		lines = append(lines, "ID квиза: "+quizID)
	}

	lines = append(lines, fmt.Sprintf("ID запуска: %s", session.runID))
	lines = append(lines, fmt.Sprintf("Ссылка для участников: %s", link))
	lines = append(lines, fmt.Sprintf("Участников: %d", count))
	lines = append(lines, "Когда будете готовы, нажмите «Начать».")

	return strings.Join(lines, "\n")
}

func (b *Bot) joinLink(runID string) string {
	return fmt.Sprintf("https://t.me/%s?start=join_%s", b.botUsername, runID)
}

func (b *Bot) startKeyboard(runID string) *InlineKeyboardMarkup {
	return &InlineKeyboardMarkup{
		InlineKeyboard: [][]InlineKeyboardButton{
			{
				{
					Text:         "Начать квиз",
					CallbackData: "start_" + runID,
				},
			},
		},
	}
}

func (b *Bot) sendHelp(chatID int64) error {
	return b.sendText(chatID, strings.Join([]string{
		"Пришлите JSON-файл с квизом, и я создам запуск. Команды:",
		"/quizzes - список ваших квизов",
		"/quiz <id> - скачать JSON квиза",
		"/run <id> - новый запуск сохраненного квиза",
		"/runs <id> - история запусков квиза",
		"/results <id> - результаты конкретного запуска",
	}, "\n"))
}

func (b *Bot) sendText(chatID int64, text string) error {
	_, err := b.client.SendMessage(chatID, text, nil)
	return err
}

func (b *Bot) getRun(runID string) *runSession {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return b.runs[runID]
}

func (b *Bot) setUserRun(userID int64, runID string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.userRuns[userID] = runID
}

func (b *Bot) getUserRun(userID int64) string {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return b.userRuns[userID]
}

func (b *Bot) setPendingRegistration(userID int64, runID string, fields []string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.pendingRegs[userID] = &registrationState{
		runID:  runID,
		fields: append([]string(nil), fields...),
	}
}

func (b *Bot) getPendingRegistration(userID int64) *registrationState {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return b.pendingRegs[userID]
}

func (b *Bot) clearPendingRegistration(userID int64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.pendingRegs, userID)
}

func (b *Bot) cleanupSession(session *runSession) {
	session.stopLobby()
	session.mu.Lock()

	participants := make([]*quiz.Participant, 0, len(session.participants))
	for _, p := range session.participants {
		participants = append(participants, p)
	}

	session.mu.Unlock()

	b.mu.Lock()
	delete(b.runs, session.runID)

	for _, p := range participants {
		delete(b.userRuns, p.TelegramID)
		delete(b.pendingRegs, p.TelegramID)
	}

	b.mu.Unlock()
}

func (b *Bot) handleListQuizzes(msg *Message) error {
	if msg.From == nil {
		return nil
	}

	if b.storage == nil {
		return b.sendText(msg.Chat.ID, "Хранилище сейчас недоступно.")
	}

	quizzes, err := b.storage.ListQuizzes(context.Background(), msg.From.ID)
	if err != nil {
		return b.sendText(msg.Chat.ID, "Не удалось получить список квизов.")
	}

	if len(quizzes) == 0 {
		return b.sendText(msg.Chat.ID, "Пока нет сохраненных квизов.")
	}

	var builder strings.Builder
	builder.WriteString("Вот ваши квизы:\n")

	for _, q := range quizzes {
		if q == nil {
			continue
		}

		builder.WriteString("- ")

		if q.Title != "" {
			builder.WriteString(q.Title)
			builder.WriteString(" ")
		}

		builder.WriteString("(")
		builder.WriteString(q.ID)
		builder.WriteString(")\n")
	}

	builder.WriteString("Чтобы запустить квиз снова: /run <id>\n")
	builder.WriteString("Чтобы скачать JSON: /quiz <id>")

	return b.sendText(msg.Chat.ID, builder.String())
}

func (b *Bot) handleExportQuiz(msg *Message, args []string) error {
	if msg.From == nil {
		return nil
	}

	if b.storage == nil {
		return b.sendText(msg.Chat.ID, "Хранилище сейчас недоступно.")
	}

	if len(args) == 0 {
		return b.sendText(msg.Chat.ID, "Использование: /quiz <id>")
	}

	quizID := strings.TrimSpace(args[0])
	if quizID == "" {
		return b.sendText(msg.Chat.ID, "Использование: /quiz <id>")
	}

	quizData, err := b.storage.GetQuiz(context.Background(), quizID)
	if err != nil || quizData == nil {
		return b.sendText(msg.Chat.ID, "Квиз не найден.")
	}

	if quizData.OwnerID != msg.From.ID {
		return b.sendText(msg.Chat.ID, "Это не ваш квиз.")
	}

	payload := struct {
		Title     string          `json:"title"`
		Settings  quiz.Settings   `json:"settings"`
		Questions []quiz.Question `json:"questions"`
	}{
		Title:     quizData.Title,
		Settings:  quizData.Settings,
		Questions: quizData.Questions,
	}

	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return b.sendText(msg.Chat.ID, "Не получилось сформировать JSON.")
	}

	sender, ok := b.client.(interface {
		SendDocument(chatID int64, fileName string, data []byte) error
	})
	if !ok {
		return b.sendText(msg.Chat.ID, "Не могу отправить файл в этом чате.")
	}

	fileName := fmt.Sprintf("quiz_%s.json", quizID)
	if err := sender.SendDocument(msg.Chat.ID, fileName, data); err != nil {
		return b.sendText(msg.Chat.ID, "Не удалось отправить файл.")
	}

	return nil
}

func (b *Bot) handleStartRunFromStored(msg *Message, args []string) error {
	if msg.From == nil {
		return nil
	}

	if b.storage == nil {
		return b.sendText(msg.Chat.ID, "Хранилище сейчас недоступно.")
	}

	if len(args) == 0 {
		return b.sendText(msg.Chat.ID, "Использование: /run <id>")
	}

	quizID := strings.TrimSpace(args[0])
	if quizID == "" {
		return b.sendText(msg.Chat.ID, "Использование: /run <id>")
	}

	quizData, err := b.storage.GetQuiz(context.Background(), quizID)
	if err != nil || quizData == nil {
		return b.sendText(msg.Chat.ID, "Квиз не найден.")
	}

	if quizData.OwnerID != msg.From.ID {
		return b.sendText(msg.Chat.ID, "Это не ваш квиз.")
	}

	run, err := b.engine.StartRun(context.Background(), quizData)
	if err != nil {
		return b.sendText(msg.Chat.ID, "Не удалось запустить квиз.")
	}

	b.saveRun(context.Background(), run)

	session := &runSession{
		runID:         run.ID,
		quiz:          quizData,
		teacherID:     msg.From.ID,
		teacherChatID: msg.Chat.ID,
		lobbyStop:     make(chan struct{}),
		participants:  make(map[int64]*quiz.Participant),
	}

	b.mu.Lock()
	b.runs[run.ID] = session
	b.mu.Unlock()

	link := b.joinLink(run.ID)
	text := b.lobbyText(session, 0, link)
	replyMarkup := b.startKeyboard(run.ID)

	created, err := b.client.SendMessage(msg.Chat.ID, text, &SendOptions{
		ReplyMarkup: replyMarkup,
	})
	if err != nil {
		return err
	}

	session.lobbyMessageID = created.MessageID

	go b.lobbyLoop(session, link)

	return nil
}

func (b *Bot) handleRunsHistory(msg *Message, args []string) error {
	if msg.From == nil {
		return nil
	}

	if b.storage == nil {
		return b.sendText(msg.Chat.ID, "Хранилище сейчас недоступно.")
	}

	if len(args) == 0 {
		return b.sendText(msg.Chat.ID, "Использование: /runs <quiz_id>")
	}

	quizID := strings.TrimSpace(args[0])
	if quizID == "" {
		return b.sendText(msg.Chat.ID, "Использование: /runs <quiz_id>")
	}

	quizData, err := b.storage.GetQuiz(context.Background(), quizID)
	if err != nil || quizData == nil {
		return b.sendText(msg.Chat.ID, "Квиз не найден.")
	}

	if quizData.OwnerID != msg.From.ID {
		return b.sendText(msg.Chat.ID, "Это не ваш квиз.")
	}

	runs, err := b.storage.ListRuns(context.Background(), quizID)
	if err != nil {
		return b.sendText(msg.Chat.ID, "Не удалось получить историю запусков.")
	}

	if len(runs) == 0 {
		return b.sendText(msg.Chat.ID, "Запусков пока нет.")
	}

	sortRunsByStart(runs)

	var builder strings.Builder
	builder.WriteString("История запусков:\n")

	for _, run := range runs {
		if run == nil {
			continue
		}

		builder.WriteString("- ")
		builder.WriteString(run.ID)
		builder.WriteString(" (")
		builder.WriteString(string(run.Status))
		builder.WriteString(")")

		if !run.StartedAt.IsZero() {
			builder.WriteString(" start=")
			builder.WriteString(run.StartedAt.Format(time.RFC3339))
		}

		if !run.FinishedAt.IsZero() {
			builder.WriteString(" finish=")
			builder.WriteString(run.FinishedAt.Format(time.RFC3339))
		}

		if len(run.Participants) > 0 {
			builder.WriteString(" participants=")
			builder.WriteString(strconv.Itoa(len(run.Participants)))
		}

		builder.WriteString("\n")
	}

	builder.WriteString("Результаты по запуску: /results <run_id>")

	return b.sendText(msg.Chat.ID, builder.String())
}

func (b *Bot) handleRunResults(msg *Message, args []string) error {
	if msg.From == nil {
		return nil
	}

	if b.storage == nil {
		return b.sendText(msg.Chat.ID, "Хранилище сейчас недоступно.")
	}

	if len(args) == 0 {
		return b.sendText(msg.Chat.ID, "Использование: /results <run_id>")
	}

	runID := strings.TrimSpace(args[0])
	if runID == "" {
		return b.sendText(msg.Chat.ID, "Использование: /results <run_id>")
	}

	run, err := b.storage.GetRun(context.Background(), runID)
	if err != nil || run == nil {
		return b.sendText(msg.Chat.ID, "Запуск не найден.")
	}

	quizData, err := b.storage.GetQuiz(context.Background(), run.QuizID)
	if err != nil || quizData == nil {
		return b.sendText(msg.Chat.ID, "Квиз не найден.")
	}

	if quizData.OwnerID != msg.From.ID {
		return b.sendText(msg.Chat.ID, "Это не ваш запуск.")
	}

	results, err := b.engine.GetResults(runID)
	if err != nil {
		return b.sendText(msg.Chat.ID, "Результаты пока недоступны.")
	}

	if err := b.sendText(msg.Chat.ID, formatResults(results, msg.From.ID)); err != nil {
		return err
	}

	sender, ok := b.client.(interface {
		SendDocument(chatID int64, fileName string, data []byte) error
	})
	if !ok {
		return nil
	}

	if csvData, err := b.engine.ExportCSV(runID); err == nil {
		_ = sender.SendDocument(msg.Chat.ID, "results.csv", csvData)
	}

	return nil
}

func (b *Bot) saveQuiz(ctx context.Context, quizData *quiz.Quiz) error {
	if b.storage == nil || quizData == nil {
		return nil
	}

	return b.storage.SaveQuiz(ctx, quizData)
}

func (b *Bot) saveRun(ctx context.Context, run *quiz.QuizRun) {
	if b.storage == nil || run == nil {
		return
	}

	_ = b.storage.SaveRun(ctx, run)
}

func (b *Bot) saveRunSnapshot(ctx context.Context, runID string) {
	if b.storage == nil || runID == "" {
		return
	}

	run, err := b.engine.GetRun(runID)
	if err != nil {
		return
	}

	_ = b.storage.UpdateRun(ctx, run)
}

func (s *runSession) stopLobby() {
	s.lobbyStopOnce.Do(func() {
		close(s.lobbyStop)
	})
}

func parseCommand(text string) (string, []string) {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return "", nil
	}

	if !strings.HasPrefix(fields[0], "/") {
		return "", nil
	}

	cmd := fields[0]
	if at := strings.Index(cmd, "@"); at != -1 {
		cmd = cmd[:at]
	}

	return cmd, fields[1:]
}

func sortRunsByStart(runs []*quiz.QuizRun) {
	sort.Slice(runs, func(i, j int) bool {
		if runs[i] == nil || runs[j] == nil {
			return runs[j] != nil
		}

		if runs[i].StartedAt.Equal(runs[j].StartedAt) {
			return runs[i].ID < runs[j].ID
		}

		return runs[i].StartedAt.Before(runs[j].StartedAt)
	})
}

func parseRegistrationValues(text string) []string {
	split := strings.FieldsFunc(text, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r'
	})

	values := make([]string, 0, len(split))
	for _, v := range split {
		value := strings.TrimSpace(v)
		if value != "" {
			values = append(values, value)
		}
	}

	if len(values) == 0 {
		values = strings.Fields(text)
	}

	return values
}

func formatQuestion(q *quiz.Question, idx int) string {
	var builder strings.Builder
	builder.WriteString("Вопрос ")
	builder.WriteString(strconv.Itoa(idx + 1))
	builder.WriteString("\n\n")
	builder.WriteString(q.Text)
	builder.WriteString("\n\n")

	for i, opt := range q.Options {
		letter := quiz.IndexToLetter(i)
		if letter == "" {
			continue
		}

		builder.WriteString(letter)
		builder.WriteString(". ")
		builder.WriteString(opt)
		builder.WriteString("\n")
	}

	if q.Time > 0 {
		builder.WriteString("\nВремя: ")
		builder.WriteString(strconv.Itoa(q.Time))
		builder.WriteString("с\n")
	}

	builder.WriteString("Просто отправьте букву ответа.")

	return builder.String()
}

func formatResults(results *quiz.QuizResults, participantID int64) string {
	var builder strings.Builder
	builder.WriteString("Результаты квиза \"")
	builder.WriteString(results.QuizTitle)
	builder.WriteString("\"\n")

	entry, ok := findEntry(results, participantID)
	if ok {
		builder.WriteString("\nВаш результат: ")
		builder.WriteString(strconv.Itoa(entry.Score))
		builder.WriteString(" (место ")
		builder.WriteString(strconv.Itoa(entry.Rank))
		builder.WriteString(")\n")
	}

	builder.WriteString("\nТоп-10:\n")

	for i, e := range results.Leaderboard {
		if i >= 10 {
			break
		}

		builder.WriteString(strconv.Itoa(e.Rank))
		builder.WriteString(". ")
		builder.WriteString(formatParticipant(e.Participant))
		builder.WriteString(" — ")
		builder.WriteString(strconv.Itoa(e.Score))
		builder.WriteString("\n")
	}

	return builder.String()
}

func findEntry(results *quiz.QuizResults, participantID int64) (quiz.LeaderboardEntry, bool) {
	for _, entry := range results.Leaderboard {
		if entry.Participant != nil && entry.Participant.TelegramID == participantID {
			return entry, true
		}
	}

	return quiz.LeaderboardEntry{}, false
}

func formatParticipant(p *quiz.Participant) string {
	if p == nil {
		return "unknown"
	}

	if p.Username != "" {
		return "@" + p.Username
	}

	name := strings.TrimSpace(strings.TrimSpace(p.FirstName + " " + p.LastName))
	if name != "" {
		return name
	}

	return strconv.FormatInt(p.TelegramID, 10)
}
