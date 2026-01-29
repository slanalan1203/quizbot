//go:build !solution

package main

import (
	"flag"
	"fmt"
	"os"

	"gitlab.com/slon/shad-go/Exam-1-QuizBot/quizbot/internal/quiz"
	"gitlab.com/slon/shad-go/Exam-1-QuizBot/quizbot/internal/storage"
	"gitlab.com/slon/shad-go/Exam-1-QuizBot/quizbot/internal/telegram"
)

func main() {
	token := flag.String("token", "", "Telegram bot token")
	botUsername := flag.String("bot-username", "", "Telegram bot username without @")
	flag.Parse()

	if *token == "" || *botUsername == "" {
		fmt.Fprintln(os.Stderr, "usage: quizbot --token=TOKEN --bot-username=USERNAME")
		os.Exit(1)
	}

	client := telegram.NewHTTPClient(*token)
	engine := quiz.NewEngine()
	store := storage.NewMemoryStorage()

	bot := telegram.NewBot(client, engine, store, *botUsername)
	if err := bot.Run(); err != nil {
		fmt.Fprintln(os.Stderr, err)

		os.Exit(1)
	}
}
