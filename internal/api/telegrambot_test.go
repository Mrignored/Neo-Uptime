package api

import (
	"testing"

	"github.com/neoauroraproject/Neo-Uptime/internal/store"
)

func TestConfiguredTelegramBots(t *testing.T) {
	notifications := []*store.Notification{
		{Type: "telegram", Active: true, Config: map[string]string{
			"botToken": "token-a", "chatId": "123", "apiBase": "https://telegram.example/", "threadId": "9",
		}},
		{Type: "telegram", Active: true, Config: map[string]string{
			"botToken": "token-a", "chatId": "-456",
		}},
		{Type: "telegram", Active: false, Config: map[string]string{
			"botToken": "token-off", "chatId": "789",
		}},
		{Type: "telegram", Active: true, Config: map[string]string{
			"botToken": "token-no-chat", "chatId": "",
		}},
		{Type: "telegram", Active: true, Config: map[string]string{
			"botToken": "token-public-name", "chatId": "@mychannel",
		}},
		{Type: "webhook", Active: true, Config: map[string]string{
			"botToken": "not-telegram", "chatId": "321",
		}},
	}

	bots := configuredTelegramBots(notifications)
	if len(bots) != 1 {
		t.Fatalf("expected one bot token, got %d", len(bots))
	}
	cfg, ok := bots["token-a"]
	if !ok {
		t.Fatal("active Telegram bot was not configured")
	}
	if cfg.apiBase != "https://telegram.example" {
		t.Fatalf("unexpected API base: %q", cfg.apiBase)
	}
	if len(cfg.chats) != 2 {
		t.Fatalf("expected both configured chats, got %d", len(cfg.chats))
	}
	if cfg.chats["123"].threadID != 9 {
		t.Fatalf("expected thread id 9, got %d", cfg.chats["123"].threadID)
	}
	if _, ok := cfg.chats["-456"]; !ok {
		t.Fatal("group chat id was not retained")
	}
}

func TestTelegramStatusKeyboard(t *testing.T) {
	first := telegramStatusKeyboard(0, 3)
	if len(first.InlineKeyboard) != 2 || first.InlineKeyboard[0][0].CallbackData != "status:1" {
		t.Fatalf("unexpected first-page keyboard: %#v", first)
	}
	if first.InlineKeyboard[1][0].Text != "🔄 بررسی مجدد" {
		t.Fatalf("refresh button missing: %#v", first)
	}

	middle := telegramStatusKeyboard(1, 3)
	if len(middle.InlineKeyboard[0]) != 2 || middle.InlineKeyboard[0][0].CallbackData != "status:0" || middle.InlineKeyboard[0][1].CallbackData != "status:2" {
		t.Fatalf("unexpected middle-page navigation: %#v", middle)
	}
	last := telegramStatusKeyboard(2, 3)
	if len(last.InlineKeyboard[0]) != 1 || last.InlineKeyboard[0][0].CallbackData != "status:1" {
		t.Fatalf("unexpected last-page navigation: %#v", last)
	}
}

func TestTelegramDigitsAndTruncate(t *testing.T) {
	if got := telegramDigits("24h 99.5%"); got != "۲۴h ۹۹.۵%" {
		t.Fatalf("unexpected Persian digits: %q", got)
	}
	if got := truncateTelegramText("abcdef", 4); got != "abc…" {
		t.Fatalf("unexpected truncation: %q", got)
	}
}

func TestTelegramChatCache(t *testing.T) {
	s := &Server{}
	s.rememberTelegramChat("bot-token", tgChat{ID: -1001, Type: "supergroup", Title: "Ops"})
	s.rememberTelegramChat("bot-token", tgChat{ID: 42, Type: "private", FirstName: "Admin"})

	chats := s.cachedTelegramChats("bot-token")
	if len(chats) != 2 {
		t.Fatalf("expected two cached chats, got %d", len(chats))
	}
	seen := map[int64]bool{}
	for _, chat := range chats {
		seen[chat.ID] = true
	}
	if !seen[-1001] || !seen[42] {
		t.Fatalf("cached chat IDs were not preserved: %#v", seen)
	}
	if len(s.cachedTelegramChats("another-token")) != 0 {
		t.Fatal("chat cache leaked between bot tokens")
	}
}
