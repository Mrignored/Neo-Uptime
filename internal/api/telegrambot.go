package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/neoauroraproject/Neo-Uptime/internal/monitor"
	"github.com/neoauroraproject/Neo-Uptime/internal/store"
)

const (
	telegramPollTimeout = 10
	telegramPageSize    = 12
)

type telegramBotConfig struct {
	apiBase string
	proxy   string
	chats   map[string]telegramChatConfig
}

type telegramChatConfig struct {
	threadID int64
}

type telegramBotWorker struct {
	cancel context.CancelFunc
	config chan telegramBotConfig
}

type telegramUpdate struct {
	UpdateID      int64                      `json:"update_id"`
	Message       *telegramBotMessage        `json:"message"`
	ChannelPost   *telegramBotMessage        `json:"channel_post"`
	MyChatMember  *telegramChatMemberUpdated `json:"my_chat_member"`
	CallbackQuery *telegramCallbackQuery     `json:"callback_query"`
}

type telegramChatMemberUpdated struct {
	Chat telegramUpdateChat `json:"chat"`
}

type telegramBotMessage struct {
	MessageID       int64              `json:"message_id"`
	MessageThreadID int64              `json:"message_thread_id"`
	Chat            telegramUpdateChat `json:"chat"`
	Text            string             `json:"text"`
}

type telegramUpdateChat struct {
	ID        int64  `json:"id"`
	Type      string `json:"type"`
	Title     string `json:"title"`
	Username  string `json:"username"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
}

type telegramCallbackQuery struct {
	ID      string              `json:"id"`
	Data    string              `json:"data"`
	Message *telegramBotMessage `json:"message"`
}

type telegramInlineButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data"`
}

type telegramInlineKeyboard struct {
	InlineKeyboard [][]telegramInlineButton `json:"inline_keyboard"`
}

type telegramStatusMonitor struct {
	name      string
	status    int
	ping      *float64
	msg       string
	uptime    float64
	hasUptime bool
}

// StartTelegramBot enables the interactive status button for configured
// Telegram notification channels. It reuses their bot token and only answers
// chats whose chat_id is already saved in the notification configuration.
func (s *Server) StartTelegramBot(ctx context.Context) {
	go s.watchTelegramBots(ctx)
}

// telegramPollLock prevents the background status bot and the setup dialog's
// Find chats action from calling getUpdates for the same bot simultaneously.
func (s *Server) telegramPollLock(token string) *sync.Mutex {
	s.telegramLocksMu.Lock()
	defer s.telegramLocksMu.Unlock()
	if s.telegramLocks == nil {
		s.telegramLocks = map[string]*sync.Mutex{}
	}
	lock := s.telegramLocks[token]
	if lock == nil {
		lock = &sync.Mutex{}
		s.telegramLocks[token] = lock
	}
	return lock
}

func (s *Server) rememberTelegramChat(token string, chat tgChat) {
	if token == "" || chat.ID == 0 {
		return
	}
	s.telegramChatsMu.Lock()
	defer s.telegramChatsMu.Unlock()
	if s.telegramChatCache == nil {
		s.telegramChatCache = map[string]map[int64]tgChat{}
	}
	if s.telegramChatCache[token] == nil {
		s.telegramChatCache[token] = map[int64]tgChat{}
	}
	cache := s.telegramChatCache[token]
	if len(cache) >= 200 {
		if _, exists := cache[chat.ID]; !exists {
			for id := range cache {
				delete(cache, id)
				break
			}
		}
	}
	cache[chat.ID] = chat
}

func (s *Server) cachedTelegramChats(token string) []tgChat {
	s.telegramChatsMu.RLock()
	defer s.telegramChatsMu.RUnlock()
	cache := s.telegramChatCache[token]
	out := make([]tgChat, 0, len(cache))
	for _, chat := range cache {
		out = append(out, chat)
	}
	return out
}

func (s *Server) rememberTelegramUpdateChats(token string, update telegramUpdate) {
	remember := func(chat telegramUpdateChat) {
		s.rememberTelegramChat(token, tgChat{
			ID: chat.ID, Type: chat.Type, Title: chat.Title, Username: chat.Username,
			FirstName: chat.FirstName, LastName: chat.LastName,
		})
	}
	if update.Message != nil {
		remember(update.Message.Chat)
	}
	if update.ChannelPost != nil {
		remember(update.ChannelPost.Chat)
	}
	if update.MyChatMember != nil {
		remember(update.MyChatMember.Chat)
	}
	if update.CallbackQuery != nil && update.CallbackQuery.Message != nil {
		remember(update.CallbackQuery.Message.Chat)
	}
}

func (s *Server) watchTelegramBots(ctx context.Context) {
	workers := map[string]*telegramBotWorker{}
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	refresh := func() {
		notifications, err := s.db.ListNotifications(ctx)
		if err != nil {
			log.Printf("telegram status bot: could not read notification settings: %v", err)
			return
		}
		desired := configuredTelegramBots(notifications)

		for token, cfg := range desired {
			if worker, ok := workers[token]; ok {
				select {
				case worker.config <- cfg:
				default:
					select {
					case <-worker.config:
					default:
					}
					select {
					case worker.config <- cfg:
					default:
					}
				}
				continue
			}

			workerCtx, cancel := context.WithCancel(ctx)
			worker := &telegramBotWorker{cancel: cancel, config: make(chan telegramBotConfig, 1)}
			workers[token] = worker
			go s.runTelegramBot(workerCtx, token, cfg, worker.config)
		}

		for token, worker := range workers {
			if _, ok := desired[token]; !ok {
				worker.cancel()
				delete(workers, token)
			}
		}
	}

	refresh()
	for {
		select {
		case <-ctx.Done():
			for _, worker := range workers {
				worker.cancel()
			}
			return
		case <-ticker.C:
			refresh()
		}
	}
}

func configuredTelegramBots(notifications []*store.Notification) map[string]telegramBotConfig {
	out := map[string]telegramBotConfig{}
	for _, n := range notifications {
		if n == nil || !n.Active || n.Type != "telegram" {
			continue
		}
		token := strings.TrimSpace(n.Config["botToken"])
		chatID := strings.TrimSpace(n.Config["chatId"])
		if token == "" || chatID == "" {
			continue
		}
		// Incoming Telegram updates contain numeric chat IDs. Requiring the
		// numeric ID also ensures the bot only answers a chat selected in the
		// existing Telegram notification setup.
		if _, err := strconv.ParseInt(chatID, 10, 64); err != nil {
			continue
		}

		cfg, exists := out[token]
		if !exists {
			base := strings.TrimRight(strings.TrimSpace(n.Config["apiBase"]), "/")
			if base == "" {
				base = "https://api.telegram.org"
			}
			cfg = telegramBotConfig{apiBase: base, proxy: strings.TrimSpace(n.Config["proxy"]), chats: map[string]telegramChatConfig{}}
		}
		threadID, _ := strconv.ParseInt(strings.TrimSpace(n.Config["threadId"]), 10, 64)
		cfg.chats[chatID] = telegramChatConfig{threadID: threadID}
		out[token] = cfg
	}
	return out
}

func (s *Server) runTelegramBot(ctx context.Context, token string, initial telegramBotConfig, updates <-chan telegramBotConfig) {
	cfg := initial
	var offset int64
	for {
		select {
		case <-ctx.Done():
			return
		case next := <-updates:
			cfg = next
		default:
		}

		client, err := telegramHTTPClient(cfg.proxy)
		if err != nil {
			log.Printf("telegram status bot: invalid proxy configuration: %v", err)
			if !waitTelegram(ctx, 10*time.Second) {
				return
			}
			continue
		}

		pollLock := s.telegramPollLock(token)
		pollLock.Lock()
		batch, err := telegramGetUpdates(ctx, client, cfg.apiBase, token, offset)
		pollLock.Unlock()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("telegram status bot: polling failed: %s", redactTelegramToken(err.Error(), token))
			if !waitTelegram(ctx, 5*time.Second) {
				return
			}
			continue
		}
		for _, update := range batch {
			s.rememberTelegramUpdateChats(token, update)
			if update.UpdateID >= offset {
				offset = update.UpdateID + 1
			}
			s.handleTelegramBotUpdate(ctx, client, cfg, token, update)
		}
	}
}

func telegramHTTPClient(proxy string) (*http.Client, error) {
	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return &http.Client{Timeout: 16 * time.Second}, nil
	}
	tr := transport.Clone()
	if strings.TrimSpace(proxy) != "" {
		u, err := url.Parse(strings.TrimSpace(proxy))
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, errors.New("proxy must be a complete http(s):// or socks5:// URL")
		}
		tr.Proxy = http.ProxyURL(u)
	}
	return &http.Client{Transport: tr, Timeout: 16 * time.Second}, nil
}

func telegramGetUpdates(ctx context.Context, client *http.Client, apiBase, token string, offset int64) ([]telegramUpdate, error) {
	values := url.Values{}
	values.Set("timeout", strconv.Itoa(telegramPollTimeout))
	values.Set("limit", "100")
	values.Set("allowed_updates", `["message","callback_query","channel_post","my_chat_member"]`)
	if offset > 0 {
		values.Set("offset", strconv.FormatInt(offset, 10))
	}
	endpoint := strings.TrimRight(apiBase, "/") + "/bot" + token + "/getUpdates?" + values.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("Telegram returned HTTP %d", resp.StatusCode)
	}
	var envelope struct {
		OK          bool             `json:"ok"`
		Description string           `json:"description"`
		Result      []telegramUpdate `json:"result"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&envelope); err != nil {
		return nil, err
	}
	if !envelope.OK {
		return nil, errors.New(firstSet(envelope.Description, "Telegram returned an unsuccessful response"))
	}
	return envelope.Result, nil
}

func (s *Server) handleTelegramBotUpdate(ctx context.Context, client *http.Client, cfg telegramBotConfig, token string, update telegramUpdate) {
	if callback := update.CallbackQuery; callback != nil && callback.Message != nil {
		chatID := callback.Message.Chat.ID
		_, allowed := cfg.chats[strconv.FormatInt(chatID, 10)]
		if !allowed {
			return
		}
		_ = telegramBotCall(ctx, client, cfg.apiBase, token, "answerCallbackQuery", map[string]any{
			"callback_query_id": callback.ID,
			"text":              "در حال به‌روزرسانی وضعیت…",
		})

		page := 0
		if strings.HasPrefix(callback.Data, "status:") {
			if parsed, err := strconv.Atoi(strings.TrimPrefix(callback.Data, "status:")); err == nil && parsed >= 0 {
				page = parsed
			}
		}
		body, keyboard := s.telegramStatus(ctx, page)
		payload := map[string]any{
			"chat_id":      chatID,
			"message_id":   callback.Message.MessageID,
			"text":         body,
			"reply_markup": keyboard,
		}
		if err := telegramBotCall(ctx, client, cfg.apiBase, token, "editMessageText", payload, nil); err != nil && !strings.Contains(strings.ToLower(err.Error()), "message is not modified") {
			log.Printf("telegram status bot: could not update status message: %s", redactTelegramToken(err.Error(), token))
		}
		return
	}

	msg := update.Message
	if msg == nil {
		return
	}
	chatID := msg.Chat.ID
	chatCfg, allowed := cfg.chats[strconv.FormatInt(chatID, 10)]
	if !allowed {
		return
	}
	command := strings.ToLower(strings.TrimSpace(msg.Text))
	first := command
	if fields := strings.Fields(command); len(fields) > 0 {
		first = fields[0]
	}
	if at := strings.IndexByte(first, '@'); at >= 0 {
		first = first[:at]
	}

	threadID := msg.MessageThreadID
	if threadID == 0 {
		threadID = chatCfg.threadID
	}
	switch {
	case first == "/start" || first == "/help":
		keyboard := telegramInlineKeyboard{InlineKeyboard: [][]telegramInlineButton{{
			{Text: "📊 بررسی وضعیت", CallbackData: "status:0"},
		}}}
		payload := map[string]any{
			"chat_id":      chatID,
			"text":         "سلام!\nبرای دیدن وضعیت سرویس‌ها و مانیتورهای ثبت‌شده، دکمهٔ زیر را بزنید.",
			"reply_markup": keyboard,
		}
		if threadID > 0 {
			payload["message_thread_id"] = threadID
		}
		if err := telegramBotCall(ctx, client, cfg.apiBase, token, "sendMessage", payload); err != nil {
			log.Printf("telegram status bot: could not send menu: %s", redactTelegramToken(err.Error(), token))
		}
	case first == "/status" || first == "/check" || command == "بررسی وضعیت" || command == "🔎 بررسی وضعیت":
		body, keyboard := s.telegramStatus(ctx, 0)
		payload := map[string]any{
			"chat_id":      chatID,
			"text":         body,
			"reply_markup": keyboard,
		}
		if threadID > 0 {
			payload["message_thread_id"] = threadID
		}
		if err := telegramBotCall(ctx, client, cfg.apiBase, token, "sendMessage", payload); err != nil {
			log.Printf("telegram status bot: could not send status: %s", redactTelegramToken(err.Error(), token))
		}
	}
}

func (s *Server) telegramStatus(ctx context.Context, page int) (string, telegramInlineKeyboard) {
	monitors, err := s.db.ListMonitors(ctx)
	if err != nil {
		return "❌ دریافت وضعیت مانیتورها با خطا روبه‌رو شد. کمی بعد دوباره امتحان کنید.", telegramStatusKeyboard(0, 1)
	}

	ids := make([]int64, 0, len(monitors))
	filtered := make([]*store.Monitor, 0, len(monitors))
	for _, m := range monitors {
		if m == nil || m.Type == monitor.TypeGroup {
			continue
		}
		filtered = append(filtered, m)
		ids = append(ids, m.ID)
	}
	states := s.mgr.States()
	uptime, _ := s.db.UptimeSince(ctx, ids, 24*time.Hour)

	items := make([]telegramStatusMonitor, 0, len(filtered))
	counts := map[int]int{}
	for _, m := range filtered {
		item := telegramStatusMonitor{name: m.Name, status: store.StatusPending}
		if !m.Active {
			item.status = -1 // paused
		} else if st, ok := states[m.ID]; ok && st.Last != nil {
			item.status = st.Last.Status
			item.ping = st.Last.Ping
			item.msg = st.Last.Msg
		}
		if u, ok := uptime[m.ID]; ok && u.Ratio >= 0 {
			item.uptime, item.hasUptime = u.Ratio*100, true
		}
		counts[item.status]++
		items = append(items, item)
	}

	up, down, pending, paused, maintenance := counts[store.StatusUp], counts[store.StatusDown], counts[store.StatusPending], counts[-1], counts[store.StatusMaintenance]
	activeTotal := up + down + pending + maintenance
	overall := "🟢 همه سرویس‌ها عملیاتی‌اند"
	switch {
	case len(items) == 0:
		overall = "⚪ هنوز مانیتوری ثبت نشده است"
	case activeTotal == 0 && paused > 0:
		overall = "⏸ همهٔ مانیتورها متوقف هستند"
	case down > 0 && down == activeTotal:
		overall = "🔴 اختلال گسترده در سرویس‌ها"
	case down > 0:
		overall = "🟠 اختلال در بخشی از سرویس‌ها"
	case maintenance > 0:
		overall = "🔵 بعضی سرویس‌ها در حال تعمیر هستند"
	case up == 0:
		overall = "🟡 سرویس‌ها در انتظار اولین بررسی هستند"
	}

	pages := (len(items) + telegramPageSize - 1) / telegramPageSize
	if pages < 1 {
		pages = 1
	}
	if page >= pages {
		page = pages - 1
	}
	if page < 0 {
		page = 0
	}

	var b strings.Builder
	b.WriteString("📊 وضعیت سرویس‌ها\n")
	b.WriteString(overall)
	b.WriteString("\n\n")
	fmt.Fprintf(&b, "🟢 سالم: %s  |  🔴 قطع: %s\n", telegramDigits(strconv.Itoa(up)), telegramDigits(strconv.Itoa(down)))
	fmt.Fprintf(&b, "🟡 در انتظار: %s  |  ⏸ متوقف: %s  |  🔵 تعمیرات: %s\n", telegramDigits(strconv.Itoa(pending)), telegramDigits(strconv.Itoa(paused)), telegramDigits(strconv.Itoa(maintenance)))
	b.WriteString("━━━━━━━━━━━━━━━━━━\n")

	if len(items) == 0 {
		b.WriteString("برای نمایش وضعیت، ابتدا از پنل یک مانیتور اضافه کنید.")
	} else {
		start := page * telegramPageSize
		end := start + telegramPageSize
		if end > len(items) {
			end = len(items)
		}
		for _, item := range items[start:end] {
			icon, label := telegramMonitorStatus(item.status)
			name := truncateTelegramText(strings.TrimSpace(item.name), 72)
			if name == "" {
				name = "بدون نام"
			}
			line := icon + " " + name
			if item.status == store.StatusUp && item.ping != nil {
				line += " · " + telegramDigits(fmt.Sprintf("%.0f", *item.ping)) + " ms"
			}
			if item.hasUptime {
				line += " · " + telegramDigits(fmt.Sprintf("%.1f", item.uptime)) + "% (۲۴ ساعت)"
			}
			if item.status != store.StatusUp && item.msg != "" && item.status != -1 {
				line += "\n   ↳ " + truncateTelegramText(strings.TrimSpace(item.msg), 90)
			} else if item.status == store.StatusPending {
				line += " · " + label
			}
			b.WriteString(line)
			b.WriteByte('\n')
		}
		b.WriteString("━━━━━━━━━━━━━━━━━━\n")
		fmt.Fprintf(&b, "نمایش %s تا %s از %s مانیتور\n", telegramDigits(strconv.Itoa(start+1)), telegramDigits(strconv.Itoa(end)), telegramDigits(strconv.Itoa(len(items))))
	}
	fmt.Fprintf(&b, "🕒 آخرین به‌روزرسانی: %s", telegramDigits(time.Now().In(func() *time.Location { loc, err := time.LoadLocation("Asia/Tehran"); if err != nil { return time.FixedZone("IRST", 12600) }; return loc }()).Format("15:04:05")))
	return b.String(), telegramStatusKeyboard(page, pages)
}

func telegramMonitorStatus(status int) (string, string) {
	switch status {
	case store.StatusUp:
		return "🟢", "عملیاتی"
	case store.StatusDown:
		return "🔴", "قطع"
	case store.StatusMaintenance:
		return "🔵", "در حال تعمیر"
	case -1:
		return "⏸", "متوقف"
	default:
		return "🟡", "در انتظار بررسی"
	}
}

func telegramStatusKeyboard(page, pages int) telegramInlineKeyboard {
	rows := [][]telegramInlineButton{}
	if pages > 1 {
		nav := []telegramInlineButton{}
		if page > 0 {
			nav = append(nav, telegramInlineButton{Text: "⬅️ قبلی", CallbackData: "status:" + strconv.Itoa(page-1)})
		}
		if page+1 < pages {
			nav = append(nav, telegramInlineButton{Text: "بعدی ➡️", CallbackData: "status:" + strconv.Itoa(page+1)})
		}
		if len(nav) > 0 {
			rows = append(rows, nav)
		}
	}
	rows = append(rows, []telegramInlineButton{{Text: "🔄 بررسی مجدد", CallbackData: "status:" + strconv.Itoa(page)}})
	return telegramInlineKeyboard{InlineKeyboard: rows}
}

func telegramDigits(s string) string {
	r := []rune(s)
	for i, c := range r {
		if c >= '0' && c <= '9' {
			r[i] = '۰' + (c - '0')
		}
	}
	return string(r)
}

func truncateTelegramText(s string, maxRunes int) string {
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	if maxRunes < 2 {
		return string(r[:maxRunes])
	}
	return string(r[:maxRunes-1]) + "…"
}

func telegramBotCall(ctx context.Context, client *http.Client, apiBase, token, method string, body any, results ...any) error {
	var result any
	if len(results) > 0 {
		result = results[0]
	}
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	endpoint := strings.TrimRight(apiBase, "/") + "/bot" + token + "/" + method
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(string(data)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Telegram returned HTTP %d", resp.StatusCode)
	}
	var envelope struct {
		OK          bool            `json:"ok"`
		Description string          `json:"description"`
		Result      json.RawMessage `json:"result"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&envelope); err != nil {
		return err
	}
	if !envelope.OK {
		return errors.New(firstSet(envelope.Description, "Telegram returned an unsuccessful response"))
	}
	if result != nil && len(envelope.Result) > 0 {
		return json.Unmarshal(envelope.Result, result)
	}
	return nil
}

func redactTelegramToken(message, token string) string {
	if token != "" {
		message = strings.ReplaceAll(message, token, "[bot-token]")
	}
	return message
}

func waitTelegram(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
