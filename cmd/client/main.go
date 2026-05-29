// cmd/client — графический клиент netmon на Fyne.
//
// Сценарии:
//  1. Окно логина -> ввод host/port/login/password
//  2. Главное окно: таблица агентов, кнопки действий
//     (Ping, Report Now, Fetch Diag, History, NTP, Users)
package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/dialog"
	"fyne.io/fyne/v2/layout"
	"fyne.io/fyne/v2/widget"

	"github.com/KarabaseBarabase/netmon/internal/client"
	"github.com/KarabaseBarabase/netmon/internal/protocol"
)

// state — глобальное состояние GUI: соединение, кэш агентов и т.п.
type state struct {
	mu     sync.Mutex
	cli    *client.Client
	agents []protocol.AgentSummary
	win    fyne.Window
	app    fyne.App
}

func main() {
	a := app.NewWithID("netmon.client")
	w := a.NewWindow("netmon — клиент мониторинга")
	w.Resize(fyne.NewSize(900, 600))

	st := &state{app: a, win: w}
	st.showLogin()
	w.ShowAndRun()
}

// Login

func (s *state) showLogin() {
	hostEntry := widget.NewEntry()
	hostEntry.SetText("127.0.0.1:5050")

	userEntry := widget.NewEntry()
	userEntry.SetPlaceHolder("логин")

	passEntry := widget.NewPasswordEntry()
	passEntry.SetPlaceHolder("пароль")

	statusLbl := widget.NewLabel("")
	statusLbl.Alignment = fyne.TextAlignCenter
	statusLbl.Wrapping = fyne.TextWrapWord

	doLogin := func() {
		statusLbl.SetText("подключение...")
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, err := client.Dial(ctx, hostEntry.Text)
			if err != nil {
				s.setStatus(statusLbl, "ошибка: "+err.Error())
				return
			}
			if _, err := c.Login(ctx, userEntry.Text, passEntry.Text); err != nil {
				_ = c.Close()
				s.setStatus(statusLbl, "логин: "+err.Error())
				return
			}
			s.mu.Lock()
			s.cli = c
			s.mu.Unlock()
			s.showMain()
		}()
	}

	// Enter в любом поле = клик по «Войти»
	hostEntry.OnSubmitted = func(string) { doLogin() }
	userEntry.OnSubmitted = func(string) { doLogin() }
	passEntry.OnSubmitted = func(string) { doLogin() }

	loginBtn := widget.NewButton("Войти", doLogin)
	loginBtn.Importance = widget.HighImportance

	title := widget.NewLabelWithStyle("netmon",
		fyne.TextAlignCenter, fyne.TextStyle{Bold: true})

	form := widget.NewForm(
		widget.NewFormItem("Сервер", hostEntry),
		widget.NewFormItem("Логин", userEntry),
		widget.NewFormItem("Пароль", passEntry),
	)

	// фиксируем ширину формы — иначе она схлопнется до минимальной
	content := container.NewVBox(
		title,
		widget.NewSeparator(),
		form,
		loginBtn,
		statusLbl,
	)
	sized := container.New(
		layout.NewGridWrapLayout(fyne.NewSize(360, content.MinSize().Height)),
		content,
	)

	s.win.SetContent(container.NewCenter(sized))
	s.win.Canvas().Focus(userEntry)
}

func (s *state) setStatus(lbl *widget.Label, text string) {
	lbl.SetText(text)
}

// ------------------- Main window -------------------

func (s *state) showMain() {
	headerLbl := widget.NewLabelWithStyle(
		fmt.Sprintf("Пользователь: роль=%s", s.cli.Role()),
		fyne.TextAlignLeading, fyne.TextStyle{Bold: true})

	// строка состояния — показывает, какой агент выделен
	selectedLbl := widget.NewLabel("Агент не выбран — кликните по строке в таблице")

	table := widget.NewTable(
		func() (int, int) {
			s.mu.Lock()
			defer s.mu.Unlock()
			return len(s.agents) + 1, 7
		},
		func() fyne.CanvasObject { return widget.NewLabel("....................") },
		func(id widget.TableCellID, o fyne.CanvasObject) {
			l := o.(*widget.Label)
			if id.Row == 0 {
				headers := []string{"Agent", "Status", "CPU%", "RAM(MB)", "Delay(µs)", "RTT(µs)", "Lost"}
				l.SetText(headers[id.Col])
				l.TextStyle = fyne.TextStyle{Bold: true}
				return
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if id.Row-1 >= len(s.agents) {
				l.SetText("")
				return
			}
			a := s.agents[id.Row-1]
			switch id.Col {
			case 0:
				l.SetText(a.AgentID)
			case 1:
				l.SetText(a.Status)
			case 2:
				l.SetText(fmt.Sprintf("%.1f", a.CPUPercent))
			case 3:
				l.SetText(fmt.Sprintf("%.0f/%.0f", a.RAMUsedMB, a.RAMTotalMB))
			case 4:
				l.SetText(strconv.FormatInt(a.OneWayUS, 10))
			case 5:
				l.SetText(strconv.FormatInt(a.LastRTTUS, 10))
			case 6:
				l.SetText(strconv.FormatUint(a.LostPackets, 10))
			}
		},
	)
	table.SetColumnWidth(0, 150)
	table.SetColumnWidth(1, 80)
	table.SetColumnWidth(2, 70)
	table.SetColumnWidth(3, 110)
	table.SetColumnWidth(4, 90)
	table.SetColumnWidth(5, 90)
	table.SetColumnWidth(6, 60)

	var selected string
	table.OnSelected = func(id widget.TableCellID) {
		if id.Row <= 0 {
			table.UnselectAll()
			return
		}
		s.mu.Lock()
		if id.Row-1 < len(s.agents) {
			selected = s.agents[id.Row-1].AgentID
		}
		s.mu.Unlock()
		selectedLbl.SetText("Выбран агент: " + selected)
	}

	// хелперы: показывают диалог гарантированно из UI-потока
	showInfo := func(title, msg string) {
		dialog.ShowInformation(title, msg, s.win)
	}
	showErr := func(err error) {
		dialog.ShowError(err, s.win)
	}
	requireSelection := func() bool {
		if selected == "" {
			showInfo("Не выбран агент",
				"Сначала кликните по строке в таблице, чтобы выбрать агента.")
			return false
		}
		return true
	}

	refresh := func() {
		go func() {
			ags, err := s.cli.ListAgents()
			if err != nil {
				showErr(err)
				return
			}
			sort.Slice(ags, func(i, j int) bool { return ags[i].AgentID < ags[j].AgentID })
			s.mu.Lock()
			s.agents = ags
			s.mu.Unlock()
			table.Refresh()
		}()
	}

	pingBtn := widget.NewButton("Ping", func() {
		if !requireSelection() {
			return
		}
		target := selected
		go func() {
			d, err := s.cli.PingAgent(target)
			if err != nil {
				showErr(err)
				return
			}
			showInfo("Ping", fmt.Sprintf("RTT до %s: %s", target, d))
		}()
	})
	reportBtn := widget.NewButton("Report Now", func() {
		if !requireSelection() {
			return
		}
		target := selected
		go func() {
			if err := s.cli.RequestReportNow(target); err != nil {
				showErr(err)
				return
			}
			time.Sleep(1 * time.Second)
			refresh()
			showInfo("Report Now", "Запрошен внеплановый отчёт у "+target)
		}()
	})
	diagBtn := widget.NewButton("Fetch Diagnostic", func() {
		if !requireSelection() {
			return
		}
		target := selected
		go func() {
			name, data, err := s.cli.FetchDiagnostic(target)
			if err != nil {
				showErr(err)
				return
			}
			path := "./" + name
			if err := os.WriteFile(path, data, 0o644); err != nil {
				showErr(err)
				return
			}
			showInfo("Diagnostic",
				fmt.Sprintf("Сохранено: %s (%d байт)", path, len(data)))
		}()
	})
	historyBtn := widget.NewButton("История", func() {
		if !requireSelection() {
			return
		}
		s.showHistory(selected)
	})
	ntpBtn := widget.NewButton("NTP", func() {
		go func() {
			rows, err := s.cli.GetNTPStatus()
			if err != nil {
				showErr(err)
				return
			}
			var msg string
			for _, r := range rows {
				st := "OK"
				if !r.Synced {
					st = "DESYNC"
				}
				msg += fmt.Sprintf("%s: %s (offset=%dµs)\n", r.AgentID, st, r.OffsetUS)
			}
			if msg == "" {
				msg = "(нет данных)"
			}
			showInfo("NTP-статус", msg)
		}()
	})
	usersBtn := widget.NewButton("Пользователи", func() {
		go func() {
			users, err := s.cli.ListUsers()
			if err != nil {
				showErr(err)
				return
			}
			var msg string
			for _, u := range users {
				msg += fmt.Sprintf("#%d %s (%s)\n", u.ID, u.Username, u.Role)
			}
			if msg == "" {
				msg = "(нет пользователей)"
			}
			showInfo("Пользователи", msg)
		}()
	})

	refreshBtn := widget.NewButton("⟳ Обновить", refresh)

	logoutBtn := widget.NewButton("Выйти", func() {
		_ = s.cli.Logout()
		_ = s.cli.Close()
		s.mu.Lock()
		s.cli = nil
		s.mu.Unlock()
		s.showLogin()
	})

	toolbar := container.NewHBox(
		pingBtn, reportBtn, diagBtn, historyBtn, ntpBtn, usersBtn,
		widget.NewSeparator(), refreshBtn, logoutBtn,
	)

	s.win.SetContent(container.NewBorder(
		container.NewVBox(headerLbl, toolbar, selectedLbl),
		nil, nil, nil,
		table,
	))

	// нотификации
	go func() {
		for range s.cli.Notifications() {
			refresh()
		}
	}()
	// авто-обновление
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for range t.C {
			s.mu.Lock()
			c := s.cli
			s.mu.Unlock()
			if c == nil {
				return
			}
			refresh()
		}
	}()

	refresh()
}

// showHistory открывает диалог со списком исторических замеров.
func (s *state) showHistory(agentID string) {
	go func() {
		to := time.Now()
		from := to.Add(-30 * time.Minute)
		rows, err := s.cli.GetHistory(agentID, from, to, 100)
		if err != nil {
			dialog.ShowError(err, s.win)
			return
		}
		var msg string
		if len(rows) == 0 {
			msg = "(нет данных за последние 30 минут)"
		}
		for _, r := range rows {
			msg += fmt.Sprintf("%s  CPU=%.1f%%  RAM=%.0fMB  delay=%dµs\n",
				r.Ts.Format("15:04:05"), r.CPUPercent, r.RAMUsedMB, r.OneWayUS)
		}
		t := widget.NewLabel(msg)
		t.Wrapping = fyne.TextWrapOff
		d := dialog.NewCustom("История: "+agentID, "OK",
			container.NewScroll(t), s.win)
		d.Resize(fyne.NewSize(700, 500))
		d.Show()
	}()
}
