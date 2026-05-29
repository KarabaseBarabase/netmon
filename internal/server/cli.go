package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/KarabaseBarabase/netmon/internal/auth"
	"github.com/KarabaseBarabase/netmon/internal/db"
)

// RunCLI работает с stdin. Поддерживает админ-команды:
//
//	useradd <login> <password> <role>   — добавить пользователя
//	users                                — список пользователей
//	agentadd <agent_id>                  — зарегистрировать агента,
//	                                        печатает его токен
//	agents                                — список агентов в БД
//	agenttoken <agent_id>                — получить токен агента
//	list / status                         — состояние подключённых агентов
//	exit
func (s *Server) RunCLI(ctx context.Context, in io.Reader) {
	scanner := bufio.NewScanner(in)
	fmt.Println("Команды: useradd, userdel, users, agentadd, agents, agenttoken, list, status, help, exit")
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		fmt.Print("> ")
		if !scanner.Scan() {
			return
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.Fields(line)
		switch parts[0] {
		case "help", "?":
			fmt.Println("  useradd <login> <password> <admin|operator>")
			fmt.Println("  users")
			fmt.Println("  agentadd <agent_id>")
			fmt.Println("  agents")
			fmt.Println("  list | status")
			fmt.Println("  exit")
		case "useradd":
			if len(parts) != 4 {
				fmt.Println("usage: useradd <login> <password> <admin|operator>")
				continue
			}
			role := parts[3]
			if role != "admin" && role != "operator" {
				fmt.Println("role must be admin or operator")
				continue
			}
			h, err := auth.HashPassword(parts[2])
			if err != nil {
				fmt.Println("hash:", err)
				continue
			}
			id, err := s.cfg.Store.CreateUser(ctx, parts[1], h, role)
			if err != nil {
				fmt.Println("createUser:", err)
				continue
			}
			fmt.Printf("создан пользователь #%d %s (%s)\n", id, parts[1], role)
		case "users":
			users, err := s.cfg.Store.ListUsers(ctx)
			if err != nil {
				fmt.Println("err:", err)
				continue
			}
			for _, u := range users {
				fmt.Printf("  %d  %-20s %s\n", u.ID, u.Username, u.Role)
			}
		case "userdel":
			if len(parts) != 2 {
				fmt.Println("usage: userdel <login>")
				continue
			}
			// не даём удалить последнего админа
			users, err := s.cfg.Store.ListUsers(ctx)
			if err != nil {
				fmt.Println("userdel:", err)
				continue
			}
			admins := 0
			var target *db.User
			for i := range users {
				if users[i].Role == "admin" {
					admins++
				}
				if users[i].Username == parts[1] {
					target = &users[i]
				}
			}
			if target == nil {
				fmt.Println("пользователь не найден")
				continue
			}
			if target.Role == "admin" && admins <= 1 {
				fmt.Println("отказано: это последний админ")
				continue
			}
			if err := s.cfg.Store.DeleteUser(ctx, parts[1]); err != nil {
				fmt.Println("userdel:", err)
				continue
			}
			fmt.Printf("пользователь %s удалён\n", parts[1])
		case "agentadd":
			if len(parts) != 2 {
				fmt.Println("usage: agentadd <agent_id>")
				continue
			}
			tok, err := auth.GenerateToken()
			if err != nil {
				fmt.Println("token:", err)
				continue
			}
			if err := s.cfg.Store.RegisterAgentEntry(ctx, parts[1], tok); err != nil {
				fmt.Println("err:", err)
				continue
			}
			fmt.Printf("agent_id: %s\nagent_token: %s\n", parts[1], tok)
			fmt.Println("(передайте токен агенту через флаг -token)")
		case "agents":
			ags, err := s.cfg.Store.ListAgents(ctx)
			if err != nil {
				fmt.Println("err:", err)
				continue
			}
			for _, a := range ags {
				ls := "never"
				if a.LastSeen.Valid {
					ls = a.LastSeen.Time.Format("2006-01-02 15:04:05")
				}
				fmt.Printf("  %-20s host=%s os=%s last_seen=%s\n",
					a.AgentID, a.Hostname, a.OS, ls)
			}
		case "agenttoken":
			if len(parts) != 2 {
				fmt.Println("usage: agenttoken <agent_id>")
				continue
			}
			tok, err := s.cfg.Store.GetAgentToken(ctx, parts[1])
			if err != nil {
				fmt.Println("agenttoken:", err)
				continue
			}
			fmt.Printf("agent_id: %s\nagent_token: %s\n", parts[1], tok)
		case "list", "status":
			snap := s.snapshotAgents()
			if len(snap) == 0 {
				fmt.Println("нет подключённых агентов")
				continue
			}
			for _, a := range snap {
				fmt.Printf("  %-20s %s CPU=%.1f%% RAM=%.0f/%.0fMB one-way=%dµs RTT=%dµs lost=%d ntp=%v\n",
					a.AgentID, a.Status, a.CPUPercent, a.RAMUsedMB, a.RAMTotalMB,
					a.OneWayUS, a.LastRTTUS, a.LostPackets, a.NTPSynced)
			}
		case "exit", "quit":
			return
		default:
			fmt.Printf("неизвестная команда: %q\n", parts[0])
		}
	}
}
