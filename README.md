

## Сборка

```
go mod tidy
go build -o bin/server ./cmd/server
go build -o bin/agent  ./cmd/agent
go build -o bin/client ./cmd/client     # GUI (Fyne)
```
P.S. 
под билд для Windows не забыть добавить .exe
На Windows для GUI-клиента нужен GCC (Fyne использует CGO). На Linux —
системные пакеты `libgl1-mesa-dev`, `xorg-dev`.

## Развёртывание

1. Установить PostgreSQL, создать БД и пользователя:
   ```
   createuser netmon -P     # пароль: netmon
   createdb netmon -O netmon
   ```
   p.s. в повершеле нужно указать юзера постгрес, иначе будет создаваться от пользователя виндовс
2. Запустить сервер:
   ```
   ./server -addr :5050 \
       -dsn 'postgres://netmon:netmon@localhost:5432/netmon?sslmode=disable'
   ```
3. В CLI сервера создать админа и зарегистрировать агента:
   ```
   > useradd admin admin1234 admin
   > agentadd web-01
   agent_token: <скопировать>
   ```
4. На наблюдаемом хосте запустить агента:
   ```
   ./agent -server <ip>:5050 -id web-01 -token <agent_token>
   ```
5. Запустить GUI-клиент, ввести host:port, логин/пароль.

## Структура

* `cmd/server`, `cmd/agent`, `cmd/client` — точки входа.
* `internal/protocol`  — общие константы и типы.
* `internal/binframe`  — фрейминг прикладного протокола.
* `internal/auth`      — bcrypt и сессионные токены.
* `internal/db`        — PostgreSQL: схема и запросы.
* `internal/ntpcheck`  — фоновая проверка NTP.
* `internal/agent`     — реализация агента.
* `internal/server`    — реализация сервера (handlers, CLI, logger).
* `internal/client`    — клиентская RPC-библиотека.
