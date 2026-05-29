// Package auth содержит средства аутентификации:
//
//   - безопасное хэширование паролей через bcrypt;
//   - генерация криптостойких сессионных токенов;
//   - проверка токена + контроль ролей при выполнении операций.
//
// Сессии живут в БД (см. пакет db), здесь только примитивы и хелперы.
package auth

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	"golang.org/x/crypto/bcrypt"
)

// HashPassword возвращает bcrypt-хэш пароля.
// bcrypt автоматически генерирует соль и встраивает её в результат,
// поэтому отдельно соль хранить не нужно.
func HashPassword(plain string) (string, error) {
	if len(plain) == 0 {
		return "", errors.New("empty password")
	}
	if len(plain) > 72 {
		// bcrypt молча обрезает на 72 байтах — лучше отвергнуть явно
		return "", errors.New("password too long (>72 bytes)")
	}
	b, err := bcrypt.GenerateFromPassword([]byte(plain), bcrypt.DefaultCost)
	if err != nil {
		return "", fmt.Errorf("bcrypt: %w", err)
	}
	return string(b), nil
}

// CheckPassword возвращает nil, если пароль совпадает с хэшем.
func CheckPassword(hash, plain string) error {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(plain))
}

// GenerateToken возвращает случайный hex-токен длиной 64 символа
// (32 байта энтропии). Этого достаточно, чтобы перебор был
// заведомо невозможен.
func GenerateToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
