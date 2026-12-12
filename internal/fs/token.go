package fs

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// TokenFileName is the name of the local WebSocket token file.
const TokenFileName = "ws.token"

// DefaultTokenPath returns <user config dir>/<appName>/ws.token, i.e. in the
// current user's profile (%AppData% on Windows, ~/.config on Linux).
func DefaultTokenPath(appName string) (string, error) {
	appName = strings.ToLower(strings.TrimSpace(appName))
	if appName == "" {
		return "", errors.New("appName is empty")
	}
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("user config dir: %w", err)
	}
	return filepath.Join(dir, appName, TokenFileName), nil
}

// LoadOrCreateToken returns the token stored at path. If the file does not
// exist it is created once, owner-only (0600 on Unix; an ACL granting only
// the current user on Windows), holding 256 random bits as hex. An existing
// file is never rewritten. The token value is never logged here.
func LoadOrCreateToken(path string) (string, error) {
	if b, err := os.ReadFile(path); err == nil {
		return validToken(b)
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("read token file %q: %w", path, err)
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", fmt.Errorf("create token dir: %w", err)
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate token: %w", err)
	}
	token := hex.EncodeToString(raw)

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if os.IsExist(err) { // lost a race with another start: use theirs
			b, rerr := os.ReadFile(path)
			if rerr != nil {
				return "", fmt.Errorf("read token file %q: %w", path, rerr)
			}
			return validToken(b)
		}
		return "", fmt.Errorf("create token file %q: %w", path, err)
	}
	// Restrict BEFORE the secret is written.
	if err := restrictToOwner(path); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("restrict token file %q: %w", path, err)
	}
	if _, err := f.WriteString(token + "\n"); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("write token file: %w", err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close token file: %w", err)
	}
	return token, nil
}

func validToken(b []byte) (string, error) {
	t := strings.TrimSpace(string(b))
	if len(t) < 32 {
		return "", errors.New("token file is empty or too short; delete it to create a new one")
	}
	return t, nil
}
