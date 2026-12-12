package fs

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestLoadOrCreateTokenCreatesOnceAndRestricts(t *testing.T) {
	p := filepath.Join(t.TempDir(), "sub", TokenFileName)
	t1, err := LoadOrCreateToken(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(t1) < 32 {
		t.Fatalf("token too short: %d", len(t1))
	}
	t2, err := LoadOrCreateToken(p)
	if err != nil || t2 != t1 {
		t.Fatalf("second call must return the same token (err=%v)", err)
	}
	if runtime.GOOS != "windows" {
		st, _ := os.Stat(p)
		if st.Mode().Perm() != 0o600 {
			t.Fatalf("mode = %v, want 0600", st.Mode().Perm())
		}
	}
}

func TestLoadOrCreateTokenRejectsShortFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), TokenFileName)
	_ = os.WriteFile(p, []byte("x"), 0o600)
	if _, err := LoadOrCreateToken(p); err == nil {
		t.Fatal("expected error for short token file")
	}
}
