package runtime

import (
	"strings"
	"testing"

	"github.com/gclkaze/evacron/pkg/models"
)

func TestMinimalEnvDropsSecrets(t *testing.T) {
	in := []string{"PATH=/bin", "HOME=/h", "MY_API_TOKEN=s3cret", "INTERNAL_SECRET=x", "=C:=C:\\", "TMP=/t"}
	out := strings.Join(MinimalEnv(in, "linux"), "|")
	if strings.Contains(out, "s3cret") || strings.Contains(out, "INTERNAL_SECRET") {
		t.Fatalf("secret leaked: %q", out)
	}
	if !strings.Contains(out, "PATH=/bin") || !strings.Contains(out, "HOME=/h") {
		t.Fatalf("allowlisted var missing: %q", out)
	}
}

func TestMinimalEnvWindowsCaseInsensitive(t *testing.T) {
	out := MinimalEnv([]string{"Path=C:\\x", "SYSTEMROOT=C:\\W", "SECRET_KEY=z"}, "windows")
	if len(out) != 2 {
		t.Fatalf("got %v", out)
	}
}

func TestBuildCommandEnvHasNoParentSecret(t *testing.T) {
	t.Setenv("EVACRON_TEST_SECRET_TOKEN", "leak-me")
	r := NewCommandRunner(nil)
	cmd := r.buildCommand(models.Job{ID: "a", ScriptPath: "x.bat"})
	if cmd.Env == nil {
		t.Fatal("cmd.Env must be set explicitly")
	}
	for _, kv := range cmd.Env {
		if strings.HasPrefix(kv, "EVACRON_TEST_SECRET_TOKEN=") {
			t.Fatal("secret-looking parent variable reached the child")
		}
	}
}
