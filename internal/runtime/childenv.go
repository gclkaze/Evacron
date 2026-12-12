package runtime

import (
	goruntime "runtime"
	"strings"
)

// ChildEnvAllowlist is the explicit set of parent environment variables a
// child process receives; everything else (tokens, passwords, API keys) is
// dropped. Names match case-insensitively on Windows, exactly elsewhere.
var ChildEnvAllowlist = map[string][]string{
	"common":  {"PATH", "HOME", "USERPROFILE", "TEMP", "TMP", "TMPDIR", "LANG", "LC_ALL", "TZ"},
	"windows": {"PATHEXT", "SystemRoot", "SystemDrive", "windir", "ComSpec", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA", "ProgramData"},
	"unix":    {"USER", "LOGNAME", "SHELL"},
}

// MinimalEnv filters environ ("KEY=value" entries) down to the allowlist for goos.
func MinimalEnv(environ []string, goos string) []string {
	fold := goos == "windows"
	allowed := map[string]struct{}{}
	add := func(names []string) {
		for _, n := range names {
			if fold {
				n = strings.ToUpper(n)
			}
			allowed[n] = struct{}{}
		}
	}
	add(ChildEnvAllowlist["common"])
	if fold {
		add(ChildEnvAllowlist["windows"])
	} else {
		add(ChildEnvAllowlist["unix"])
	}

	out := make([]string, 0, len(allowed))
	for _, kv := range environ {
		i := strings.IndexByte(kv, '=')
		if i <= 0 { // also skips Windows "=C:=..." entries
			continue
		}
		k := kv[:i]
		if fold {
			k = strings.ToUpper(k)
		}
		if _, ok := allowed[k]; ok {
			out = append(out, kv)
		}
	}
	return out
}

func childEnv(environ []string) []string { return MinimalEnv(environ, goruntime.GOOS) }
