package executor

import "os/exec"

type CommandBuilder interface {
	Build(filePath string) *exec.Cmd
}
