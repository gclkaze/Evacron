//go:build windows

package fs

import (
	"fmt"
	"os/exec"

	"golang.org/x/sys/windows"
)

// restrictToOwner removes inherited permissions and grants full control to
// the current user only.
func restrictToOwner(path string) error {
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	sid := tu.User.Sid.String()
	out, err := exec.Command("icacls.exe", path, "/inheritance:r", "/grant:r", "*"+sid+":F").CombinedOutput()
	if err != nil {
		return fmt.Errorf("icacls: %v: %s", err, out)
	}
	return nil
}
