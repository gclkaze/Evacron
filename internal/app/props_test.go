package app

import (
	"path/filepath"
	"testing"
)

func TestReadPropertiesMissingFileReturnsError(t *testing.T) {
	inst := &Evacron{propsPath: filepath.Join(t.TempDir(), "nope.properties")}
	if err := inst.readProperties(); err == nil {
		t.Fatal("expected an error, not a panic")
	}
}
