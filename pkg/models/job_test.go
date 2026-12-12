package models

import "testing"

func TestValidateJobID(t *testing.T) {
	for _, bad := range []string{"", " ", "a/b", `a\b`, "..", "../x", "a..b", "/abs", `C:\x`, ".", "a\x00b"} {
		if ValidateJobID(bad) == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	for _, ok := range []string{"soilcrates", "job-1", "job_2.v1", "AbC123"} {
		if err := ValidateJobID(ok); err != nil {
			t.Errorf("%q refused: %v", ok, err)
		}
	}
}
