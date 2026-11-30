//go:build !unix

package procstat

import (
	"errors"
	"time"
)

// ErrUnsupported is returned where process CPU time is not measured.
// Calibration then fails, and workers report no CPU reading, so the
// verdict's CPU signal is unmeasured rather than guessed.
var ErrUnsupported = errors.New("procstat: process CPU time is only measured on unix")

// ProcessCPU is not measured on this platform.
func ProcessCPU() (time.Duration, error) { return 0, ErrUnsupported }
