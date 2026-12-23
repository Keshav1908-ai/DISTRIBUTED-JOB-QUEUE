//go:build !windows && !unix

package sysstats

import "time"

func processCPUTime() (time.Duration, bool) { return 0, false }
