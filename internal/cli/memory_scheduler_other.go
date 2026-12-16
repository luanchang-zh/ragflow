//go:build !linux

package cli

import (
	"fmt"
	"runtime"
)

type unsupportedScheduler struct{}

func newDefaultMemoryScheduler(_ MemoryCLIEnv) memoryScheduler {
	return &unsupportedScheduler{}
}

func (s *unsupportedScheduler) Install(_ memorySchedulerInstallConfig) error {
	return fmt.Errorf("automatic user-level scheduling is only supported via systemd on Linux (current platform: %s)", runtime.GOOS)
}

func (s *unsupportedScheduler) Disable() error {
	return nil
}

func (s *unsupportedScheduler) Uninstall() error {
	return nil
}

func (s *unsupportedScheduler) Wake() error {
	return fmt.Errorf("automatic user-level scheduling is not supported on %s", runtime.GOOS)
}

func (s *unsupportedScheduler) Status() memorySchedulerStatus {
	return memorySchedulerStatus{
		Platform:  runtime.GOOS,
		Supported: false,
		Available: false,
		Installed: false,
		Enabled:   false,
		Active:    false,
		Detail:    fmt.Sprintf("user-level scheduler integration is not implemented on %s", runtime.GOOS),
	}
}

func (s *unsupportedScheduler) BackgroundEnv() (map[string]string, error) {
	return nil, fmt.Errorf("background scheduler environment inspection is not supported on %s", runtime.GOOS)
}
