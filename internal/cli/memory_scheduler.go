package cli

type memorySchedulerInstallConfig struct {
	CLIBinaryPath string
	ConfigPath    string
}

type memorySchedulerStatus struct {
	Platform  string `json:"platform"`
	Supported bool   `json:"supported"`
	Available bool   `json:"available"`
	Installed bool   `json:"installed"`
	Enabled   bool   `json:"enabled"`
	Active    bool   `json:"active"`
	UnitDir   string `json:"unit_dir,omitempty"`
	Detail    string `json:"detail,omitempty"`
}

type memoryScheduler interface {
	Install(cfg memorySchedulerInstallConfig) error
	Disable() error
	Uninstall() error
	Wake() error
	Status() memorySchedulerStatus
	BackgroundEnv() (map[string]string, error)
}
