//go:build linux

package cli

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

const (
	systemdFlushServiceUnit = "ragflow-memory-flush.service"
	systemdFlushTimerUnit   = "ragflow-memory-flush.timer"
)

type linuxSystemdScheduler struct {
	env MemoryCLIEnv
}

func newDefaultMemoryScheduler(env MemoryCLIEnv) memoryScheduler {
	return &linuxSystemdScheduler{env: env}
}

func (s *linuxSystemdScheduler) systemdConfigDir() (string, error) {
	if envMap, err := s.BackgroundEnv(); err == nil {
		if xdg := strings.TrimSpace(envMap["XDG_CONFIG_HOME"]); xdg != "" {
			return filepath.Clean(xdg), nil
		}
		if home := strings.TrimSpace(envMap["HOME"]); home != "" {
			return filepath.Join(filepath.Clean(home), ".config"), nil
		}
	}
	cfgDir, err := s.env.UserConfigDir()
	if err != nil || strings.TrimSpace(cfgDir) == "" {
		return "", fmt.Errorf("cannot resolve user config dir for systemd units: %w", err)
	}
	return filepath.Clean(cfgDir), nil
}

func (s *linuxSystemdScheduler) unitDir() (string, error) {
	cfgDir, err := s.systemdConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(cfgDir, "systemd", "user"), nil
}

func (s *linuxSystemdScheduler) runSystemctl(args ...string) (string, error) {
	cmd := exec.Command("systemctl", append([]string{"--user"}, args...)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	combined := strings.TrimSpace(stdout.String())
	if stderrStr := strings.TrimSpace(stderr.String()); stderrStr != "" {
		if combined != "" {
			combined += ": " + stderrStr
		} else {
			combined = stderrStr
		}
	}
	if err != nil {
		return combined, fmt.Errorf("systemctl --user %s: %w (%s)", strings.Join(args, " "), err, redactDiagnostic(combined))
	}
	return stdout.String(), nil
}

func (s *linuxSystemdScheduler) checkAvailable() (bool, string) {
	if _, err := exec.LookPath("systemctl"); err != nil {
		return false, "systemctl is not installed"
	}
	if _, err := s.runSystemctl("show-environment"); err != nil {
		return false, redactDiagnostic(err.Error())
	}
	return true, ""
}

func renderSystemdServiceUnit(cfg memorySchedulerInstallConfig, overrideXDGConfigHome string) string {
	// Never embed API keys or secrets into unit files! Background execution
	// reads trusted rf.yml or systemd user environment variables.
	execCmd := quoteSystemdArg(cfg.CLIBinaryPath) + " memory flush"
	if strings.TrimSpace(cfg.ConfigPath) != "" {
		execCmd += " --config " + quoteSystemdArg(cfg.ConfigPath)
	}
	envLine := ""
	if strings.TrimSpace(overrideXDGConfigHome) != "" {
		envLine = fmt.Sprintf("Environment=%s\n", quoteSystemdArg("XDG_CONFIG_HOME="+overrideXDGConfigHome))
	}
	return fmt.Sprintf(`[Unit]
Description=RAGFlow Memory Hook Queue Flush (managed by ragflow-cli)
After=network-online.target

[Service]
Type=oneshot
%sExecStart=%s
`, envLine, execCmd)
}

func renderSystemdTimerUnit() string {
	return `[Unit]
Description=RAGFlow Memory Hook Periodic Flush Timer (managed by ragflow-cli)

[Timer]
OnCalendar=*-*-* *:*:00
AccuracySec=5s
Persistent=true
Unit=ragflow-memory-flush.service

[Install]
WantedBy=timers.target
`
}

func quoteSystemdArg(arg string) string {
	escaped := strings.ReplaceAll(arg, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`
}

func (s *linuxSystemdScheduler) Install(cfg memorySchedulerInstallConfig) error {
	if strings.TrimSpace(cfg.CLIBinaryPath) == "" {
		return fmt.Errorf("ragflow-cli binary path is required to install systemd units")
	}
	if ok, reason := s.checkAvailable(); !ok {
		return fmt.Errorf("user-level systemd is unavailable: %s", reason)
	}
	dir, err := s.unitDir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	servicePath := filepath.Join(dir, systemdFlushServiceUnit)
	timerPath := filepath.Join(dir, systemdFlushTimerUnit)
	overrideXDG := ""
	if curCfg, err := s.env.UserConfigDir(); err == nil && strings.TrimSpace(curCfg) != "" {
		if sysCfg, err2 := s.systemdConfigDir(); err2 == nil && filepath.Clean(curCfg) != filepath.Clean(sysCfg) {
			overrideXDG = filepath.Clean(curCfg)
		}
	}
	if err := atomicWritePrivateFile(dir, servicePath, []byte(renderSystemdServiceUnit(cfg, overrideXDG))); err != nil {
		return err
	}
	if err := atomicWritePrivateFile(dir, timerPath, []byte(renderSystemdTimerUnit())); err != nil {
		return err
	}
	if _, err := s.runSystemctl("daemon-reload"); err != nil {
		return err
	}
	if _, err := s.runSystemctl("enable", "--now", systemdFlushTimerUnit); err != nil {
		return err
	}
	return nil
}

func (s *linuxSystemdScheduler) Disable() error {
	if ok, reason := s.checkAvailable(); !ok {
		return fmt.Errorf("user-level systemd is unavailable: %s", reason)
	}
	_, err := s.runSystemctl("disable", "--now", systemdFlushTimerUnit)
	if err != nil {
		// If the unit isn't loaded yet, disable is idempotent.
		st := s.Status()
		if !st.Installed {
			return nil
		}
		return err
	}
	return nil
}

func (s *linuxSystemdScheduler) Uninstall() error {
	dir, err := s.unitDir()
	if err != nil {
		return err
	}
	if ok, _ := s.checkAvailable(); ok {
		_, _ = s.runSystemctl("disable", "--now", systemdFlushTimerUnit)
		_, _ = s.runSystemctl("stop", systemdFlushServiceUnit)
	}
	// Remove ONLY our two managed unit files; never touch unrelated user units or queue batches!
	for _, name := range []string{systemdFlushTimerUnit, systemdFlushServiceUnit} {
		p := filepath.Join(dir, name)
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if ok, _ := s.checkAvailable(); ok {
		_, _ = s.runSystemctl("daemon-reload")
	}
	return nil
}

func (s *linuxSystemdScheduler) Wake() error {
	if ok, reason := s.checkAvailable(); !ok {
		return fmt.Errorf("user-level systemd is unavailable: %s", reason)
	}
	// Non-blocking start so Hook never performs network calls or waits on remote uploads!
	_, err := s.runSystemctl("start", "--no-block", systemdFlushServiceUnit)
	return err
}

func (s *linuxSystemdScheduler) Status() memorySchedulerStatus {
	st := memorySchedulerStatus{
		Platform:  runtime.GOOS,
		Supported: true,
	}
	dir, err := s.unitDir()
	if err == nil {
		st.UnitDir = dir
		_, errSvc := os.Stat(filepath.Join(dir, systemdFlushServiceUnit))
		_, errTmr := os.Stat(filepath.Join(dir, systemdFlushTimerUnit))
		st.Installed = errSvc == nil && errTmr == nil
	}
	ok, reason := s.checkAvailable()
	st.Available = ok
	if !ok {
		st.Detail = reason
		return st
	}
	if out, err := s.runSystemctl("is-enabled", systemdFlushTimerUnit); err == nil {
		st.Enabled = strings.TrimSpace(out) == "enabled"
	}
	if out, err := s.runSystemctl("is-active", systemdFlushTimerUnit); err == nil {
		st.Active = strings.TrimSpace(out) == "active"
	}
	return st
}

func (s *linuxSystemdScheduler) BackgroundEnv() (map[string]string, error) {
	out, err := s.runSystemctl("show-environment")
	if err != nil {
		return nil, err
	}
	envMap := make(map[string]string)
	for _, line := range strings.Split(out, "\n") {
		if k, v, ok := strings.Cut(line, "="); ok && k != "" {
			envMap[k] = v
		}
	}
	return envMap, nil
}
