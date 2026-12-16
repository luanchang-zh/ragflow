package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	memoryHookDefaultFlushTurns       = 5
	memoryHookDefaultFlushIdleMinutes = 5
	memoryHookDefaultFlushChars       = 32000
	memoryHookDefaultRemindEveryTurns = 5
	memoryHookDefaultQueueMaxBytes    = 256 * 1024 * 1024 // 256 MiB
	memoryHookTurnExecutionRuneBudget = 8000
	memoryHookIncompleteTurnRetention = 24 * time.Hour
)

type memoryCLIHookSection struct {
	Enabled           *bool                 `yaml:"enabled,omitempty"`
	RemindEnabled     *bool                 `yaml:"remind_enabled,omitempty"`
	RemindEveryTurns  *int                  `yaml:"remind_every_turns,omitempty"`
	FlushTurns        *int                  `yaml:"flush_turns,omitempty"`
	FlushIdleMinutes  *int                  `yaml:"flush_idle_minutes,omitempty"`
	FlushChars        *int                  `yaml:"flush_chars,omitempty"`
	FlushOnSessionEnd *bool                 `yaml:"flush_on_session_end,omitempty"`
	QueueMaxBytes     *int64                `yaml:"queue_max_bytes,omitempty"`
	PrincipalID       string                `yaml:"principal_id,omitempty"`
	MCPEndpoint       string                `yaml:"mcp_endpoint,omitempty"`
	MCPMemoryID       string                `yaml:"mcp_memory_id,omitempty"`
	Bindings          []memoryCLIDirBinding `yaml:"bindings,omitempty"`
}

type memoryCLIDirBinding struct {
	Path       string `yaml:"path" json:"path"`
	MemoryID   string `yaml:"memory_id" json:"memory_id"`
	MemoryName string `yaml:"memory_name,omitempty" json:"memory_name,omitempty"`
	EnabledAt  string `yaml:"enabled_at,omitempty" json:"enabled_at,omitempty"`
	Enabled    bool   `yaml:"enabled" json:"enabled"`
}

// memoryTargetBinding is the resolved capture target for one working directory.
// Keeping resolution behind memoryTargetResolver isolates local path bindings
// so a future team Workspace resolver can replace it without touching the
// queue, batcher, uploader, or server model.
type memoryTargetBinding struct {
	MemoryID    string
	MemoryName  string
	MatchedPath string
	EnabledAt   time.Time
	Source      string // "local_binding"
}

type memoryTargetResolver interface {
	ResolveHookTarget(cwd string) (*memoryTargetBinding, bool)
	ResolveCLITarget(cwd string) (*memoryTargetBinding, bool)
}

type localDirTargetResolver struct {
	bindings []memoryCLIDirBinding
}

func newLocalDirTargetResolver(bindings []memoryCLIDirBinding) memoryTargetResolver {
	return &localDirTargetResolver{bindings: bindings}
}

func (r *localDirTargetResolver) ResolveHookTarget(cwd string) (*memoryTargetBinding, bool) {
	return r.match(cwd, true)
}

func (r *localDirTargetResolver) ResolveCLITarget(cwd string) (*memoryTargetBinding, bool) {
	return r.match(cwd, false)
}

func (r *localDirTargetResolver) match(cwd string, requireEnabled bool) (*memoryTargetBinding, bool) {
	normCWD := canonicalLocalPath(cwd)
	if normCWD == "" {
		return nil, false
	}
	var best *memoryTargetBinding
	bestLen := -1
	for _, b := range r.bindings {
		if requireEnabled && !b.Enabled {
			continue
		}
		if strings.TrimSpace(b.MemoryID) == "" {
			continue
		}
		normBind := canonicalLocalPath(b.Path)
		if normBind == "" {
			continue
		}
		if !pathMatchesDirectory(normCWD, normBind) {
			continue
		}
		if len(normBind) > bestLen {
			bestLen = len(normBind)
			var enabledAt time.Time
			if ts := strings.TrimSpace(b.EnabledAt); ts != "" {
				if parsed, err := time.Parse(time.RFC3339Nano, ts); err == nil {
					enabledAt = parsed
				}
			}
			best = &memoryTargetBinding{
				MemoryID:    strings.TrimSpace(b.MemoryID),
				MemoryName:  strings.TrimSpace(b.MemoryName),
				MatchedPath: normBind,
				EnabledAt:   enabledAt,
				Source:      "local_binding",
			}
		}
	}
	return best, best != nil
}

// canonicalLocalPath cleans, absolutizes, and resolves symlinks where possible.
// It never walks up to git roots or inspects git remotes.
func canonicalLocalPath(raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	p = filepath.Clean(p)
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		p = filepath.Clean(resolved)
	}
	return p
}

// pathMatchesDirectory checks whether cwd is equal to base or strictly inside
// base. Sibling prefixes like /work/app vs /work/app2 do NOT match.
func pathMatchesDirectory(cwd, base string) bool {
	if cwd == base {
		return true
	}
	if base == string(filepath.Separator) {
		return strings.HasPrefix(cwd, base)
	}
	return strings.HasPrefix(cwd, base+string(filepath.Separator))
}

type resolvedHookSettings struct {
	ConfigPath        string
	BaseURL           string
	APIKey            string
	APIKeySource      string // "env", "config", "none"
	ExplicitMemoryID  string // from env or top-level/memory.memory_id
	ExplicitSource    string // "env", "config", ""
	CaptureEnabled    bool
	RemindEnabled     bool
	RemindEveryTurns  int
	FlushTurns        int
	FlushIdleMinutes  int
	FlushChars        int
	FlushOnSessionEnd bool
	QueueMaxBytes     int64
	PrincipalID       string
	MCPEndpoint       string
	MCPMemoryID       string
	Bindings          []memoryCLIDirBinding
	RawConfig         memoryCLIConfigFile
}

func resolveMemoryHookSettings(explicitPath string, hasExplicitFlag bool, env MemoryCLIEnv) (*resolvedHookSettings, error) {
	configPath, mustExist, err := resolveMemoryConfigFilePath(explicitPath, hasExplicitFlag, env)
	if err != nil {
		return nil, err
	}
	var fileCfg memoryCLIConfigFile
	if configPath != "" {
		data, readErr := os.ReadFile(configPath)
		if readErr != nil {
			if !os.IsNotExist(readErr) || mustExist {
				return nil, fmt.Errorf("failed to read config file %s: %w", configPath, readErr)
			}
		} else if len(strings.TrimSpace(string(data))) > 0 {
			if err := yaml.Unmarshal(data, &fileCfg); err != nil {
				return nil, fmt.Errorf("failed to parse config file %s: %w", configPath, err)
			}
		}
	}

	rawHost := strings.TrimSpace(fileCfg.Host)
	if envHost, ok := env.LookupEnv("RAGFLOW_HOST"); ok && strings.TrimSpace(envHost) != "" {
		rawHost = strings.TrimSpace(envHost)
	}
	if rawHost == "" {
		rawHost = memoryCLIDefaultHost
	}
	baseURL, err := normalizeMemoryCLIBaseURL(rawHost)
	if err != nil {
		return nil, err
	}

	apiKey := strings.TrimSpace(fileCfg.APIKey)
	apiKeySource := "none"
	if apiKey != "" {
		apiKeySource = "config"
	}
	if envKey, ok := env.LookupEnv("RAGFLOW_API_KEY"); ok && strings.TrimSpace(envKey) != "" {
		apiKey = strings.TrimSpace(envKey)
		apiKeySource = "env"
	}

	explicitMemID := strings.TrimSpace(fileCfg.Memory.MemoryID)
	if explicitMemID == "" {
		explicitMemID = strings.TrimSpace(fileCfg.MemoryID)
	}
	explicitSource := ""
	if explicitMemID != "" {
		explicitSource = "config"
	}
	if envMemID, ok := env.LookupEnv("RAGFLOW_MEMORY_ID"); ok && strings.TrimSpace(envMemID) != "" {
		explicitMemID = strings.TrimSpace(envMemID)
		explicitSource = "env"
	}

	h := fileCfg.Memory.Hook
	captureEnabled := false
	if h.Enabled != nil {
		captureEnabled = *h.Enabled
	}
	remindEnabled := false
	if h.RemindEnabled != nil {
		remindEnabled = *h.RemindEnabled
	}
	remindEvery := memoryHookDefaultRemindEveryTurns
	if h.RemindEveryTurns != nil && *h.RemindEveryTurns > 0 {
		remindEvery = *h.RemindEveryTurns
	}
	flushTurns := memoryHookDefaultFlushTurns
	if h.FlushTurns != nil && *h.FlushTurns > 0 {
		flushTurns = *h.FlushTurns
	}
	flushIdle := memoryHookDefaultFlushIdleMinutes
	if h.FlushIdleMinutes != nil && *h.FlushIdleMinutes > 0 {
		flushIdle = *h.FlushIdleMinutes
	}
	flushChars := memoryHookDefaultFlushChars
	if h.FlushChars != nil && *h.FlushChars > 0 {
		flushChars = *h.FlushChars
	}
	flushOnEnd := true
	if h.FlushOnSessionEnd != nil {
		flushOnEnd = *h.FlushOnSessionEnd
	}
	queueMaxBytes := int64(memoryHookDefaultQueueMaxBytes)
	if h.QueueMaxBytes != nil && *h.QueueMaxBytes > 0 {
		queueMaxBytes = *h.QueueMaxBytes
	}

	mcpMemoryID := strings.TrimSpace(h.MCPMemoryID)
	if envMCPMem, ok := env.LookupEnv("RAGFLOW_MCP_MEMORY_ID"); ok && strings.TrimSpace(envMCPMem) != "" {
		mcpMemoryID = strings.TrimSpace(envMCPMem)
	}

	return &resolvedHookSettings{
		ConfigPath:        configPath,
		BaseURL:           baseURL,
		APIKey:            apiKey,
		APIKeySource:      apiKeySource,
		ExplicitMemoryID:  explicitMemID,
		ExplicitSource:    explicitSource,
		CaptureEnabled:    captureEnabled,
		RemindEnabled:     remindEnabled,
		RemindEveryTurns:  remindEvery,
		FlushTurns:        flushTurns,
		FlushIdleMinutes:  flushIdle,
		FlushChars:        flushChars,
		FlushOnSessionEnd: flushOnEnd,
		QueueMaxBytes:     queueMaxBytes,
		PrincipalID:       strings.TrimSpace(h.PrincipalID),
		MCPEndpoint:       strings.TrimSpace(h.MCPEndpoint),
		MCPMemoryID:       mcpMemoryID,
		Bindings:          append([]memoryCLIDirBinding(nil), h.Bindings...),
		RawConfig:         fileCfg,
	}, nil
}

func resolveMemoryConfigFilePath(explicitPath string, hasExplicitFlag bool, env MemoryCLIEnv) (string, bool, error) {
	if hasExplicitFlag {
		if strings.TrimSpace(explicitPath) == "" {
			return "", false, fmt.Errorf("--config path must not be empty")
		}
		return explicitPath, true, nil
	}
	if envPath, ok := env.LookupEnv("RAGFLOW_CONFIG_FILE"); ok && strings.TrimSpace(envPath) != "" {
		return strings.TrimSpace(envPath), true, nil
	}
	dir, err := env.UserConfigDir()
	if err != nil || strings.TrimSpace(dir) == "" {
		return "", false, nil
	}
	return filepath.Join(dir, "ragflow", "rf.yml"), false, nil
}

func saveMemoryCLIConfigFile(path string, cfg memoryCLIConfigFile) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("config path is empty")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	data, err := yaml.Marshal(&cfg)
	if err != nil {
		return err
	}
	return atomicWritePrivateFile(dir, path, data)
}

func atomicWritePrivateFile(dir, path string, data []byte) error {
	f, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := f.Chmod(0600); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func boolPtr(v bool) *bool { return &v }
func intPtrCLI(v int) *int { return &v }
