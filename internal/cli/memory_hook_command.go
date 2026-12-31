//
//  Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//

package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"ragflow/internal/permission"
)

const (
	memoryHookRecordVersion = 1
	memoryHookHTTPTimeout   = 10 * time.Second
	memoryHookStdinTimeout  = 5 * time.Second
	memoryHookMaxStdinBytes = 32 << 20
)

type memoryHookEnv struct {
	lookupEnv     func(string) string
	userConfigDir func() (string, error)
	homeDir       func() (string, error)
	executable    func() (string, error)
	httpTimeout   time.Duration
	stdinTimeout  time.Duration
}

func defaultMemoryHookEnv() memoryHookEnv {
	return memoryHookEnv{
		lookupEnv:     os.Getenv,
		userConfigDir: os.UserConfigDir,
		homeDir:       os.UserHomeDir,
		executable:    os.Executable,
		httpTimeout:   memoryHookHTTPTimeout,
		stdinTimeout:  memoryHookStdinTimeout,
	}
}

type memoryHookRecord struct {
	Version      int               `json:"version"`
	Host         string            `json:"host"`
	MemoryID     string            `json:"memory_id"`
	UserID       string            `json:"user_id"`
	CLIPath      string            `json:"cli_path"`
	ConfigPath   string            `json:"config_path"`
	Server       string            `json:"server"`
	APIKeySHA256 string            `json:"api_key_sha256"`
	PluginSHA256 map[string]string `json:"plugin_sha256,omitempty"`
}

type memoryHookSetupResult struct {
	Action         string `json:"action"`
	Host           string `json:"host"`
	MemoryID       string `json:"memory_id,omitempty"`
	UserID         string `json:"user_id,omitempty"`
	Server         string `json:"server,omitempty"`
	ConfigPath     string `json:"config_path,omitempty"`
	HostConfigPath string `json:"host_config_path,omitempty"`
	HostConfigured bool   `json:"host_configured"`
	TrustStatus    string `json:"trust_status,omitempty"`
	PluginDir      string `json:"plugin_dir,omitempty"`
	PatchPath      string `json:"patch_path,omitempty"`
	Scope          string `json:"scope,omitempty"`
}

func normalizeMemoryHookHost(host string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(host)) {
	case "codex", "dsh", "workbuddy":
		return strings.ToLower(strings.TrimSpace(host)), nil
	}
	return "", errors.New("host must be one of codex, dsh, workbuddy")
}

func isMemoryHookName(arg string) bool {
	return arg == "install-hook" || arg == "uninstall-hook" || arg == "capture-memory"
}

// IsMemoryHookCommand reports whether args select a Memory Hook entry point.
func IsMemoryHookCommand(args []string) bool {
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "-f" || a == "--config" || a == "-o" || a == "--output":
			i++
		case strings.HasPrefix(a, "--config=") || strings.HasPrefix(a, "--output="):
			continue
		case a == "--":
			return i+1 < len(args) && isMemoryHookName(args[i+1])
		case strings.HasPrefix(a, "-"):
			return false
		default:
			return isMemoryHookName(a)
		}
	}
	return false
}

type memoryHookArgs struct {
	command    string
	subArgs    []string
	configPath string
	hasConfig  bool
	outputJSON bool
	wantHelp   bool
}

func parseMemoryHookArgs(args []string) (*memoryHookArgs, error) {
	parsed := &memoryHookArgs{}
	var positionals []string
	setValue := func(name, v string) error {
		if strings.TrimSpace(v) == "" {
			return fmt.Errorf("flag %s requires a non-empty value", name)
		}
		switch name {
		case "-f", "--config":
			parsed.configPath, parsed.hasConfig = v, true
			return nil
		default:
			switch v {
			case "json":
				parsed.outputJSON = true
			case "text", "plain":
				parsed.outputJSON = false
			default:
				return errors.New("--output must be plain, text, or json")
			}
			return nil
		}
	}
loop:
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			positionals = append(positionals, args[i+1:]...)
			break loop
		case a == "-f" || a == "--config" || a == "-o" || a == "--output":
			if i+1 >= len(args) {
				return nil, fmt.Errorf("flag %s requires a value", a)
			}
			i++
			if err := setValue(a, args[i]); err != nil {
				return nil, err
			}
		case strings.HasPrefix(a, "--config=") || strings.HasPrefix(a, "--output="):
			name, v, _ := strings.Cut(a, "=")
			if err := setValue(name, v); err != nil {
				return nil, err
			}
		case a == "--help":
			parsed.wantHelp = true
		case strings.HasPrefix(a, "-"):
			return nil, fmt.Errorf("unknown flag %q", a)
		default:
			positionals = append(positionals, a)
		}
	}
	if len(positionals) == 0 {
		return nil, errors.New("expected install-hook or uninstall-hook")
	}
	parsed.command, parsed.subArgs = positionals[0], positionals[1:]
	return parsed, nil
}

// RunMemoryHookCommand runs an install-hook, uninstall-hook, or capture-memory
// invocation without entering the interactive CLI or password login.
func RunMemoryHookCommand(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return runMemoryHookCommand(args, stdin, stdout, stderr, defaultMemoryHookEnv())
}

func runMemoryHookCommand(args []string, stdin io.Reader, stdout, stderr io.Writer, env memoryHookEnv) int {
	if env.httpTimeout <= 0 {
		env.httpTimeout = memoryHookHTTPTimeout
	}
	if env.stdinTimeout <= 0 {
		env.stdinTimeout = memoryHookStdinTimeout
	}
	fail := func(code int, format string, a ...any) int {
		fmt.Fprintf(stderr, "Error: "+format+"\n", a...)
		return code
	}
	parsed, err := parseMemoryHookArgs(args)
	if err != nil {
		return fail(2, "%v", err)
	}
	switch parsed.command {
	case "install-hook":
		if parsed.wantHelp {
			printMemoryHookUsage(stdout)
			return 0
		}
		if len(parsed.subArgs) != 2 || strings.TrimSpace(parsed.subArgs[1]) == "" {
			return fail(2, "install-hook requires <host> <memory_id>")
		}
	case "uninstall-hook":
		if parsed.wantHelp {
			printMemoryHookUsage(stdout)
			return 0
		}
		if len(parsed.subArgs) != 1 {
			return fail(2, "uninstall-hook requires <host>")
		}
	case "capture-memory":
		if parsed.wantHelp || len(parsed.subArgs) != 1 {
			return fail(2, "capture-memory requires exactly <host>")
		}
	default:
		return fail(2, "unsupported command %q", parsed.command)
	}
	host, err := normalizeMemoryHookHost(parsed.subArgs[0])
	if err != nil {
		return fail(2, "%v", err)
	}
	switch parsed.command {
	case "capture-memory":
		return runMemoryHookCapture(host, parsed, stdin, stderr, env)
	case "install-hook":
		result, code, err := installMemoryHook(host, strings.TrimSpace(parsed.subArgs[1]), parsed, env)
		if err != nil {
			return fail(code, "%s", err)
		}
		writeMemoryHookSetupResult(stdout, parsed.outputJSON, result)
		return 0
	default:
		result, err := uninstallMemoryHook(host, env)
		if err != nil {
			return fail(1, "%s", err)
		}
		writeMemoryHookSetupResult(stdout, parsed.outputJSON, result)
		return 0
	}
}

func printMemoryHookUsage(w io.Writer) {
	fmt.Fprintln(w, `Usage:
  ragflow-cli [-f rf.yml] install-hook <host> <memory_id>
  ragflow-cli uninstall-hook <host>

Hosts: codex, dsh, workbuddy.
Install uses only api_key from the selected rf.yml and requires write access to the Memory.`)
}

func writeMemoryHookSetupResult(w io.Writer, asJSON bool, result *memoryHookSetupResult) {
	if asJSON {
		encoded, _ := json.Marshal(result)
		fmt.Fprintln(w, string(encoded))
		return
	}
	fmt.Fprintf(w, "RAGFlow Memory Hook: %s\n  host: %s\n", result.Action, result.Host)
	if result.MemoryID != "" {
		fmt.Fprintf(w, "  memory: %s\n", result.MemoryID)
	}
	if result.Server != "" {
		fmt.Fprintf(w, "  server: %s (plain HTTP; use a trusted connection)\n", result.Server)
	}
	if result.UserID != "" {
		fmt.Fprintf(w, "  user: %s\n", result.UserID)
	}
	if result.HostConfigPath != "" {
		fmt.Fprintf(w, "  host config: %s (configured=%t)\n", result.HostConfigPath, result.HostConfigured)
	}
	if result.TrustStatus == "pending_trust" {
		fmt.Fprintln(w, "  trust: pending_trust (review and approve the Stop hook in Codex, e.g. via its hook review or /hooks; restart Codex if needed)")
	} else if result.TrustStatus != "" {
		fmt.Fprintf(w, "  trust: %s\n", result.TrustStatus)
	}
	if result.PluginDir != "" {
		fmt.Fprintf(w, "  dsh plugin: %s\n  dsh patch: %s\n", result.PluginDir, result.PatchPath)
	}
	if result.Scope != "" {
		fmt.Fprintf(w, "  scope: %s\n", result.Scope)
	}
}

func memoryHookRecordPath(host string, env memoryHookEnv) (string, error) {
	dir, err := env.userConfigDir()
	if err != nil || strings.TrimSpace(dir) == "" {
		return "", errors.New("cannot resolve user config directory")
	}
	return filepath.Join(dir, "ragflow", "memory-hooks", host+".json"), nil
}

func validMemoryHookRecord(r *memoryHookRecord, host string) bool {
	return r != nil && r.Version == memoryHookRecordVersion && r.Host == host && r.MemoryID != "" && r.UserID != "" &&
		r.CLIPath != "" && filepath.IsAbs(r.CLIPath) && r.ConfigPath != "" && filepath.IsAbs(r.ConfigPath)
}

// readMemoryHookRecord returns (nil, nil) when no record exists for the host.
func readMemoryHookRecord(host string, env memoryHookEnv) (*memoryHookRecord, error) {
	p, err := memoryHookRecordPath(host, env)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(p)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var r memoryHookRecord
	if json.Unmarshal(b, &r) != nil || !validMemoryHookRecord(&r, host) {
		return nil, errors.New("invalid memory hook installation record")
	}
	return &r, nil
}

func loadMemoryHookAPIConfig(configPath string) (*APIModeConfig, string, error) {
	if !filepath.IsAbs(configPath) {
		return nil, "", errors.New("config path must be absolute")
	}
	st, err := os.Stat(configPath)
	if err != nil || !st.Mode().IsRegular() {
		return nil, "", errors.New("rf.yml is not readable as a regular file at the installed path")
	}
	cfg, err := ReadAPIServerConfig(&APIServerConfig{}, configPath)
	if err != nil {
		return nil, "", errors.New("failed to read rf.yml")
	}
	sc := cfg.APIServerMap[DefaultAPIServer]
	if sc == nil || sc.APIKey == nil || strings.TrimSpace(*sc.APIKey) == "" {
		return nil, "", errors.New("rf.yml must set api_key; memory hooks never log in with username/password")
	}
	return cfg, *sc.APIKey, nil
}

func apiServerKey(cfg *APIModeConfig) string {
	sc := cfg.APIServerMap[DefaultAPIServer]
	return net.JoinHostPort(sc.IP, strconv.Itoa(sc.Port))
}

func apiKeyDigest(key string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(key)))
}

func newMemoryHookAPIClient(apiCfg *APIModeConfig, apiKey string, timeout time.Duration) *HTTPClient {
	sc := apiCfg.APIServerMap[DefaultAPIServer]
	hc := NewHTTPClient()
	hc.Host, hc.Port = sc.IP, sc.Port
	key := apiKey
	hc.APIKey, hc.LoginToken, hc.useAPIKey = &key, nil, true
	hc.ReadTimeout, hc.client.Timeout = timeout, timeout
	return hc
}

func getMemoryHookJSON(client *HTTPClient, timeout time.Duration, path string, out any) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp, err := client.RequestWithContext(ctx, 1, http.MethodGet, path, "api", nil, nil)
	if err != nil {
		return errors.New("server connection failed or timed out")
	}
	if resp == nil || resp.StatusCode < 200 || resp.StatusCode >= 300 || resp.Fail != 0 {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		return fmt.Errorf("server rejected request (HTTP %d)", status)
	}
	var envelope struct {
		Code int             `json:"code"`
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(resp.Body, &envelope) != nil || envelope.Code != 0 || json.Unmarshal(envelope.Data, out) != nil {
		return errors.New("invalid server response envelope or data")
	}
	return nil
}

func existingFileModeContent(path string) ([]byte, bool, error) {
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return b, true, nil
}

func installMemoryHook(host, memoryID string, parsed *memoryHookArgs, env memoryHookEnv) (*memoryHookSetupResult, int, error) {
	cwdConfig := parsed.configPath
	if !parsed.hasConfig {
		cwdConfig = "rf.yml"
	}
	absConfig, err := filepath.Abs(cwdConfig)
	if err != nil {
		return nil, 2, errors.New("cannot resolve rf.yml absolute path")
	}
	apiCfg, apiKey, err := loadMemoryHookAPIConfig(absConfig)
	if err != nil {
		return nil, 2, err
	}
	client := newMemoryHookAPIClient(apiCfg, apiKey, env.httpTimeout)

	var me struct {
		ID string `json:"id"`
	}
	if err := getMemoryHookJSON(client, env.httpTimeout, "/users/me", &me); err != nil {
		return nil, 1, err
	}
	userID := strings.TrimSpace(me.ID)
	if userID == "" {
		return nil, 1, errors.New("server did not return a user ID for this API key")
	}
	var memCfg struct {
		ID                 string `json:"id"`
		OperatorPermission *int32 `json:"operator_permission"`
	}
	if err := getMemoryHookJSON(client, env.httpTimeout, "/memories/"+url.PathEscape(memoryID)+"/config", &memCfg); err != nil {
		return nil, 1, err
	}
	if memCfg.ID != memoryID {
		return nil, 1, errors.New("memory config response ID does not match target memory_id")
	}
	if perm := memCfg.OperatorPermission; perm != nil && *perm&(permission.ResourcePermissionWrite|permission.ResourcePermissionManage|permission.ResourcePermissionOwner) == 0 {
		return nil, 1, errors.New("target memory is read-only for this user; write access is required")
	}

	exe, err := env.executable()
	if err != nil || strings.TrimSpace(exe) == "" {
		return nil, 2, errors.New("cannot resolve ragflow-cli executable path")
	}
	cliPath, err := filepath.Abs(exe)
	if err != nil {
		return nil, 2, errors.New("cannot resolve ragflow-cli executable absolute path")
	}
	recordPath, err := memoryHookRecordPath(host, env)
	if err != nil {
		return nil, 2, err
	}
	paths, err := resolveHookPaths(host, env)
	if err != nil {
		return nil, 2, err
	}
	prior, _ := readMemoryHookRecord(host, env) // an unreadable record owns nothing
	record := memoryHookRecord{
		Version: memoryHookRecordVersion, Host: host, MemoryID: memoryID, UserID: userID,
		CLIPath: cliPath, ConfigPath: absConfig, Server: apiServerKey(apiCfg), APIKeySHA256: apiKeyDigest(apiKey),
	}
	result := &memoryHookSetupResult{
		Action: "installed", Host: host, MemoryID: memoryID, UserID: userID,
		Server: record.Server, ConfigPath: absConfig, HostConfigured: true,
	}
	changes := []hookFileChange{}
	if host != "dsh" {
		existing, _, err := existingFileModeContent(paths.configFile)
		if err != nil {
			return nil, 1, errors.New("cannot read existing host hook configuration")
		}
		oldCmd := ""
		if prior != nil {
			oldCmd = buildMemoryHookCommand(prior.CLIPath, host)
		}
		newCmd := buildMemoryHookCommand(cliPath, host)
		updated, groupIndex, updateErr := updateHostHookJSON(existing, host, oldCmd, newCmd)
		if updateErr != nil {
			return nil, 1, errors.New("invalid existing host hook configuration; file left unchanged")
		}
		changes = append(changes, hookFileChange{path: paths.configFile, data: updated})
		result.HostConfigPath = paths.configFile
		if host == "codex" {
			result.TrustStatus = codexHookTrustStatus(paths.configFile, filepath.Join(paths.hostHome, "config.toml"), groupIndex, newCmd)
		}
	} else {
		existingPatch, _, err := existingFileModeContent(paths.patchFile)
		if err != nil {
			return nil, 1, errors.New("cannot read DSH cordis.patch.yml")
		}
		oldBlock := ""
		if prior != nil {
			oldBlock = renderDSHBlock(prior.CLIPath)
		}
		updatedPatch, patchErr := editDSHPatch(existingPatch, oldBlock, renderDSHBlock(cliPath))
		if patchErr != nil {
			return nil, 1, errors.New("refusing to edit DSH cordis.patch.yml: conflict, unmanaged block, broken markers, or invalid YAML")
		}
		var priorHashes map[string]string
		if prior != nil {
			priorHashes = prior.PluginSHA256
		}
		if _, err := checkStagedPluginDir(paths.pluginDir, priorHashes); err != nil {
			return nil, 1, errors.New("DSH plugin directory is not owned by this installation; files left unchanged")
		}
		files, hashes, err := stagedPluginFiles()
		if err != nil {
			return nil, 1, err
		}
		record.PluginSHA256 = hashes
		for _, name := range dshPluginFileNames {
			changes = append(changes, hookFileChange{path: filepath.Join(paths.pluginDir, name), data: files[name]})
		}
		changes = append(changes, hookFileChange{path: paths.patchFile, data: updatedPatch})
		result.PluginDir, result.PatchPath = paths.pluginDir, paths.patchFile
		result.Scope = "all Profiles under DSH home " + paths.dshHome + " (restart running DSH processes to apply)"
	}
	recordData, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return nil, 1, err
	}
	changes = append(changes, hookFileChange{path: recordPath, data: append(recordData, '\n')})
	if err := applyHookChanges(changes); err != nil {
		return nil, 1, errors.New("failed to save memory hook installation; changes rolled back")
	}
	return result, 0, nil
}

func uninstallMemoryHook(host string, env memoryHookEnv) (*memoryHookSetupResult, error) {
	record, err := readMemoryHookRecord(host, env)
	if err != nil {
		return nil, errors.New("cannot verify installation ownership from record; nothing removed")
	}
	result := &memoryHookSetupResult{Action: "uninstalled", Host: host, HostConfigured: record != nil}
	if record == nil {
		return result, nil // no install record: never guess or delete unmanaged files
	}
	paths, err := resolveHookPaths(host, env)
	if err != nil {
		return nil, errors.New("cannot resolve host paths")
	}
	recordPath, _ := memoryHookRecordPath(host, env)
	changes := []hookFileChange{{path: recordPath, remove: true}}
	if host != "dsh" {
		existing, exists, err := existingFileModeContent(paths.configFile)
		if err != nil {
			return nil, errors.New("cannot read existing host hook configuration")
		}
		if exists {
			updated, _, updateErr := updateHostHookJSON(existing, host, buildMemoryHookCommand(record.CLIPath, host), "")
			if updateErr != nil {
				return nil, errors.New("invalid existing host hook configuration; file left unchanged")
			}
			changes = append(changes, hookFileChange{path: paths.configFile, data: updated})
		}
		result.HostConfigPath = paths.configFile
	} else {
		existingPatch, exists, err := existingFileModeContent(paths.patchFile)
		if err != nil {
			return nil, errors.New("cannot read DSH cordis.patch.yml")
		}
		var updatedPatch []byte
		if exists {
			updatedPatch, err = editDSHPatch(existingPatch, renderDSHBlock(record.CLIPath), "")
			if err != nil {
				return nil, errors.New("refusing to edit unmanaged or invalid DSH cordis.patch.yml; file left unchanged")
			}
		}
		hasStaged, err := checkStagedPluginDir(paths.pluginDir, record.PluginSHA256)
		if err != nil {
			return nil, errors.New("DSH plugin directory is not owned or was modified; nothing removed")
		}
		if exists {
			changes = append(changes, hookFileChange{path: paths.patchFile, data: updatedPatch})
		}
		if hasStaged {
			for _, name := range dshPluginFileNames {
				changes = append(changes, hookFileChange{path: filepath.Join(paths.pluginDir, name), remove: true})
			}
		}
		result.PluginDir, result.PatchPath = paths.pluginDir, paths.patchFile
	}
	if err := applyHookChanges(changes); err != nil {
		return nil, errors.New("failed to uninstall memory hook; changes rolled back")
	}
	if host == "dsh" {
		_ = os.Remove(paths.pluginDir) // removes only when empty; foreign files stay
	}
	return result, nil
}

func readStdinBounded(stdin io.Reader, timeout time.Duration) ([]byte, bool) {
	ch := make(chan []byte, 1)
	go func() {
		b, err := io.ReadAll(io.LimitReader(stdin, memoryHookMaxStdinBytes+1))
		if err != nil {
			b = nil
		}
		ch <- b
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case b := <-ch:
		return b, true
	case <-timer.C:
		if closer, ok := stdin.(io.Closer); ok {
			_ = closer.Close()
		}
		return nil, false
	}
}

func runMemoryHookCapture(host string, parsed *memoryHookArgs, stdin io.Reader, stderr io.Writer, env memoryHookEnv) int {
	record, err := readMemoryHookRecord(host, env)
	if err != nil || record == nil {
		fmt.Fprintf(stderr, "Error: memory hook is not installed or record invalid for %s\n", host)
		return 0
	}
	if parsed.hasConfig {
		absGiven, absErr := filepath.Abs(parsed.configPath)
		if absErr != nil || filepath.Clean(absGiven) != filepath.Clean(record.ConfigPath) {
			fmt.Fprintln(stderr, "Error: --config does not match the installed rf.yml path")
			return 2
		}
	}
	raw, ok := readStdinBounded(stdin, env.stdinTimeout)
	if !ok || len(bytes.TrimSpace(raw)) == 0 || len(raw) > memoryHookMaxStdinBytes || !json.Valid(raw) {
		fmt.Fprintf(stderr, "Error: invalid memory hook input for %s\n", host)
		return 0
	}
	apiCfg, apiKey, err := loadMemoryHookAPIConfig(record.ConfigPath)
	if err != nil || apiServerKey(apiCfg) != record.Server || apiKeyDigest(apiKey) != record.APIKeySHA256 {
		fmt.Fprintln(stderr, "Error: rf.yml missing, lacks api_key, or server/key changed; run install-hook again")
		return 0
	}
	hc := newMemoryHookAPIClient(apiCfg, apiKey, env.httpTimeout)
	c := &CLI{
		Config: &CommandLineConfig{CLIMode: CommandMode, APIClientConfig: apiCfg},
		APIServerClientMap: map[string]*HTTPClient{
			DefaultAPIServer: hc,
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), env.httpTimeout)
	defer cancel()
	if err := c.ReportMemoryTurn(ctx, host, record.MemoryID, record.UserID, raw); err != nil {
		msg := err.Error()
		switch {
		case errors.Is(err, context.DeadlineExceeded) || strings.Contains(msg, "timeout"):
			fmt.Fprintln(stderr, "Error: memory hook request timed out")
		case strings.Contains(msg, "HTTP 401"):
			fmt.Fprintln(stderr, "Error: memory hook authentication failed (HTTP 401)")
		case strings.Contains(msg, "HTTP 409"):
			fmt.Fprintln(stderr, "Error: memory hook conflict (HTTP 409)")
		default:
			fmt.Fprintln(stderr, "Error: memory hook rejected the turn")
		}
	}
	return 0
}
