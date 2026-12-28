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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	memorypkg "ragflow/internal/memory"
)

func quoteAgentShellArg(arg string) string {
	if arg == "" {
		return `""`
	}
	safe := true
	for _, r := range arg {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '/' || r == '.' || r == '_' || r == '-' || r == ':') {
			safe = false
			break
		}
	}
	if safe {
		return arg
	}
	if runtime.GOOS == "windows" {
		return `"` + strings.ReplaceAll(arg, `"`, `\"`) + `"`
	}
	return "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
}

func buildAgentHookCommand(cliPath, host, configPath string) string {
	cmd := quoteAgentShellArg(cliPath) + " capture-memory " + host
	if strings.TrimSpace(configPath) != "" {
		cmd += " --config " + quoteAgentShellArg(configPath)
	}
	return cmd
}

// Only remove registrations owned by this host and configuration. Older
// installations used the same config argument with a different command.
func isManagedAgentHookCommand(cmd, host, configPath string) bool {
	prefix, ok := strings.CutSuffix(cmd, " --config "+quoteAgentShellArg(configPath))
	if !ok {
		return false
	}
	exe, ok := strings.CutSuffix(prefix, " capture-memory "+host)
	if !ok {
		exe, ok = strings.CutSuffix(prefix, " memory hook --host "+host)
	}
	if !ok {
		return false
	}
	args := parseFilesystemArgs(exe)
	if len(args) != 1 {
		return false
	}
	base := strings.TrimSuffix(strings.ToLower(filepath.Base(args[0])), ".exe")
	return base == "ragflow-cli" || base == "ragflow-desktop-cli"
}

func hookConfigPath(env MemoryCLIEnv, host string) (string, error) {
	if host == memorypkg.HostCodex {
		return resolveCodexHooksPath(env)
	}
	return resolveWorkBuddySettingsPath(env)
}

func resolveCodexHooksPath(env MemoryCLIEnv) (string, error) {
	if codexHome, ok := env.lookupEnv("CODEX_HOME"); ok && strings.TrimSpace(codexHome) != "" {
		return filepath.Join(filepath.Clean(codexHome), "hooks.json"), nil
	}
	home, err := env.homeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return "", fmt.Errorf("cannot resolve home directory for Codex hooks.json: %w", err)
	}
	return filepath.Join(home, ".codex", "hooks.json"), nil
}

func resolveWorkBuddySettingsPath(env MemoryCLIEnv) (string, error) {
	if wbHome, ok := env.lookupEnv("WORKBUDDY_HOME"); ok && strings.TrimSpace(wbHome) != "" {
		return filepath.Join(filepath.Clean(wbHome), "settings.json"), nil
	}
	home, err := env.homeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return "", fmt.Errorf("cannot resolve home directory for WorkBuddy settings.json: %w", err)
	}
	return filepath.Join(home, ".workbuddy", "settings.json"), nil
}

// Each host file is replaced atomically. Undo completed writes if a later
// plugin file or the trusted binding cannot be saved.
type hookInstall struct {
	undo []func() error
}

func (i *hookInstall) write(path string, data []byte) error {
	before, err := os.ReadFile(path)
	missing := os.IsNotExist(err)
	if err != nil && !missing {
		return err
	}
	if !missing && bytes.Equal(before, data) {
		return nil
	}
	if err := memorypkg.WritePrivateFile(path, data); err != nil {
		return err
	}
	i.undo = append(i.undo, func() error {
		if missing {
			return os.Remove(path)
		}
		return memorypkg.WritePrivateFile(path, before)
	})
	return nil
}

func (i *hookInstall) rollback() error {
	var err error
	for n := len(i.undo) - 1; n >= 0; n-- {
		err = errors.Join(err, i.undo[n]())
	}
	return err
}

func removeManagedHooks(groups []any, host, configPath string) ([]any, bool) {
	kept := groups[:0]
	changed := false
	for _, item := range groups {
		group, _ := item.(map[string]any)
		if inner, ok := group["hooks"].([]any); ok {
			if remaining, removed := removeManagedHooks(inner, host, configPath); removed {
				changed = true
				if len(remaining) == 0 {
					continue
				}
				group["hooks"] = remaining
			}
		} else if cmd, ok := group["command"].(string); ok && isManagedAgentHookCommand(cmd, host, configPath) {
			changed = true
			continue
		}
		kept = append(kept, item)
	}
	return kept, changed
}

// updateAgentHooks changes only this registration, preserving other host settings.
func updateAgentHooks(path, host, configPath, cliPath string, install *hookInstall) error {
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	root := map[string]any{}
	if len(bytes.TrimSpace(data)) != 0 {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(&root); err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
		if err := dec.Decode(new(any)); err != io.EOF {
			return fmt.Errorf("unexpected content after hook configuration in %s", path)
		}
	}
	hooks, ok := root["hooks"].(map[string]any)
	if root == nil || (!ok && root["hooks"] != nil) {
		return fmt.Errorf("invalid hook configuration in %s", path)
	}
	if hooks == nil {
		hooks = map[string]any{}
	}
	changed := false
	for event, raw := range hooks {
		groups, _ := raw.([]any)
		if kept, removed := removeManagedHooks(groups, host, configPath); removed {
			changed = true
			if len(kept) == 0 {
				delete(hooks, event)
			} else {
				hooks[event] = kept
			}
		}
	}
	if install != nil {
		desired := buildAgentHookCommand(cliPath, host, configPath)
		for _, event := range memorypkg.HostCapabilitiesFor(host).NativeEvents {
			existing, ok := hooks[event].([]any)
			if !ok && hooks[event] != nil {
				return fmt.Errorf("invalid %s hooks in %s", event, path)
			}
			group := map[string]any{"hooks": []any{map[string]any{"type": "command", "command": desired, "timeout": 5}}}
			hooks[event] = append(existing, group)
		}
	} else if !changed {
		return nil
	}
	root["hooks"] = hooks
	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if install != nil {
		return install.write(path, encoded)
	}
	return memorypkg.WritePrivateFile(path, encoded)
}

// DSH native plugin installation stages the bundled plugin into the private
// agent-memory config dir and writes a cordis patch entry. The user's real DSH
// profile is never edited automatically.
func resolveDSHPluginSource(env MemoryCLIEnv) (string, error) {
	if v, ok := env.lookupEnv("RAGFLOW_DSH_PLUGIN_SOURCE"); ok && strings.TrimSpace(v) != "" {
		return filepath.Clean(v), nil
	}
	if exe, err := env.executable(); err == nil && exe != "" {
		candidate := filepath.Join(filepath.Dir(exe), "..", "plugins", "dsh-ragflow-memory")
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return filepath.Clean(candidate), nil
		}
	}
	if wd := env.getwd(); wd != "" {
		candidate := filepath.Join(wd, "plugins", "dsh-ragflow-memory")
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return filepath.Clean(candidate), nil
		}
	}
	return "", errors.New("DSH plugin source not found; set RAGFLOW_DSH_PLUGIN_SOURCE or run from the repository root")
}

func resolveDSHPluginTargetDir(configPath string, env MemoryCLIEnv) string {
	if v, ok := env.lookupEnv("RAGFLOW_DSH_PLUGIN_DIR"); ok && strings.TrimSpace(v) != "" {
		return filepath.Clean(v)
	}
	return filepath.Join(filepath.Dir(configPath), "dsh-plugin")
}

var dshPluginFiles = []string{"package.json", "index.js", "adapter.js"}

func checkDSHPatch(path, configPath string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.HasPrefix(data, []byte("# RAGFlow Agent Memory native DSH plugin.")) || !strings.Contains(string(data), "\n        configPath: "+yamlSingleQuote(configPath)+"\n") {
		return fmt.Errorf("DSH patch %s is not managed by this configuration", path)
	}
	return nil
}

func (i *hookInstall) installDSHPlugin(sourceDir, targetDir, cliPath, configPath string) error {
	patchPath := filepath.Join(targetDir, "ragflow-memory.patch.yml")
	if err := checkDSHPatch(patchPath, configPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	if info, err := os.Stat(sourceDir); err != nil || !info.IsDir() {
		return fmt.Errorf("DSH plugin source directory %s is unavailable", sourceDir)
	}
	if err := memorypkg.EnsurePrivateDir(targetDir); err != nil {
		return err
	}
	pluginDir := filepath.Join(targetDir, "ragflow-memory")
	if err := memorypkg.EnsurePrivateDir(pluginDir); err != nil {
		return err
	}
	for _, name := range dshPluginFiles {
		data, err := os.ReadFile(filepath.Join(sourceDir, name))
		if err != nil {
			return fmt.Errorf("read DSH plugin %s: %w", name, err)
		}
		if err := i.write(filepath.Join(pluginDir, name), data); err != nil {
			return err
		}
	}
	entryPath := filepath.ToSlash(filepath.Join(pluginDir, "index.js"))
	patch := fmt.Sprintf(`# RAGFlow Agent Memory native DSH plugin.
# Pass this file with dsh --patch, or merge its single insert entry into
# $DSH_HOME/profiles/<profile>/cordis.patch.yml. The real DSH profile is not edited.
- insert:
    - id: ragflow-memory
      name: %s
      config:
        cliPath: %s
        configPath: %s
`, yamlSingleQuote(entryPath), yamlSingleQuote(cliPath), yamlSingleQuote(configPath))
	return i.write(patchPath, []byte(patch))
}

func yamlSingleQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func uninstallDSHPlugin(targetDir, configPath string) error {
	patch := filepath.Join(targetDir, "ragflow-memory.patch.yml")
	if err := checkDSHPatch(patch, configPath); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	pluginDir := filepath.Join(targetDir, "ragflow-memory")
	if info, err := os.Lstat(pluginDir); err == nil && !info.IsDir() {
		return fmt.Errorf("invalid DSH plugin directory: %s", pluginDir)
	}
	for _, name := range dshPluginFiles {
		if err := os.Remove(filepath.Join(pluginDir, name)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return os.Remove(patch)
}
