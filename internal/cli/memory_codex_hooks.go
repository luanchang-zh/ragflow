package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var codexManagedHookEvents = []string{
	"SessionStart",
	"UserPromptSubmit",
	"PreToolUse",
	"PostToolUse",
	"Stop",
	"Interrupt",
	"SessionEnd",
	"PreCompact",
	"PostCompact",
	"SubagentStart",
	"SubagentStop",
}

func codexHookEventUsesMatcher(event string) bool {
	return event == "PreToolUse" || event == "PostToolUse"
}

func resolveCodexHooksPath(env MemoryCLIEnv) (string, error) {
	if codexHome, ok := env.LookupEnv("CODEX_HOME"); ok && strings.TrimSpace(codexHome) != "" {
		return filepath.Join(strings.TrimSpace(codexHome), "hooks.json"), nil
	}
	home, err := memoryCLIHomeDir(env)
	if err != nil || strings.TrimSpace(home) == "" {
		return "", fmt.Errorf("cannot resolve user home directory for Codex hooks.json: %w", err)
	}
	return filepath.Join(home, ".codex", "hooks.json"), nil
}

func buildCodexHookCommand(cliBinPath, host, configPath string) string {
	// Never embed API keys or secrets into hooks.json!
	if host == "" {
		host = "codex"
	}
	cmd := quoteShellArgForHook(cliBinPath) + " memory hook --host " + host
	if strings.TrimSpace(configPath) != "" {
		cmd += " --config " + quoteShellArgForHook(configPath)
	}
	return cmd
}

func quoteShellArgForHook(arg string) string {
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
	return "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
}

func isManagedRagflowMemoryHookCommand(cmd string) bool {
	return strings.Contains(cmd, "memory hook") && (strings.Contains(cmd, "ragflow-cli") || strings.Contains(cmd, "ragflow_cli"))
}

// installCodexUserHooks merges ragflow-cli memory hook entries into the user's
// Codex hooks.json, preserving all unrelated top-level fields and hook entries
// without duplicating entries on repeat runs or bypassing Codex hook trust.
func installCodexUserHooks(hooksPath, cliBinPath, host, configPath string) (bool, error) {
	if strings.TrimSpace(hooksPath) == "" {
		return false, fmt.Errorf("hooks.json path is empty")
	}
	if strings.TrimSpace(cliBinPath) == "" {
		return false, fmt.Errorf("ragflow-cli binary path is required")
	}
	root := map[string]any{}
	var origBytes []byte
	if data, err := os.ReadFile(hooksPath); err == nil {
		origBytes = data
		if len(strings.TrimSpace(string(data))) > 0 {
			if err := json.Unmarshal(data, &root); err != nil {
				return false, fmt.Errorf("failed to parse existing %s: %w", hooksPath, err)
			}
		}
	} else if !os.IsNotExist(err) {
		return false, err
	}

	hooksMap, ok := root["hooks"].(map[string]any)
	if !ok || hooksMap == nil {
		hooksMap = map[string]any{}
	}

	desiredCmd := buildCodexHookCommand(cliBinPath, host, configPath)
	for _, ev := range codexManagedHookEvents {
		existingGroups := asAnySlice(hooksMap[ev])
		cleaned := removeManagedHookFromGroups(existingGroups)
		newGroup := map[string]any{
			"hooks": []any{
				map[string]any{
					"type":    "command",
					"command": desiredCmd,
					"timeout": 5,
				},
			},
		}
		if codexHookEventUsesMatcher(ev) {
			newGroup["matcher"] = ".*"
		}
		cleaned = append(cleaned, newGroup)
		hooksMap[ev] = cleaned
	}
	root["hooks"] = hooksMap

	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return false, err
	}
	encoded = append(encoded, '\n')
	if string(origBytes) == string(encoded) {
		return false, nil
	}
	dir := filepath.Dir(hooksPath)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return false, err
	}
	if err := atomicWritePrivateFile(dir, hooksPath, encoded); err != nil {
		return false, err
	}
	return true, nil
}

// uninstallCodexUserHooks removes ONLY ragflow-cli managed memory hook entries
// from the user's Codex hooks.json, leaving all unrelated entries intact.
func uninstallCodexUserHooks(hooksPath string) (bool, error) {
	data, err := os.ReadFile(hooksPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return false, nil
	}
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		return false, fmt.Errorf("failed to parse %s: %w", hooksPath, err)
	}
	hooksMap, ok := root["hooks"].(map[string]any)
	if !ok || hooksMap == nil {
		return false, nil
	}
	changed := false
	for ev, raw := range hooksMap {
		groups := asAnySlice(raw)
		cleaned := removeManagedHookFromGroups(groups)
		if len(cleaned) != len(groups) || !jsonDeepEqual(groups, cleaned) {
			changed = true
		}
		if len(cleaned) == 0 {
			delete(hooksMap, ev)
		} else {
			hooksMap[ev] = cleaned
		}
	}
	if !changed {
		return false, nil
	}
	root["hooks"] = hooksMap
	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return false, err
	}
	encoded = append(encoded, '\n')
	return true, atomicWritePrivateFile(filepath.Dir(hooksPath), hooksPath, encoded)
}

type codexHooksInspectResult struct {
	Path             string   `json:"path"`
	Configured       bool     `json:"configured"`
	ConfiguredEvents []string `json:"configured_events,omitempty"`
	Error            string   `json:"error,omitempty"`
}

func inspectCodexUserHooks(hooksPath string) codexHooksInspectResult {
	res := codexHooksInspectResult{Path: hooksPath}
	data, err := os.ReadFile(hooksPath)
	if err != nil {
		if !os.IsNotExist(err) {
			res.Error = redactDiagnostic(err.Error())
		}
		return res
	}
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		res.Error = redactDiagnostic(err.Error())
		return res
	}
	hooksMap, ok := root["hooks"].(map[string]any)
	if !ok {
		return res
	}
	for _, ev := range codexManagedHookEvents {
		groups := asAnySlice(hooksMap[ev])
		if groupsContainManagedHook(groups) {
			res.ConfiguredEvents = append(res.ConfiguredEvents, ev)
		}
	}
	res.Configured = len(res.ConfiguredEvents) > 0
	return res
}

func removeManagedHookFromGroups(groups []any) []any {
	out := make([]any, 0, len(groups))
	for _, g := range groups {
		obj, ok := g.(map[string]any)
		if !ok {
			out = append(out, g)
			continue
		}
		// Handle both standard nested group {"hooks": [{"command": ...}]} and direct entry.
		if innerRaw, hasInner := obj["hooks"]; hasInner {
			inner := asAnySlice(innerRaw)
			var keptInner []any
			for _, h := range inner {
				hm, ok := h.(map[string]any)
				if ok && isManagedRagflowMemoryHookCommand(firstStringField(hm, "command")) {
					continue
				}
				keptInner = append(keptInner, h)
			}
			if len(keptInner) == 0 {
				continue
			}
			copied := make(map[string]any, len(obj))
			for k, v := range obj {
				copied[k] = v
			}
			copied["hooks"] = keptInner
			out = append(out, copied)
			continue
		}
		if isManagedRagflowMemoryHookCommand(firstStringField(obj, "command")) {
			continue
		}
		out = append(out, obj)
	}
	return out
}

func groupsContainManagedHook(groups []any) bool {
	for _, g := range groups {
		obj, ok := g.(map[string]any)
		if !ok {
			continue
		}
		if innerRaw, hasInner := obj["hooks"]; hasInner {
			for _, h := range asAnySlice(innerRaw) {
				if hm, ok := h.(map[string]any); ok && isManagedRagflowMemoryHookCommand(firstStringField(hm, "command")) {
					return true
				}
			}
		} else if isManagedRagflowMemoryHookCommand(firstStringField(obj, "command")) {
			return true
		}
	}
	return false
}

func asAnySlice(v any) []any {
	if s, ok := v.([]any); ok {
		return s
	}
	return nil
}

func jsonDeepEqual(a, b any) bool {
	aj, _ := json.Marshal(a)
	bj, _ := json.Marshal(b)
	return string(aj) == string(bj)
}
