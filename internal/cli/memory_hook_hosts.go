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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"

	dshmemory "ragflow/plugins/dsh-ragflow-memory"
)

const (
	memoryHookCodexTimeoutSec   = 15
	memoryHookWorkBuddyTimeoutM = 15000
	dshHookPatchStart           = "# ragflow-memory plugin:start"
	dshHookPatchEnd             = "# ragflow-memory plugin:end"
	dshHookPluginName           = "ragflow-memory"
)

var (
	dshPluginFileNames = []string{"package.json", "index.js"}
	reDSHBareEmptyList = regexp.MustCompile(`(?m)^\[\][ \t]*\r?$`)
)

type hookHostPaths struct {
	configFile string
	hostHome   string
	patchFile  string
	pluginDir  string
	dshHome    string
}

func resolveHookPaths(host string, env memoryHookEnv) (hookHostPaths, error) {
	dir := func(key, fallback string) (string, error) {
		if v := strings.TrimSpace(env.lookupEnv(key)); v != "" {
			return filepath.Clean(v), nil
		}
		home, err := env.homeDir()
		if err != nil || strings.TrimSpace(home) == "" {
			return "", errors.New("cannot resolve home directory")
		}
		return filepath.Join(home, fallback), nil
	}
	switch host {
	case "codex":
		home, err := dir("CODEX_HOME", ".codex")
		return hookHostPaths{hostHome: home, configFile: filepath.Join(home, "hooks.json")}, err
	case "workbuddy":
		wbDir, err := dir("WORKBUDDY_CONFIG_DIR", ".workbuddy")
		return hookHostPaths{configFile: filepath.Join(wbDir, "settings.json")}, err
	case "dsh":
		dshHome, err := dir("DSH_HOME", ".dsh")
		return hookHostPaths{
			dshHome: dshHome, patchFile: filepath.Join(dshHome, "cordis.patch.yml"),
			pluginDir: filepath.Join(dshHome, "profiles", "node_modules", dshHookPluginName),
		}, err
	default:
		return hookHostPaths{}, errors.New("unsupported memory hook host")
	}
}

func quoteHookShellArg(arg string) string {
	if runtime.GOOS == "windows" {
		return `"` + strings.ReplaceAll(arg, `"`, `\"`) + `"`
	}
	for _, r := range arg {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("/._-:", r)) {
			return "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
		}
	}
	if arg != "" {
		return arg
	}
	return `''`
}

func buildMemoryHookCommand(cliPath, host string) string {
	return quoteHookShellArg(cliPath) + " capture-memory " + quoteHookShellArg(host)
}

func writeFileAtomicHook(path string, data []byte, mode fs.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".ragflow-hook-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(mode); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

type hookFileChange struct {
	path   string
	data   []byte
	remove bool
}

func applyHookChanges(changes []hookFileChange) error {
	var undo []func() error
	rollback := func(err error) error {
		for i := len(undo) - 1; i >= 0; i-- {
			err = errors.Join(err, undo[i]())
		}
		return err
	}
	for _, ch := range changes {
		before, err := os.ReadFile(ch.path)
		missing := os.IsNotExist(err)
		if err != nil && !missing {
			return rollback(err)
		}
		mode := fs.FileMode(0600)
		if !missing {
			if st, statErr := os.Stat(ch.path); statErr == nil {
				mode = st.Mode().Perm()
			}
		}
		if ch.remove {
			if missing {
				continue
			}
			if err := os.Remove(ch.path); err != nil {
				return rollback(err)
			}
			undo = append(undo, func() error { return writeFileAtomicHook(ch.path, before, mode) })
			continue
		}
		if !missing && bytes.Equal(before, ch.data) {
			continue
		}
		if err := writeFileAtomicHook(ch.path, ch.data, mode); err != nil {
			return rollback(err)
		}
		undo = append(undo, func() error {
			if missing {
				if err := os.Remove(ch.path); err != nil && !os.IsNotExist(err) {
					return err
				}
				return nil
			}
			return writeFileAtomicHook(ch.path, before, mode)
		})
	}
	return nil
}

func decodeJSONObject(data []byte) (map[string]any, error) {
	root := map[string]any{}
	if len(bytes.TrimSpace(data)) == 0 {
		return root, nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return nil, err
	}
	if err := dec.Decode(new(any)); err != io.EOF || root == nil {
		return nil, errors.New("expected one JSON object")
	}
	return root, nil
}

// updateHostHookJSON only removes entries whose command string equals oldCommand
// verbatim. It never parses shell text or matches executable names.
func updateHostHookJSON(data []byte, host, oldCommand, newCommand string) ([]byte, int, error) {
	root, err := decodeJSONObject(data)
	if err != nil {
		return nil, -1, err
	}
	hooks := map[string]any{}
	if raw := root["hooks"]; raw != nil {
		var ok bool
		if hooks, ok = raw.(map[string]any); !ok {
			return nil, -1, errors.New("host hooks field must be an object")
		}
	}
	groups := []any{}
	if raw := hooks["Stop"]; raw != nil {
		var ok bool
		if groups, ok = raw.([]any); !ok {
			return nil, -1, errors.New("host Stop hooks must be an array")
		}
	}
	kept := make([]any, 0, len(groups)+1)
	removed := false
	for _, item := range groups {
		group, ok := item.(map[string]any)
		if !ok {
			return nil, -1, errors.New("host Stop hook group must be an object")
		}
		rawHooks, hasHooks := group["hooks"]
		if !hasHooks {
			kept = append(kept, group)
			continue
		}
		inner, ok := rawHooks.([]any)
		if !ok {
			return nil, -1, errors.New("host Stop group hooks must be an array")
		}
		remaining := make([]any, 0, len(inner))
		for _, h := range inner {
			if hm, ok := h.(map[string]any); ok && oldCommand != "" {
				if cmd, ok := hm["command"].(string); ok && cmd == oldCommand {
					removed = true
					continue
				}
			}
			remaining = append(remaining, h)
		}
		if len(remaining) == 0 && len(inner) > 0 {
			continue
		}
		group["hooks"] = remaining
		kept = append(kept, group)
	}
	groupIndex := -1
	if newCommand != "" {
		groupIndex = len(kept)
		timeout := memoryHookCodexTimeoutSec
		if host == "workbuddy" {
			timeout = memoryHookWorkBuddyTimeoutM
		}
		kept = append(kept, map[string]any{
			"hooks": []any{map[string]any{
				"type":    "command",
				"command": newCommand,
				"timeout": timeout,
			}},
		})
	} else if !removed {
		return data, -1, nil
	}
	hooks["Stop"] = kept
	root["hooks"] = hooks
	encoded, err := json.MarshalIndent(root, "", "  ")
	return append(encoded, '\n'), groupIndex, err
}

func codexHookTrustHash(command string, timeoutSec int) string {
	identity := map[string]any{
		"event_name": "stop",
		"hooks": []any{map[string]any{
			"async": false, "command": command, "timeout": timeoutSec, "type": "command",
		}},
	}
	b, _ := json.Marshal(identity)
	return fmt.Sprintf("sha256:%x", sha256.Sum256(b))
}

func codexHookTrustStatus(hooksPath, configTomlPath string, groupIndex int, command string) string {
	if groupIndex < 0 {
		return "pending_trust"
	}
	raw, err := os.ReadFile(configTomlPath)
	if err != nil {
		return "pending_trust"
	}
	var doc struct {
		Hooks struct {
			State map[string]struct {
				TrustedHash string `toml:"trusted_hash"`
				Enabled     *bool  `toml:"enabled"`
			} `toml:"state"`
		} `toml:"hooks"`
	}
	if toml.Unmarshal(raw, &doc) != nil {
		return "pending_trust"
	}
	key := hooksPath + ":stop:" + strconv.Itoa(groupIndex) + ":0"
	entry, ok := doc.Hooks.State[key]
	if !ok || entry.TrustedHash != codexHookTrustHash(command, memoryHookCodexTimeoutSec) {
		return "pending_trust"
	}
	if entry.Enabled != nil && !*entry.Enabled {
		return "disabled"
	}
	return "trusted"
}

func yamlSequenceRoot(data []byte) (*yaml.Node, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("invalid DSH patch YAML: %w", err)
	}
	if len(doc.Content) == 0 {
		return &yaml.Node{Kind: yaml.SequenceNode}, nil
	}
	root := doc.Content[0]
	if root.Kind != yaml.SequenceNode {
		return nil, errors.New("DSH patch top level must be a YAML sequence")
	}
	return root, nil
}

func containsDSHPluginNode(n *yaml.Node) bool {
	if n == nil {
		return false
	}
	if n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			if (n.Content[i].Value == "id" || n.Content[i].Value == "name") && n.Content[i+1].Value == dshHookPluginName {
				return true
			}
		}
	}
	for _, c := range n.Content {
		if containsDSHPluginNode(c) {
			return true
		}
	}
	return false
}

func renderDSHBlock(cliPath string) string {
	return strings.Join([]string{
		dshHookPatchStart,
		"- insert:",
		"    - id: " + dshHookPluginName,
		"      name: '" + dshHookPluginName + "'",
		"      config:",
		"        cliPath: '" + strings.ReplaceAll(cliPath, "'", "''") + "'",
		dshHookPatchEnd,
	}, "\n")
}

func splitDSHMarkerBlocks(text string) (string, []string, error) {
	lines := strings.Split(text, "\n")
	kept := make([]string, 0, len(lines))
	var blocks []string
	var buf []string
	inBlock := false
	for _, line := range lines {
		switch strings.TrimSpace(line) {
		case dshHookPatchStart:
			if inBlock {
				return "", nil, errors.New("nested RAGFlow markers in DSH patch")
			}
			inBlock, buf = true, []string{line}
			continue
		case dshHookPatchEnd:
			if !inBlock {
				return "", nil, errors.New("unmatched RAGFlow end marker in DSH patch")
			}
			buf = append(buf, line)
			blocks = append(blocks, strings.TrimSpace(strings.Join(buf, "\n")))
			buf, inBlock = nil, false
			continue
		}
		if inBlock {
			buf = append(buf, line)
		} else {
			kept = append(kept, line)
		}
	}
	if inBlock {
		return "", nil, errors.New("unterminated RAGFlow marker block in DSH patch")
	}
	return strings.Join(kept, "\n"), blocks, nil
}

// editDSHPatch replaces or removes only blocks whose full text equals oldBlock.
func editDSHPatch(data []byte, oldBlock, newBlock string) ([]byte, error) {
	if len(bytes.TrimSpace(data)) > 0 {
		if _, err := yamlSequenceRoot(data); err != nil {
			return nil, err
		}
	}
	without, blocks, err := splitDSHMarkerBlocks(string(data))
	if err != nil {
		return nil, err
	}
	trimOld := strings.TrimSpace(oldBlock)
	for _, block := range blocks {
		if trimOld == "" || block != trimOld {
			return nil, errors.New("DSH patch marker block does not match this installation")
		}
	}
	outsideRoot, err := yamlSequenceRoot([]byte(without))
	if err != nil {
		return nil, err
	}
	if containsDSHPluginNode(outsideRoot) {
		return nil, errors.New("DSH patch already contains an unmanaged ragflow-memory plugin entry")
	}
	if newBlock != "" {
		base := strings.TrimRight(reDSHBareEmptyList.ReplaceAllString(without, ""), "\r\n\t ")
		if base != "" {
			base += "\n"
		}
		result := []byte(base + newBlock + "\n")
		_, err = yamlSequenceRoot(result)
		return result, err
	}
	if len(blocks) == 0 {
		return data, nil
	}
	cleaned := strings.TrimRight(reDSHBareEmptyList.ReplaceAllString(without, ""), "\r\n\t ")
	if len(outsideRoot.Content) == 0 {
		if cleaned == "" {
			cleaned = "[]\n"
		} else {
			cleaned += "\n[]\n"
		}
	} else {
		cleaned += "\n"
	}
	result := []byte(cleaned)
	_, err = yamlSequenceRoot(result)
	return result, err
}

// stagedPluginFiles returns the embedded plugin bytes and their SHA-256 map.
func stagedPluginFiles() (map[string][]byte, map[string]string, error) {
	files := make(map[string][]byte, len(dshPluginFileNames))
	hashes := make(map[string]string, len(dshPluginFileNames))
	for _, name := range dshPluginFileNames {
		b, err := dshmemory.Files.ReadFile(name)
		if err != nil {
			return nil, nil, err
		}
		files[name] = b
		hashes[name] = fmt.Sprintf("%x", sha256.Sum256(b))
	}
	return files, hashes, nil
}

// checkStagedPluginDir verifies that an existing plugin directory contains only
// files written by the referenced install record. An empty or absent directory
// reports owned=false without error. Non-managed or modified files return an error.
func checkStagedPluginDir(dir string, recordedHashes map[string]string) (bool, error) {
	st, err := os.Lstat(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return false, errors.New("DSH plugin path is not a regular directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	if len(entries) == 0 {
		return false, nil
	}
	if len(recordedHashes) == 0 {
		return false, errors.New("DSH plugin directory is not owned by an install record")
	}
	for _, name := range dshPluginFileNames {
		p := filepath.Join(dir, name)
		fst, statErr := os.Lstat(p)
		if statErr != nil || !fst.Mode().IsRegular() {
			return false, errors.New("DSH plugin staged file is missing or not a regular file")
		}
		b, readErr := os.ReadFile(p)
		if readErr != nil || recordedHashes[name] == "" || fmt.Sprintf("%x", sha256.Sum256(b)) != recordedHashes[name] {
			return false, errors.New("DSH plugin staged file is not owned or was modified")
		}
	}
	return true, nil
}
