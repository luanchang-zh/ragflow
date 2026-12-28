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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	memorypkg "ragflow/internal/memory"
	"ragflow/internal/permission"
)

type memorySetupResult struct {
	Action              string `json:"action"`
	ConfigPath          string `json:"config_path"`
	Host                string `json:"host"`
	ServerURL           string `json:"server_url,omitempty"`
	UserID              string `json:"user_id,omitempty"`
	MemoryID            string `json:"memory_id,omitempty"`
	Mode                string `json:"mode,omitempty"`
	CaptureEnabled      bool   `json:"capture_enabled"`
	RemindEnabled       bool   `json:"remind_enabled"`
	HostConfigPath      string `json:"host_config_path,omitempty"`
	HostConfigured      bool   `json:"host_configured"`
	DSHPluginDir        string `json:"dsh_plugin_dir,omitempty"`
	DSHPatchFile        string `json:"dsh_patch_file,omitempty"`
	BackgroundPreflight string `json:"background_preflight,omitempty"`
}

func runMemoryInstallHookCLI(host, memoryID, explicitConfigPath string, hasExplicitConfig bool, outputFormat string, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	configPath, err := resolveMemoryConfigPath(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(err.Error()))
		return 2
	}
	cfg, err := loadMemoryConfig(configPath)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(err.Error()))
		return 2
	}
	result := &memorySetupResult{ConfigPath: configPath, Host: host, MemoryID: memoryID, Mode: memorypkg.ModeReadCapture}
	existingTarget, _ := memoryTarget(cfg, host, env)
	discovery, discoveryErr := loadMemoryInstance(env)
	localMode := discoveryErr == nil
	var baseURL, authHeader, credential string
	if localMode {
		baseURL, authHeader, credential = discovery.Endpoint, memorypkg.DesktopControlHeader, discovery.ControlToken
	} else {
		baseURL = memoryBaseURL(cfg, env)
		if baseURL == "" {
			fmt.Fprintln(stderr, "Error: no RAGFlow server URL configured (start Desktop or set RAGFLOW_HOST / server_url in trusted config).")
			return 1
		}
		apiKey := memoryAPIKey(cfg, env)
		if apiKey == "" {
			fmt.Fprintln(stderr, "Error: API key is required to verify server connection and permissions (set RAGFLOW_API_KEY or api_key in trusted config).")
			return 2
		}
		authHeader, credential = "Authorization", "Bearer "+apiKey
	}
	var user struct {
		ID string `json:"id"`
	}
	var mem struct {
		ID                 string `json:"id"`
		Name               string `json:"name"`
		OperatorPermission *int32 `json:"operator_permission"`
	}
	get := func(path string, out any) error {
		return getHookResource(env, strings.TrimRight(baseURL, "/")+"/api/v1/"+path, authHeader, credential, out)
	}
	if err := get("users/me", &user); err != nil {
		fmt.Fprintln(stderr, "Error:", memorypkg.RedactDiagnostic(err.Error()))
		return 1
	}
	meID := strings.TrimSpace(user.ID)
	if meID == "" {
		fmt.Fprintln(stderr, "Error: failed to resolve authenticated user identity")
		return 1
	}
	if err := get("memories/"+url.PathEscape(memoryID)+"/config", &mem); err != nil {
		fmt.Fprintln(stderr, "Error:", memorypkg.RedactDiagnostic(err.Error()))
		return 1
	}
	if mem.ID != memoryID {
		fmt.Fprintln(stderr, "Error: malformed memory config response")
		return 1
	}
	name, perm := mem.Name, mem.OperatorPermission
	if perm != nil && *perm&(permission.ResourcePermissionWrite|permission.ResourcePermissionManage|permission.ResourcePermissionOwner) == 0 {
		fmt.Fprintf(stderr, "Error: target memory %q (%s) is read-only for the authenticated user; write access is required for read_capture.\n", name, memoryID)
		return 1
	}

	remind := true
	if existingTarget.RemindEnabled != nil {
		remind = *existingTarget.RemindEnabled
	}
	agentID := existingTarget.AgentID
	if agentID == "" {
		agentID = host
	}
	if !localMode {
		cfg.ServerURL = baseURL
	}
	cfg.Hosts[host] = memorypkg.HostTarget{
		MemoryID: memoryID, Mode: memorypkg.ModeReadCapture, RemindEnabled: &remind,
		AgentID: agentID, UserID: meID,
	}
	cfg.DefaultHost = host
	cfg.Identity = meID
	if localMode {
		cfg.LocalInstanceID = discovery.InstanceID
		if discovery.MCPEndpoint != "" {
			cfg.MCPEndpoint = discovery.MCPEndpoint
		}
	} else {
		cfg.LocalInstanceID = ""
		if cfg.MCPEndpoint == "" {
			cfg.MCPEndpoint = baseURL + "/api/v1/mcp/memory"
		}
	}

	cliPath, exeErr := env.executable()
	if exeErr != nil || strings.TrimSpace(cliPath) == "" {
		cliPath = "ragflow-cli"
	}
	var install hookInstall
	if host == memorypkg.HostDSH {
		source, sourceErr := resolveDSHPluginSource(env)
		if sourceErr != nil {
			fmt.Fprintln(stderr, "Error:", memorypkg.RedactDiagnostic(sourceErr.Error()))
			return 1
		}
		target := resolveDSHPluginTargetDir(configPath, env)
		result.DSHPluginDir = filepath.Join(target, "ragflow-memory")
		result.DSHPatchFile = filepath.Join(target, "ragflow-memory.patch.yml")
		err = install.installDSHPlugin(source, target, cliPath, configPath)
	} else {
		result.HostConfigPath, err = hookConfigPath(env, host)
		if err == nil {
			err = updateAgentHooks(result.HostConfigPath, host, configPath, cliPath, &install)
		}
		result.HostConfigured = err == nil
	}
	if err == nil {
		err = memorypkg.SaveFileConfig(configPath, cfg)
	}
	if err != nil {
		if undoErr := install.rollback(); undoErr != nil {
			err = errors.Join(err, fmt.Errorf("restore hook files: %w", undoErr))
		}
		fmt.Fprintln(stderr, "Error:", memorypkg.RedactDiagnostic(err.Error()))
		return 1
	}
	result.Action = "installed"
	result.ServerURL = baseURL
	result.UserID = meID
	result.MemoryID = memoryID
	result.Mode = memorypkg.ModeReadCapture
	result.CaptureEnabled = true
	result.RemindEnabled = remind
	if localMode {
		result.BackgroundPreflight = "ok (local desktop discovery)"
	} else if cfg.APIKey == "" {
		result.BackgroundPreflight = "API key comes from the environment; Desktop dispatches via its local spool"
	} else {
		result.BackgroundPreflight = "ok"
	}
	writeMemorySetupResult(stdout, outputFormat, result)
	return 0
}

func runMemoryUninstallHookCLI(host, explicitConfigPath string, hasExplicitConfig bool, outputFormat string, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	configPath, err := resolveMemoryConfigPath(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(err.Error()))
		return 2
	}
	result := &memorySetupResult{ConfigPath: configPath, Host: host, Action: "uninstalled"}
	if cfg, loadErr := loadMemoryConfig(configPath); loadErr == nil {
		if target, ok := memoryTarget(cfg, host, env); ok {
			result.MemoryID = target.MemoryID
			result.Mode = target.Mode
		}
	}
	switch host {
	case memorypkg.HostCodex, memorypkg.HostWorkBuddy:
		result.HostConfigPath, err = hookConfigPath(env, host)
		if err == nil {
			err = updateAgentHooks(result.HostConfigPath, host, configPath, "", nil)
		}
		if err != nil {
			fmt.Fprintln(stderr, "Error:", memorypkg.RedactDiagnostic(err.Error()))
			return 1
		}
	case memorypkg.HostDSH:
		pluginDir := resolveDSHPluginTargetDir(configPath, env)
		if err := uninstallDSHPlugin(pluginDir, configPath); err != nil {
			fmt.Fprintf(stderr, "Error: uninstall DSH plugin: %s\n", memorypkg.RedactDiagnostic(err.Error()))
			return 1
		}
		result.DSHPluginDir = pluginDir
		result.DSHPatchFile = filepath.Join(pluginDir, "ragflow-memory.patch.yml")
	}
	writeMemorySetupResult(stdout, outputFormat, result)
	return 0
}

func writeMemorySetupResult(stdout io.Writer, format string, result *memorySetupResult) {
	if format == "json" {
		encoded, _ := json.Marshal(result)
		fmt.Fprintln(stdout, string(encoded))
		return
	}
	fmt.Fprintf(stdout, "RAGFlow Agent Memory: %s\n", result.Action)
	fmt.Fprintf(stdout, "  host: %s\n", result.Host)
	if result.ServerURL != "" {
		fmt.Fprintf(stdout, "  server: %s\n", result.ServerURL)
	}
	if result.MemoryID != "" {
		fmt.Fprintf(stdout, "  memory: %s (%s)\n", result.MemoryID, result.Mode)
	}
	if result.UserID != "" {
		fmt.Fprintf(stdout, "  identity: %s\n", result.UserID)
	}
	if result.HostConfigPath != "" {
		fmt.Fprintf(stdout, "  host config: %s (configured=%t)\n", result.HostConfigPath, result.HostConfigured)
	}
	if result.DSHPatchFile != "" {
		fmt.Fprintf(stdout, "  dsh plugin: %s\n  dsh patch: %s\n", result.DSHPluginDir, result.DSHPatchFile)
	}
	if result.BackgroundPreflight != "" {
		fmt.Fprintf(stdout, "  background preflight: %s\n", result.BackgroundPreflight)
	}
}

func getHookResource(env MemoryCLIEnv, endpoint, header, credential string, out any) error {
	req, err := http.NewRequest(http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set(header, credential)
	resp, err := env.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("server returned HTTP %d: %s", resp.StatusCode, memorypkg.RedactDiagnostic(string(raw)))
	}
	var envelope struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return fmt.Errorf("invalid server response: %s", memorypkg.RedactDiagnostic(err.Error()))
	}
	if envelope.Code != 0 {
		message := envelope.Message
		var detail struct {
			Error memorypkg.Error `json:"error"`
		}
		if json.Unmarshal(envelope.Data, &detail) == nil && detail.Error.Message != "" {
			message = detail.Error.Message
		}
		return fmt.Errorf("%s", memorypkg.RedactDiagnostic(message))
	}
	return json.Unmarshal(envelope.Data, out)
}
