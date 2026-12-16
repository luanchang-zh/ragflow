package cli

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type memorySetupResult struct {
	Action              string                `json:"action"`
	ConfigPath          string                `json:"config_path"`
	BaseURL             string                `json:"base_url,omitempty"`
	UserID              string                `json:"user_id,omitempty"`
	MemoryID            string                `json:"memory_id,omitempty"`
	MemoryName          string                `json:"memory_name,omitempty"`
	BoundDirectories    []string              `json:"bound_directories,omitempty"`
	CaptureEnabled      bool                  `json:"capture_enabled"`
	RemindEnabled       bool                  `json:"remind_enabled"`
	HooksPath           string                `json:"hooks_path,omitempty"`
	HooksConfigured     bool                  `json:"hooks_configured"`
	HooksTrustReminder  string                `json:"hooks_trust_reminder,omitempty"`
	Scheduler           memorySchedulerStatus `json:"scheduler"`
	FrozenBatches       int                   `json:"frozen_batches,omitempty"`
	PreservedBatches    int                   `json:"preserved_batches,omitempty"`
	BackgroundPreflight string                `json:"background_preflight,omitempty"`
}

func runMemorySetupCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	var (
		dirs             []string
		memoryID         string
		hostOverride     string
		mcpMemoryID      string
		hostName         = "codex"
		outputFormat     = "text"
		disable          bool
		uninstall        bool
		nonInteractive   bool
		enableCapture    *bool
		enableRemind     *bool
		installHooks     *bool
		installScheduler *bool
		queueMaxBytes    *int64
	)

	for i := 0; i < len(args); i++ {
		arg := args[i]
		name, val, hasInline := strings.Cut(arg, "=")
		nextVal := func() (string, bool) {
			if hasInline {
				return val, true
			}
			if i+1 >= len(args) {
				return "", false
			}
			i++
			return args[i], true
		}
		switch name {
		case "--help", "-h":
			printMemoryCLIUsage(stdout)
			return 0
		case "--config":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --config requires a file path.")
				return 2
			}
			explicitConfigPath = v
			hasExplicitConfig = true
		case "--dir":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --dir requires a directory path.")
				return 2
			}
			dirs = append(dirs, v)
		case "--memory-id":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --memory-id requires a value.")
				return 2
			}
			memoryID = strings.TrimSpace(v)
		case "--host":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --host requires a value.")
				return 2
			}
			hostOverride = strings.TrimSpace(v)
		case "--agent-host":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --agent-host requires a value.")
				return 2
			}
			hostName = strings.TrimSpace(v)
		case "--mcp-memory-id":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --mcp-memory-id requires a value.")
				return 2
			}
			mcpMemoryID = strings.TrimSpace(v)
		case "--queue-max-bytes":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --queue-max-bytes requires a positive integer.")
				return 2
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n < 1024 {
				fmt.Fprintln(stderr, "Error: --queue-max-bytes must be an integer >= 1024.")
				return 2
			}
			queueMaxBytes = &n
		case "--enable-capture":
			enableCapture = boolPtr(true)
		case "--no-capture":
			enableCapture = boolPtr(false)
		case "--enable-remind":
			enableRemind = boolPtr(true)
		case "--no-remind":
			enableRemind = boolPtr(false)
		case "--install-hooks":
			installHooks = boolPtr(true)
		case "--no-hooks":
			installHooks = boolPtr(false)
		case "--install-scheduler":
			installScheduler = boolPtr(true)
		case "--no-scheduler":
			installScheduler = boolPtr(false)
		case "--disable":
			disable = true
		case "--uninstall":
			uninstall = true
		case "--non-interactive":
			nonInteractive = true
		case "--output":
			v, ok := nextVal()
			if !ok || (v != "json" && v != "text" && v != "plain") {
				fmt.Fprintln(stderr, "Error: --output must be text, plain, or json.")
				return 2
			}
			outputFormat = v
		default:
			fmt.Fprintf(stderr, "Error: unknown setup flag %q.\n", name)
			return 2
		}
	}

	if disable && uninstall {
		fmt.Fprintln(stderr, "Error: --disable and --uninstall cannot be combined.")
		return 2
	}

	settings, err := resolveMemoryHookSettings(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 2
	}
	if settings.ConfigPath == "" {
		fmt.Fprintln(stderr, "Error: unable to determine trusted config file path.")
		return 2
	}
	scheduler := memoryCLIScheduler(env)
	hooksPath, _ := resolveCodexHooksPath(env)

	// --- Mode 1: --disable (stop auto-capture, freeze unconfirmed batches, disable timer) ---
	if disable {
		return runMemorySetupDisable(settings, scheduler, hooksPath, outputFormat, stdout, stderr, env)
	}
	// --- Mode 2: --uninstall (remove ONLY managed Codex hooks + systemd units, preserve queue!) ---
	if uninstall {
		return runMemorySetupUninstall(settings, scheduler, hooksPath, outputFormat, stdout, stderr, env)
	}

	// --- Mode 3: Configure / Enable ---
	if hostOverride != "" {
		norm, err := normalizeMemoryCLIBaseURL(hostOverride)
		if err != nil {
			fmt.Fprintf(stderr, "Error: %s\n", err.Error())
			return 2
		}
		settings.BaseURL = norm
		settings.RawConfig.Host = norm
	}

	if settings.APIKey == "" {
		fmt.Fprintln(stderr, "Error: API key is required to verify server connection and permissions (configure api_key in trusted rf.yml or set RAGFLOW_API_KEY).")
		return 2
	}

	// 1. Verify connection and authenticated identity (GET /api/v1/users/me).
	meData, errEnv := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, settings.BaseURL+"/api/v1/users/me", settings.APIKey, nil)
	if errEnv != nil {
		writeMemoryCLIServerError(stdout, stderr, *errEnv)
		return 1
	}
	var me struct {
		ID    string `json:"id"`
		Email string `json:"email"`
	}
	if json.Unmarshal(meData, &me) != nil || strings.TrimSpace(me.ID) == "" {
		writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "UNAVAILABLE", Message: "Failed to resolve authenticated user identity.", Retryable: true}})
		return 1
	}
	me.ID = strings.TrimSpace(me.ID)

	// 2. List existing authorized memories (NEVER creates a memory!).
	type memoryListItem struct {
		ID                 string `json:"id"`
		Name               string `json:"name"`
		OperatorPermission *int32 `json:"operator_permission"`
	}
	var existingMemories []memoryListItem
	if listData, listErr := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, settings.BaseURL+"/api/v1/memories?page=1&page_size=100", settings.APIKey, nil); listErr == nil {
		var parsed struct {
			MemoryList []memoryListItem `json:"memory_list"`
		}
		if json.Unmarshal(listData, &parsed) == nil {
			existingMemories = parsed.MemoryList
		}
	}

	reader := bufio.NewReader(memoryCLIStdin(env))
	isInteractive := !nonInteractive && memoryID == ""

	if memoryID == "" && isInteractive {
		if len(existingMemories) == 0 {
			fmt.Fprintln(stderr, "Error: no existing authorized memories found. Create a memory in RAGFlow first; setup never creates memories.")
			return 1
		}
		fmt.Fprintln(stderr, "Select an existing authorized memory:")
		for idx, m := range existingMemories {
			permLabel := "writable"
			if m.OperatorPermission != nil && !operatorPermissionAllowsWrite(*m.OperatorPermission) {
				permLabel = "read-only"
			}
			fmt.Fprintf(stderr, "  [%d] %s (%s) [%s]\n", idx+1, m.Name, m.ID, permLabel)
		}
		fmt.Fprint(stderr, "Memory number or ID: ")
		line, _ := reader.ReadString('\n')
		choice := strings.TrimSpace(line)
		if n, err := strconv.Atoi(choice); err == nil && n >= 1 && n <= len(existingMemories) {
			memoryID = existingMemories[n-1].ID
		} else {
			memoryID = choice
		}
		if len(dirs) == 0 {
			cwd, _ := memoryCLIGetwd(env)
			fmt.Fprintf(stderr, "Directory to bind [%s]: ", cwd)
			dline, _ := reader.ReadString('\n')
			if t := strings.TrimSpace(dline); t != "" {
				dirs = append(dirs, t)
			} else if cwd != "" {
				dirs = append(dirs, cwd)
			}
		}
		if enableCapture == nil {
			fmt.Fprint(stderr, "Enable automatic session capture? [Y/n]: ")
			ans, _ := reader.ReadString('\n')
			v := !strings.EqualFold(strings.TrimSpace(ans), "n") && !strings.EqualFold(strings.TrimSpace(ans), "no")
			enableCapture = &v
		}
		if enableRemind == nil {
			fmt.Fprint(stderr, "Enable periodic memory tool reminders? [Y/n]: ")
			ans, _ := reader.ReadString('\n')
			v := !strings.EqualFold(strings.TrimSpace(ans), "n") && !strings.EqualFold(strings.TrimSpace(ans), "no")
			enableRemind = &v
		}
	}

	if memoryID == "" {
		// Fall back to existing binding for cwd or explicit memory_id if available.
		if cwd, err := memoryCLIGetwd(env); err == nil {
			if b, ok := newLocalDirTargetResolver(settings.Bindings).ResolveCLITarget(cwd); ok {
				memoryID = b.MemoryID
			}
		}
		if memoryID == "" {
			memoryID = settings.ExplicitMemoryID
		}
	}
	if memoryID == "" {
		fmt.Fprintln(stderr, "Error: --memory-id is required in non-interactive setup (choose an existing authorized memory; setup never creates memories).")
		return 2
	}

	// 3. Verify target memory exists AND caller has write permission!
	cfgEndpoint := fmt.Sprintf("%s/api/v1/memories/%s/config", settings.BaseURL, url.PathEscape(memoryID))
	cfgData, cfgErr := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, cfgEndpoint, settings.APIKey, nil)
	if cfgErr != nil {
		writeMemoryCLIServerError(stdout, stderr, *cfgErr)
		return 1
	}
	var memCfg struct {
		ID                 string `json:"id"`
		Name               string `json:"name"`
		OperatorPermission *int32 `json:"operator_permission"`
	}
	if json.Unmarshal(cfgData, &memCfg) != nil || strings.TrimSpace(memCfg.ID) == "" {
		writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "UNAVAILABLE", Message: "Malformed memory config response.", Retryable: true}})
		return 1
	}
	if memCfg.OperatorPermission != nil && !operatorPermissionAllowsWrite(*memCfg.OperatorPermission) {
		writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{
			Code:      "ACCESS_DENIED",
			Message:   fmt.Sprintf("Target memory %q (%s) is read-only for the authenticated user; write access is required.", memCfg.Name, memCfg.ID),
			Retryable: false,
		}})
		return 1
	}

	// Default options if omitted.
	captureOn := true
	if enableCapture != nil {
		captureOn = *enableCapture
	}
	remindOn := true
	if enableRemind != nil {
		remindOn = *enableRemind
	}
	wantHooks := true
	if installHooks != nil {
		wantHooks = *installHooks
	}
	wantScheduler := captureOn
	if installScheduler != nil {
		wantScheduler = *installScheduler
	}

	// 4. Preflight background environment BEFORE enabling auto-capture or scheduler!
	// Never copy a terminal RAGFLOW_API_KEY into rf.yml, hooks.json, systemd units, or queue!
	bgPreflight := "skipped (capture disabled)"
	if captureOn {
		bgKey, bgSource, bgErr := resolveBackgroundAPIKey(settings, scheduler)
		if bgErr != nil {
			fmt.Fprintf(stderr, "Error: background credential preflight failed: %s\n", redactDiagnostic(bgErr.Error()))
			return 1
		}
		if bgKey == "" {
			fmt.Fprintln(stderr, "Error: background credential preflight failed: no API key is available to the background flush service. Configure api_key in trusted user rf.yml or in the systemd user environment; terminal RAGFLOW_API_KEY is never copied automatically.")
			return 1
		}
		// Verify background credential resolves to the EXACT SAME user identity!
		bgMeData, bgMeErr := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, settings.BaseURL+"/api/v1/users/me", bgKey, nil)
		if bgMeErr != nil {
			writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{
				Code:      bgMeErr.Error.Code,
				Message:   "Background credential preflight failed: " + redactDiagnostic(bgMeErr.Error.Message),
				Retryable: bgMeErr.Error.Retryable,
			}})
			return 1
		}
		var bgMe struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(bgMeData, &bgMe) != nil || strings.TrimSpace(bgMe.ID) == "" {
			fmt.Fprintln(stderr, "Error: background credential preflight failed: could not resolve background user identity.")
			return 1
		}
		if strings.TrimSpace(bgMe.ID) != me.ID {
			fmt.Fprintf(stderr, "Error: background identity mismatch: background credential (%s) belongs to user %s, but current setup identity is %s.\n", bgSource, strings.TrimSpace(bgMe.ID), me.ID)
			return 1
		}
		bgPreflight = fmt.Sprintf("verified (%s, user=%s)", bgSource, me.ID)
	}

	// 5. Resolve canonical directory bindings.
	if len(dirs) == 0 {
		cwd, err := memoryCLIGetwd(env)
		if err != nil || strings.TrimSpace(cwd) == "" {
			fmt.Fprintln(stderr, "Error: could not determine current directory; specify --dir.")
			return 2
		}
		dirs = []string{cwd}
	}
	now := memoryCLINow(env)
	nowStr := now.Format(time.RFC3339)

	// Merge bindings (preserving other directory bindings; updating matching paths).
	updatedBindings := append([]memoryCLIDirBinding(nil), settings.RawConfig.Memory.Hook.Bindings...)
	var boundDirs []string
	for _, rawDir := range dirs {
		canon := canonicalLocalPath(rawDir)
		if canon == "" {
			fmt.Fprintf(stderr, "Error: invalid directory %q.\n", rawDir)
			return 2
		}
		boundDirs = append(boundDirs, canon)
		found := false
		for i := range updatedBindings {
			if canonicalLocalPath(updatedBindings[i].Path) == canon {
				prevEnabled := updatedBindings[i].Enabled && updatedBindings[i].MemoryID == memCfg.ID
				updatedBindings[i].Path = canon
				updatedBindings[i].MemoryID = memCfg.ID
				updatedBindings[i].MemoryName = memCfg.Name
				updatedBindings[i].Enabled = captureOn
				if captureOn && (!prevEnabled || updatedBindings[i].EnabledAt == "") {
					updatedBindings[i].EnabledAt = nowStr
				}
				found = true
				break
			}
		}
		if !found {
			b := memoryCLIDirBinding{
				Path:       canon,
				MemoryID:   memCfg.ID,
				MemoryName: memCfg.Name,
				Enabled:    captureOn,
			}
			if captureOn {
				b.EnabledAt = nowStr
			}
			updatedBindings = append(updatedBindings, b)
		}
	}

	// 6. Install user-level scheduler ONLY if capture is explicitly enabled and scheduler requested.
	cliBinPath, _ := memoryCLIExecutable(env)
	if captureOn && wantScheduler {
		if err := scheduler.Install(memorySchedulerInstallConfig{
			CLIBinaryPath: cliBinPath,
			ConfigPath:    configFlagIfExplicit(explicitConfigPath, hasExplicitConfig),
		}); err != nil {
			fmt.Fprintf(stderr, "Error: failed to enable background scheduler: %s\n", redactDiagnostic(err.Error()))
			return 1
		}
	} else if !captureOn {
		_ = scheduler.Disable()
	}

	// 7. Install user-level Codex hooks (never touches project repo, preserves unrelated hooks).
	hooksConfigured := false
	trustReminder := ""
	if wantHooks {
		if hooksPath == "" {
			fmt.Fprintln(stderr, "Error: cannot resolve user-level Codex hooks.json path.")
			return 2
		}
		_, err := installCodexUserHooks(hooksPath, cliBinPath, hostName, configFlagIfExplicit(explicitConfigPath, hasExplicitConfig))
		if err != nil {
			fmt.Fprintf(stderr, "Error: failed to update Codex hooks.json: %s\n", redactDiagnostic(err.Error()))
			return 1
		}
		hooksConfigured = true
		trustReminder = "Review and approve the new or updated ragflow-cli hooks in Codex CLI and Codex Desktop; ragflow-cli does not bypass Codex hook trust."
	}

	// 8. Persist trusted user config (NEVER writing terminal RAGFLOW_API_KEY into rf.yml!).
	cfgToSave := settings.RawConfig
	if strings.TrimSpace(cfgToSave.Host) == "" {
		cfgToSave.Host = settings.BaseURL
	}
	cfgToSave.Memory.Hook.Enabled = boolPtr(captureOn)
	cfgToSave.Memory.Hook.RemindEnabled = boolPtr(remindOn)
	cfgToSave.Memory.Hook.PrincipalID = me.ID
	cfgToSave.Memory.Hook.Bindings = updatedBindings
	if queueMaxBytes != nil {
		cfgToSave.Memory.Hook.QueueMaxBytes = queueMaxBytes
	}
	if mcpMemoryID != "" {
		cfgToSave.Memory.Hook.MCPMemoryID = mcpMemoryID
	}
	if err := saveMemoryCLIConfigFile(settings.ConfigPath, cfgToSave); err != nil {
		fmt.Fprintf(stderr, "Error: failed to save config %s: %s\n", settings.ConfigPath, redactDiagnostic(err.Error()))
		return 1
	}

	// If capture was re-enabled, unfreeze user-disabled batches matching this user.
	if captureOn {
		if store, err := openMemoryQueueStore(env); err == nil {
			_ = store.withLock(func(state *memoryQueueState) error {
				delete(state.RevokedTargets, memCfg.ID)
				batches, _ := store.listBatchesLocked()
				for _, b := range batches {
					if b.State == batchStateFrozen && b.Reason == "user_disabled" && (b.PrincipalID == "" || b.PrincipalID == me.ID) {
						b.State = batchStatePending
						b.Reason = ""
						_ = store.saveBatchLocked(b)
					}
				}
				return nil
			})
		}
	}

	res := memorySetupResult{
		Action:              "setup",
		ConfigPath:          settings.ConfigPath,
		BaseURL:             settings.BaseURL,
		UserID:              me.ID,
		MemoryID:            memCfg.ID,
		MemoryName:          memCfg.Name,
		BoundDirectories:    boundDirs,
		CaptureEnabled:      captureOn,
		RemindEnabled:       remindOn,
		HooksPath:           hooksPath,
		HooksConfigured:     hooksConfigured,
		HooksTrustReminder:  trustReminder,
		Scheduler:           scheduler.Status(),
		BackgroundPreflight: bgPreflight,
	}
	writeMemorySetupOutput(stdout, outputFormat, res)
	return 0
}

func runMemorySetupDisable(settings *resolvedHookSettings, scheduler memoryScheduler, hooksPath, outputFormat string, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	cfgToSave := settings.RawConfig
	cfgToSave.Memory.Hook.Enabled = boolPtr(false)
	for i := range cfgToSave.Memory.Hook.Bindings {
		cfgToSave.Memory.Hook.Bindings[i].Enabled = false
	}
	if err := saveMemoryCLIConfigFile(settings.ConfigPath, cfgToSave); err != nil {
		fmt.Fprintf(stderr, "Error: failed to save config: %s\n", redactDiagnostic(err.Error()))
		return 1
	}
	_ = scheduler.Disable()

	frozen := 0
	if store, err := openMemoryQueueStore(env); err == nil {
		_ = store.withLock(func(state *memoryQueueState) error {
			batches, _ := store.listBatchesLocked()
			for _, b := range batches {
				if b.State == batchStatePending || b.State == batchStateRetry {
					b.State = batchStateFrozen
					b.Reason = "user_disabled"
					b.NextRetryAt = ""
					_ = store.saveBatchLocked(b)
					frozen++
				}
			}
			return nil
		})
	}

	res := memorySetupResult{
		Action:          "disable",
		ConfigPath:      settings.ConfigPath,
		BaseURL:         settings.BaseURL,
		CaptureEnabled:  false,
		RemindEnabled:   settings.RemindEnabled,
		HooksPath:       hooksPath,
		HooksConfigured: inspectCodexUserHooks(hooksPath).Configured,
		Scheduler:       scheduler.Status(),
		FrozenBatches:   frozen,
	}
	writeMemorySetupOutput(stdout, outputFormat, res)
	return 0
}

func runMemorySetupUninstall(settings *resolvedHookSettings, scheduler memoryScheduler, hooksPath, outputFormat string, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	if hooksPath != "" {
		if _, err := uninstallCodexUserHooks(hooksPath); err != nil {
			fmt.Fprintf(stderr, "Error: failed to uninstall Codex hooks: %s\n", redactDiagnostic(err.Error()))
			return 1
		}
	}
	if err := scheduler.Uninstall(); err != nil {
		fmt.Fprintf(stderr, "Error: failed to uninstall user scheduler: %s\n", redactDiagnostic(err.Error()))
		return 1
	}

	// Disable capture in rf.yml if config exists, while preserving all pending queue batches!
	if _, err := os.Stat(settings.ConfigPath); err == nil {
		cfgToSave := settings.RawConfig
		cfgToSave.Memory.Hook.Enabled = boolPtr(false)
		cfgToSave.Memory.Hook.RemindEnabled = boolPtr(false)
		for i := range cfgToSave.Memory.Hook.Bindings {
			cfgToSave.Memory.Hook.Bindings[i].Enabled = false
		}
		_ = saveMemoryCLIConfigFile(settings.ConfigPath, cfgToSave)
	}

	preserved := 0
	if store, err := openMemoryQueueStore(env); err == nil {
		_ = store.withLock(func(state *memoryQueueState) error {
			batches, _ := store.listBatchesLocked()
			for _, b := range batches {
				if b.State == batchStatePending || b.State == batchStateRetry {
					b.State = batchStateFrozen
					b.Reason = "user_disabled"
					b.NextRetryAt = ""
					_ = store.saveBatchLocked(b)
				}
				preserved++
			}
			return nil
		})
	}

	res := memorySetupResult{
		Action:           "uninstall",
		ConfigPath:       settings.ConfigPath,
		CaptureEnabled:   false,
		RemindEnabled:    false,
		HooksPath:        hooksPath,
		HooksConfigured:  false,
		Scheduler:        scheduler.Status(),
		PreservedBatches: preserved,
	}
	writeMemorySetupOutput(stdout, outputFormat, res)
	return 0
}

func resolveBackgroundAPIKey(settings *resolvedHookSettings, scheduler memoryScheduler) (key, source string, err error) {
	// 1. Check trusted user rf.yml first (available to background service without copying terminal env).
	if k := strings.TrimSpace(settings.RawConfig.APIKey); k != "" {
		return k, "config:" + settings.ConfigPath, nil
	}
	// 2. Otherwise inspect actual background scheduler environment!
	bgEnv, err := scheduler.BackgroundEnv()
	if err != nil {
		return "", "", fmt.Errorf("no api_key in %s and cannot inspect background scheduler environment: %w", settings.ConfigPath, err)
	}
	if k := strings.TrimSpace(bgEnv["RAGFLOW_API_KEY"]); k != "" {
		return k, "scheduler_env:RAGFLOW_API_KEY", nil
	}
	return "", "", nil
}

func configFlagIfExplicit(path string, explicit bool) string {
	if explicit {
		return canonicalLocalPath(path)
	}
	return ""
}

func writeMemorySetupOutput(w io.Writer, format string, res memorySetupResult) {
	if format == "json" {
		b, _ := json.Marshal(res)
		fmt.Fprintln(w, string(b))
		return
	}
	fmt.Fprintf(w, "Memory %s completed.\n", res.Action)
	fmt.Fprintf(w, "  Config:           %s\n", res.ConfigPath)
	if res.MemoryID != "" {
		fmt.Fprintf(w, "  Target Memory:    %s (%s)\n", res.MemoryName, res.MemoryID)
	}
	if len(res.BoundDirectories) > 0 {
		fmt.Fprintf(w, "  Directories:      %s\n", strings.Join(res.BoundDirectories, ", "))
	}
	fmt.Fprintf(w, "  Auto Capture:     %t\n", res.CaptureEnabled)
	fmt.Fprintf(w, "  Tool Reminders:   %t\n", res.RemindEnabled)
	fmt.Fprintf(w, "  Codex Hooks:      configured=%t (%s)\n", res.HooksConfigured, res.HooksPath)
	fmt.Fprintf(w, "  Scheduler:        supported=%t available=%t enabled=%t active=%t\n", res.Scheduler.Supported, res.Scheduler.Available, res.Scheduler.Enabled, res.Scheduler.Active)
	if res.BackgroundPreflight != "" {
		fmt.Fprintf(w, "  Background Auth:  %s\n", res.BackgroundPreflight)
	}
	if res.FrozenBatches > 0 {
		fmt.Fprintf(w, "  Frozen Batches:   %d (retained locally)\n", res.FrozenBatches)
	}
	if res.PreservedBatches > 0 {
		fmt.Fprintf(w, "  Preserved Queue:  %d batch(es) retained locally\n", res.PreservedBatches)
	}
	if res.HooksTrustReminder != "" {
		fmt.Fprintf(w, "  Next Step:        %s\n", res.HooksTrustReminder)
	}
}
