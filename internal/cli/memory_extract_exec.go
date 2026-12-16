package cli

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"ragflow/internal/service"
)

var (
	reGoTestFail    = regexp.MustCompile(`(?m)^--- FAIL:\s+([^\s(]+)`)
	rePytestFail    = regexp.MustCompile(`(?m)^FAILED\s+([^\s]+)`)
	reJestFail      = regexp.MustCompile(`(?m)^\s*FAIL\s+([^\s]+)`)
	reExitCodeLine  = regexp.MustCompile(`(?i)\bexit (?:status|code)\s*[:=]?\s*(-?\d+)\b`)
	reTestSummary   = regexp.MustCompile(`(?i)\b(\d+\s+passed(?:,\s*\d+\s+failed)?|\d+\s+failed(?:,\s*\d+\s+passed)?|PASS\b|FAIL\s+\S+\s+[0-9.]+s)`)
	reGitCommitHash = regexp.MustCompile(`(?m)^\[([^\s\]]+)\s+([0-9a-f]{7,40})\]`)
	reGitBranchName = regexp.MustCompile(`(?m)(?:Switched to(?: a new)? branch|Already on)\s+'([^']+)'`)
	rePatchFuncSym  = regexp.MustCompile(`^@@\s*(?:func\s+(?:\([^)]*\)\s*)?([A-Za-z_][A-Za-z0-9_]*)|def\s+([A-Za-z_][A-Za-z0-9_]*)|(?:class|function|fn|struct|interface|type)\s+([A-Za-z_][A-Za-z0-9_]*))`)
	reControlTools  = map[string]bool{
		"update_plan": true, "todowrite": true, "todo_write": true, "todoread": true,
		"tasklist": true, "taskget": true, "taskcreate": true, "taskupdate": true,
		"wait": true, "sleep": true, "poll": true, "yield": true, "check_status": true,
		"write_stdin": true, "list_agent_models": true, "goals": true,
	}
	reBenignEnvCmds = map[string]bool{
		"pwd": true, "whoami": true, "id": true, "uname": true, "date": true,
		"which": true, "type": true, "env": true, "printenv": true, "ls": true,
		"echo": true, "true": true, "hostname": true, "realpath": true, "dirname": true,
	}
)

// extractExecutionFromToolEvent converts one paired PreToolUse/PostToolUse
// event into zero or more structured, redacted MemoryExecutionItems.
func extractExecutionFromToolEvent(cwd, toolName string, toolInput map[string]any, toolResponse any) []service.MemoryExecutionItem {
	name := strings.TrimSpace(toolName)
	lowerName := strings.ToLower(name)
	if name == "" || reControlTools[lowerName] {
		return nil
	}
	// Filter Memory and Wiki self-calls (MCP tools).
	if isSelfMemoryOrWikiTool(lowerName) {
		return nil
	}

	// Always redact tool inputs and outputs BEFORE any field extraction or
	// truncation so secrets crossing truncation cuts (e.g., long PEM private keys
	// or JSON password fields) can never lose closing delimiters and leak.
	toolInput = redactAnyMap(toolInput)
	toolResponse = redactAnyValue(toolResponse)

	// External MCP tool calls: mcp__<server>__<tool>
	if strings.HasPrefix(lowerName, "mcp__") {
		status, errMsg, summary, output := inspectToolResponse(toolResponse)
		item := service.MemoryExecutionItem{
			Type:    "mcp",
			Tool:    name,
			Status:  status,
			Summary: summary,
			Error:   errMsg,
		}
		if status == "failed" && errMsg == "" && output != "" {
			item.Output = redactAndTruncate(output, service.MemoryExecutionFailureOutputMaxRunes)
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}

	// User interaction / confirmation tools.
	if lowerName == "ask_question" || lowerName == "askuserquestion" || lowerName == "request_user_input" || strings.Contains(lowerName, "elicit") {
		question := firstStringField(toolInput, "question", "prompt", "message")
		decision := extractUserDecision(toolResponse)
		if decision == "" {
			return nil
		}
		return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{
			Type:     "user_decision",
			Question: redactAndTruncate(question, 200),
			Decision: redactAndTruncate(decision, 300),
		})}
	}

	// Subagent delegation tools (when reported via tool hook instead of SubagentStop).
	if lowerName == "agent" || lowerName == "task" || lowerName == "spawn_agent" || lowerName == "invoke_subagent" {
		status, errMsg, summary, _ := inspectToolResponse(toolResponse)
		if summary == "" && errMsg != "" {
			summary = errMsg
		}
		return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{
			Type:      "subagent",
			AgentType: firstStringField(toolInput, "subagent_type", "agent_type", "role", "type"),
			Task:      redactAndTruncate(firstStringField(toolInput, "description", "task", "prompt"), 240),
			Status:    status,
			Summary:   redactAndTruncate(summary, 300),
		})}
	}

	// Web search / fetch tools.
	if lowerName == "websearch" || lowerName == "web_search" || lowerName == "search_web" || lowerName == "webfetch" || lowerName == "web_fetch" {
		q := firstStringField(toolInput, "query", "q")
		u := firstStringField(toolInput, "url")
		var urls []string
		if u != "" && !reSignedURLQuery.MatchString(u) {
			urls = append(urls, u)
		}
		urls = append(urls, extractSafeURLsFromResponse(toolResponse)...)
		urls = dedupeStrings(urls)
		item := service.MemoryExecutionItem{Type: "web_search", URLs: urls}
		if q != "" {
			item.Queries = []string{q}
		}
		if len(item.Queries) == 0 && len(item.URLs) == 0 {
			return nil
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}

	// Read tools.
	if lowerName == "read" || lowerName == "read_file" || lowerName == "view_file" {
		p := firstStringField(toolInput, "file_path", "path", "Path")
		if p == "" {
			return nil
		}
		return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{
			Type:  "read",
			Paths: []string{normalizeRelativePath(cwd, p)},
		})}
	}

	// Code search tools (merge targets, discard match results!).
	if lowerName == "grep" || lowerName == "glob" || lowerName == "search_files" || lowerName == "find_by_name" || lowerName == "grep_search" {
		q := firstStringField(toolInput, "pattern", "query", "Query", "glob")
		scope := normalizeRelativePath(cwd, firstStringField(toolInput, "path", "SearchPath", "SearchDirectory"))
		if q == "" && scope == "" {
			return nil
		}
		item := service.MemoryExecutionItem{Type: "search", Scope: scope}
		if q != "" {
			item.Queries = []string{q}
		} else {
			item.Queries = []string{scope}
			item.Scope = ""
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}

	// Patch / File edit / create / delete / move tools.
	if lowerName == "apply_patch" {
		patchText := firstStringField(toolInput, "input", "patch", "raw")
		return parseApplyPatchItems(cwd, patchText)
	}
	if lowerName == "edit" || lowerName == "edit_file" || lowerName == "multiedit" || lowerName == "replace_file_content" {
		p := normalizeRelativePath(cwd, firstStringField(toolInput, "file_path", "path", "Path", "TargetFile"))
		if p == "" {
			return nil
		}
		item := service.MemoryExecutionItem{Type: "edit", Path: p}
		oldStr, hasOld := stringField(toolInput, "old_string", "TargetContent", "Target")
		newStr, hasNew := stringField(toolInput, "new_string", "ReplacementContent", "Replacement")
		if hasOld || hasNew {
			added, removed := countLineDelta(oldStr, newStr)
			item.Added = &added
			item.Removed = &removed
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}
	if lowerName == "write" || lowerName == "write_file" || lowerName == "write_to_file" {
		p := normalizeRelativePath(cwd, firstStringField(toolInput, "file_path", "path", "Path", "TargetFile"))
		if p == "" {
			return nil
		}
		item := service.MemoryExecutionItem{Type: "create", Path: p}
		if content, ok := stringField(toolInput, "content", "Content", "CodeContent"); ok {
			added := countLines(content)
			zero := 0
			item.Added = &added
			item.Removed = &zero
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}
	if lowerName == "delete_file" || lowerName == "remove_file" {
		p := normalizeRelativePath(cwd, firstStringField(toolInput, "file_path", "path", "Path"))
		if p == "" {
			return nil
		}
		return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{Type: "delete", Path: p})}
	}
	if lowerName == "move_file" || lowerName == "rename_file" {
		from := normalizeRelativePath(cwd, firstStringField(toolInput, "from", "from_path", "source", "old_path"))
		to := normalizeRelativePath(cwd, firstStringField(toolInput, "to", "to_path", "destination", "new_path"))
		if from == "" || to == "" {
			return nil
		}
		return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{Type: "move", FromPath: from, ToPath: to})}
	}

	// Shell commands (Bash / exec_command / shell).
	if lowerName == "bash" || lowerName == "exec_command" || lowerName == "shell" || lowerName == "run_command" {
		cmd := strings.TrimSpace(firstStringField(toolInput, "command", "cmd", "CommandLine"))
		if cmd == "" {
			return nil
		}
		return extractExecutionFromShellCommand(cwd, cmd, toolResponse)
	}

	// Unknown / unrecognized tools: default to tool name + status ONLY!
	status, _, _, _ := inspectToolResponse(toolResponse)
	return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{
		Type:   "tool",
		Tool:   name,
		Status: status,
	})}
}

func isSelfMemoryOrWikiTool(lowerName string) bool {
	if strings.Contains(lowerName, "__memory_") || strings.Contains(lowerName, "__wiki_") {
		return true
	}
	switch lowerName {
	case "memory_add", "memory_search", "memory_get", "wiki_search", "wiki_get":
		return true
	}
	return false
}

func isSelfMemoryOrWikiShellCmd(cmd string) bool {
	lower := strings.ToLower(cmd)
	return strings.Contains(lower, "ragflow-cli memory") || strings.Contains(lower, "ragflow-cli wiki")
}

func extractExecutionFromShellCommand(cwd, cmd string, toolResponse any) []service.MemoryExecutionItem {
	if isSelfMemoryOrWikiShellCmd(cmd) {
		return nil
	}
	redactedCmd := redactMemoryText(cmd)
	status, exitCode, errMsg, rawOut := inspectShellResponse(toolResponse)
	failed := status == "failed" || status == "error" || (exitCode != nil && *exitCode != 0)
	if failed && status == "passed" {
		status = "failed"
	}

	tokens := splitSimpleShellTokens(cmd)
	if len(tokens) == 0 {
		return nil
	}
	first := filepath.Base(tokens[0])
	// Unwrap simple `cd dir && ...` or `env ...` prefix for classification.
	leadTokens := unwrapSimpleLeadingCommand(tokens)
	if len(leadTokens) > 0 {
		first = filepath.Base(leadTokens[0])
		tokens = leadTokens
	}
	lowerFirst := strings.ToLower(first)

	// Control / polling / sleep commands -> ignore.
	if lowerFirst == "sleep" || lowerFirst == "wait" {
		return nil
	}

	// 1. Build & Test commands.
	if kind := classifyBuildOrTestCommand(tokens, cmd); kind != "" {
		item := service.MemoryExecutionItem{
			Type:     kind,
			Command:  redactAndTruncate(redactedCmd, 300),
			Status:   status,
			ExitCode: exitCode,
		}
		failedTests := extractFailedTestNames(rawOut)
		if len(failedTests) > 0 {
			item.FailedTests = failedTests
			item.Error = failedTests[0]
		} else if errMsg != "" {
			item.Error = redactAndTruncate(errMsg, 240)
		}
		if summary := extractTestSummary(rawOut); summary != "" {
			item.Summary = redactAndTruncate(summary, 200)
		}
		if failed && item.Error == "" && len(item.FailedTests) == 0 && strings.TrimSpace(rawOut) != "" {
			item.Output = redactAndTruncate(rawOut, service.MemoryExecutionFailureOutputMaxRunes)
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}

	// 2. Git commands (selective).
	if lowerFirst == "git" && len(tokens) >= 2 {
		return extractGitExecution(redactedCmd, tokens, status, exitCode, errMsg, rawOut, failed)
	}

	// 3. Dependency management commands.
	if isDependencyCommand(tokens, cmd) {
		item := service.MemoryExecutionItem{
			Type:     "dependency",
			Command:  redactAndTruncate(redactedCmd, 300),
			Status:   status,
			ExitCode: exitCode,
		}
		if failed {
			if errMsg != "" {
				item.Error = redactAndTruncate(errMsg, 240)
			} else if strings.TrimSpace(rawOut) != "" {
				item.Output = redactAndTruncate(rawOut, service.MemoryExecutionFailureOutputMaxRunes)
			}
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}

	// 4. Simple file move / delete commands.
	if lowerFirst == "mv" && !failed {
		args := positionalShellArgs(tokens[1:])
		if len(args) == 2 {
			return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{
				Type:     "move",
				FromPath: normalizeRelativePath(cwd, args[0]),
				ToPath:   normalizeRelativePath(cwd, args[1]),
			})}
		}
	}
	if lowerFirst == "rm" && !failed {
		args := positionalShellArgs(tokens[1:])
		var items []service.MemoryExecutionItem
		for _, a := range args {
			items = append(items, redactExecutionItem(service.MemoryExecutionItem{
				Type: "delete",
				Path: normalizeRelativePath(cwd, a),
			}))
		}
		if len(items) > 0 {
			return items
		}
	}

	// 5. Simple read / search shell commands.
	if !failed && (lowerFirst == "cat" || lowerFirst == "head" || lowerFirst == "tail" || lowerFirst == "sed") {
		paths := extractReadPathsFromShell(cwd, lowerFirst, tokens[1:])
		if len(paths) > 0 {
			return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{
				Type:  "read",
				Paths: paths,
			})}
		}
	}
	if !failed && (lowerFirst == "rg" || lowerFirst == "grep" || lowerFirst == "ag" || lowerFirst == "find" || lowerFirst == "fd") {
		args := positionalShellArgs(tokens[1:])
		if len(args) > 0 {
			item := service.MemoryExecutionItem{Type: "search", Queries: []string{args[0]}}
			if len(args) > 1 {
				item.Scope = normalizeRelativePath(cwd, args[1])
			}
			return []service.MemoryExecutionItem{redactExecutionItem(item)}
		}
	}

	// 6. Benign environment probes: drop on success; record env_issue on failure!
	if reBenignEnvCmds[lowerFirst] || (lowerFirst == "go" && len(tokens) == 2 && tokens[1] == "version") ||
		(lowerFirst == "node" && len(tokens) == 2 && (tokens[1] == "-v" || tokens[1] == "--version")) ||
		(lowerFirst == "python3" && len(tokens) == 2 && tokens[1] == "--version") {
		if !failed {
			return nil
		}
		item := service.MemoryExecutionItem{
			Type:     "env_issue",
			Command:  redactAndTruncate(redactedCmd, 240),
			Status:   "failed",
			ExitCode: exitCode,
			Error:    redactAndTruncate(errMsg, 240),
		}
		if item.Error == "" {
			item.Error = redactAndTruncate(rawOut, 240)
		}
		if item.Error == "" {
			item.Error = "environment check failed"
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}

	// 7. Failing environment/tooling commands with clear task-impacting failure.
	if failed {
		item := service.MemoryExecutionItem{
			Type:     "env_issue",
			Command:  redactAndTruncate(redactedCmd, 240),
			Status:   "failed",
			ExitCode: exitCode,
			Error:    redactAndTruncate(errMsg, 240),
		}
		if item.Error == "" && strings.TrimSpace(rawOut) != "" {
			item.Output = redactAndTruncate(rawOut, service.MemoryExecutionFailureOutputMaxRunes)
			item.Summary = "command failed"
		}
		if item.Error == "" && item.Summary == "" {
			item.Summary = "command failed"
		}
		return []service.MemoryExecutionItem{redactExecutionItem(item)}
	}

	// Ordinary non-failing shell commands that are not edits/tests/git/deps/reads -> generic tool record.
	return []service.MemoryExecutionItem{redactExecutionItem(service.MemoryExecutionItem{
		Type:   "tool",
		Tool:   "Bash:" + first,
		Status: status,
	})}
}

func extractGitExecution(redactedCmd string, tokens []string, status string, exitCode *int, errMsg, rawOut string, failed bool) []service.MemoryExecutionItem {
	// Skip flags like -C <dir> to find git subcommand.
	subIdx := 1
	for subIdx < len(tokens) && strings.HasPrefix(tokens[subIdx], "-") {
		if tokens[subIdx] == "-C" || tokens[subIdx] == "-c" {
			subIdx += 2
		} else {
			subIdx++
		}
	}
	if subIdx >= len(tokens) {
		return nil
	}
	action := strings.ToLower(tokens[subIdx])
	keepActions := map[string]bool{
		"commit": true, "checkout": true, "switch": true, "branch": true,
		"merge": true, "rebase": true, "cherry-pick": true, "tag": true,
		"reset": true, "revert": true, "stash": true, "push": true, "pull": true, "status": true,
	}
	if !keepActions[action] {
		if !failed {
			return nil
		}
	}
	item := service.MemoryExecutionItem{
		Type:     "git",
		Action:   action,
		Command:  redactAndTruncate(redactedCmd, 240),
		Status:   status,
		ExitCode: exitCode,
	}
	if m := reGitCommitHash.FindStringSubmatch(rawOut); len(m) == 3 {
		item.Branch = m[1]
		item.Commit = m[2]
	}
	if item.Branch == "" {
		if m := reGitBranchName.FindStringSubmatch(rawOut); len(m) == 2 {
			item.Branch = m[1]
		}
	}
	if item.Branch == "" && (action == "checkout" || action == "switch" || action == "branch") {
		for _, tok := range tokens[subIdx+1:] {
			if !strings.HasPrefix(tok, "-") && tok != "--" {
				item.Branch = tok
				break
			}
		}
	}
	if action == "status" && !failed {
		lines := nonEmptyLines(redactMemoryText(rawOut))
		if len(lines) > 0 {
			item.Summary = redactAndTruncate(strings.Join(lines[:min(len(lines), 3)], "; "), 200)
		}
	}
	if failed {
		if errMsg != "" {
			item.Error = redactAndTruncate(errMsg, 240)
		} else if strings.TrimSpace(rawOut) != "" {
			item.Output = redactAndTruncate(rawOut, service.MemoryExecutionFailureOutputMaxRunes)
		}
	}
	return []service.MemoryExecutionItem{redactExecutionItem(item)}
}

func classifyBuildOrTestCommand(tokens []string, fullCmd string) string {
	lowerFull := strings.ToLower(fullCmd)
	first := strings.ToLower(filepath.Base(tokens[0]))
	second := ""
	if len(tokens) > 1 {
		second = strings.ToLower(tokens[1])
	}
	if strings.Contains(lowerFull, "build.sh") {
		if strings.Contains(lowerFull, "--test") {
			return "test"
		}
		return "build"
	}
	switch first {
	case "go":
		switch second {
		case "test", "vet":
			return "test"
		case "build", "install":
			return "build"
		}
	case "pytest", "jest", "vitest", "mocha", "rspec", "phpunit", "ctest":
		return "test"
	case "npm", "pnpm", "yarn", "bun":
		if second == "test" || (second == "run" && len(tokens) > 2 && strings.Contains(strings.ToLower(tokens[2]), "test")) {
			return "test"
		}
		if second == "build" || (second == "run" && len(tokens) > 2 && (strings.Contains(strings.ToLower(tokens[2]), "build") || strings.Contains(strings.ToLower(tokens[2]), "lint") || strings.Contains(strings.ToLower(tokens[2]), "type"))) {
			return "build"
		}
	case "cargo":
		if second == "test" || second == "clippy" {
			return "test"
		}
		if second == "build" || second == "check" {
			return "build"
		}
	case "make", "cmake", "tsc", "eslint", "golangci-lint":
		if strings.Contains(lowerFull, "test") {
			return "test"
		}
		return "build"
	case "mvn", "gradle", "./gradlew":
		if strings.Contains(lowerFull, "test") {
			return "test"
		}
		return "build"
	}
	return ""
}

func isDependencyCommand(tokens []string, fullCmd string) bool {
	if len(tokens) < 2 {
		return false
	}
	first := strings.ToLower(filepath.Base(tokens[0]))
	second := strings.ToLower(tokens[1])
	switch first {
	case "go":
		return second == "get" || second == "mod"
	case "npm", "pnpm", "yarn", "bun":
		return second == "install" || second == "ci" || second == "add" || second == "remove" || second == "update" || second == "upgrade"
	case "pip", "pip3":
		return second == "install" || second == "uninstall"
	case "uv":
		return second == "add" || second == "remove" || second == "sync" || second == "pip"
	case "cargo":
		return second == "add" || second == "remove" || second == "update"
	case "apt", "apt-get", "brew":
		return second == "install" || second == "remove" || second == "upgrade"
	}
	_ = fullCmd
	return false
}

func parseApplyPatchItems(cwd, patch string) []service.MemoryExecutionItem {
	if strings.TrimSpace(patch) == "" {
		return nil
	}
	var items []service.MemoryExecutionItem
	var cur *service.MemoryExecutionItem
	var added, removed int
	flush := func() {
		if cur == nil {
			return
		}
		if cur.Type == "edit" || cur.Type == "create" {
			a, r := added, removed
			cur.Added = &a
			cur.Removed = &r
			cur.Symbols = dedupeStrings(cur.Symbols)
		}
		items = append(items, redactExecutionItem(*cur))
		cur = nil
		added, removed = 0, 0
	}
	for _, line := range strings.Split(patch, "\n") {
		trimmed := strings.TrimRight(line, "\r")
		switch {
		case strings.HasPrefix(trimmed, "*** Add File: "):
			flush()
			p := normalizeRelativePath(cwd, strings.TrimSpace(strings.TrimPrefix(trimmed, "*** Add File: ")))
			cur = &service.MemoryExecutionItem{Type: "create", Path: p}
		case strings.HasPrefix(trimmed, "*** Update File: "):
			flush()
			p := normalizeRelativePath(cwd, strings.TrimSpace(strings.TrimPrefix(trimmed, "*** Update File: ")))
			cur = &service.MemoryExecutionItem{Type: "edit", Path: p}
		case strings.HasPrefix(trimmed, "*** Delete File: "):
			flush()
			p := normalizeRelativePath(cwd, strings.TrimSpace(strings.TrimPrefix(trimmed, "*** Delete File: ")))
			cur = &service.MemoryExecutionItem{Type: "delete", Path: p}
		case strings.HasPrefix(trimmed, "*** Move to: "):
			if cur != nil && cur.Path != "" {
				dest := normalizeRelativePath(cwd, strings.TrimSpace(strings.TrimPrefix(trimmed, "*** Move to: ")))
				orig := cur.Path
				cur = &service.MemoryExecutionItem{Type: "move", FromPath: orig, ToPath: dest}
			}
		case strings.HasPrefix(trimmed, "*** End Patch"):
			flush()
		case cur != nil && strings.HasPrefix(trimmed, "@@"):
			if m := rePatchFuncSym.FindStringSubmatch(trimmed); len(m) > 1 {
				for _, g := range m[1:] {
					if g != "" {
						cur.Symbols = append(cur.Symbols, g)
					}
				}
			}
		case cur != nil && (cur.Type == "edit" || cur.Type == "create"):
			if strings.HasPrefix(trimmed, "+") && !strings.HasPrefix(trimmed, "+++") {
				added++
			} else if strings.HasPrefix(trimmed, "-") && !strings.HasPrefix(trimmed, "---") {
				removed++
			}
		}
	}
	flush()
	return items
}

// extractTurnAttachments reads structured attachment metadata if reliably
// provided by a hook payload. It never guesses attachments from prompt paths
// or reads local files.
func extractTurnAttachments(payload map[string]any) []service.MemoryTurnAttachment {
	var out []service.MemoryTurnAttachment
	for _, key := range []string{"attachments", "images", "files"} {
		raw, ok := payload[key]
		if !ok || raw == nil {
			continue
		}
		list, ok := raw.([]any)
		if !ok {
			continue
		}
		for _, entry := range list {
			m, ok := entry.(map[string]any)
			if !ok {
				continue
			}
			att := service.MemoryTurnAttachment{
				Filename: safeAttachmentFilename(firstStringField(m, "filename", "name")),
				MimeType: strings.TrimSpace(firstStringField(m, "mime_type", "media_type", "content_type", "mime")),
				Note:     strings.TrimSpace(redactAttachmentText(firstStringField(m, "note", "caption", "alt", "description"))),
			}
			if c, ok := intField(m, "count"); ok && c > 0 {
				att.Count = c
			}
			if att.Count == 0 && (att.Filename != "" || att.MimeType != "") {
				att.Count = 1
			}
			if att.Count == 0 && att.Filename == "" && att.MimeType == "" {
				continue
			}
			att = redactTurnAttachment(att)
			if att.Count > 0 || att.Filename != "" || att.MimeType != "" {
				out = append(out, att)
			}
		}
	}
	return out
}

// normalizeTurnExecution applies V1 turn-level rules in exact order:
//   - Deduplicate read paths within a segment (resetting on any side-effecting
//     file/git/command mutation so pre-edit and post-edit reads stay distinct).
//   - Merge consecutive code search targets and web search queries/URLs.
//   - Merge ONLY adjacent identical failure records (keeping different errors
//     and pre/post-edit identical errors separate).
func normalizeTurnExecution(raw []service.MemoryExecutionItem) []service.MemoryExecutionItem {
	if len(raw) == 0 {
		return nil
	}
	out := make([]service.MemoryExecutionItem, 0, len(raw))
	seenReadsSinceMutation := map[string]bool{}

	for _, item := range raw {
		item = redactExecutionItem(item)
		switch item.Type {
		case "read":
			var paths []string
			if len(item.Paths) > 0 {
				paths = item.Paths
			} else if item.Path != "" {
				paths = []string{item.Path}
			}
			var fresh []string
			for _, p := range paths {
				if p != "" && !seenReadsSinceMutation[p] {
					seenReadsSinceMutation[p] = true
					fresh = append(fresh, p)
				}
			}
			if len(fresh) == 0 {
				continue
			}
			// Merge into immediately preceding read item if adjacent.
			if len(out) > 0 && out[len(out)-1].Type == "read" {
				out[len(out)-1].Paths = append(out[len(out)-1].Paths, fresh...)
				out[len(out)-1].Path = ""
				continue
			}
			out = append(out, service.MemoryExecutionItem{Type: "read", Paths: fresh})
			continue

		case "search":
			if len(out) > 0 && out[len(out)-1].Type == "search" && out[len(out)-1].Scope == item.Scope {
				qs := item.Queries
				if len(qs) == 0 && item.Query != "" {
					qs = []string{item.Query}
				}
				prev := out[len(out)-1]
				if len(prev.Queries) == 0 && prev.Query != "" {
					prev.Queries = []string{prev.Query}
					prev.Query = ""
				}
				prev.Queries = dedupeStrings(append(prev.Queries, qs...))
				out[len(out)-1] = prev
				continue
			}
			out = append(out, item)
			continue

		case "web_search":
			if len(out) > 0 && out[len(out)-1].Type == "web_search" {
				prev := out[len(out)-1]
				if len(prev.Queries) == 0 && prev.Query != "" {
					prev.Queries = []string{prev.Query}
					prev.Query = ""
				}
				qs := item.Queries
				if len(qs) == 0 && item.Query != "" {
					qs = []string{item.Query}
				}
				prev.Queries = dedupeStrings(append(prev.Queries, qs...))
				prev.URLs = dedupeStrings(append(prev.URLs, item.URLs...))
				out[len(out)-1] = prev
				continue
			}
			out = append(out, item)
			continue

		case "edit", "create", "delete", "move", "git", "dependency":
			// Side-effecting operation resets the read-dedup boundary so a
			// post-modification read of the same file is preserved separately!
			clear(seenReadsSinceMutation)
		}

		// Merge ONLY adjacent identical failure items (incrementing RepeatCount).
		if len(out) > 0 && isFailureExecutionItem(item) && sameFailureExecutionItem(out[len(out)-1], item) {
			if out[len(out)-1].RepeatCount < 2 {
				out[len(out)-1].RepeatCount = 2
			} else {
				out[len(out)-1].RepeatCount++
			}
			continue
		}
		out = append(out, item)
	}
	return out
}

func isFailureExecutionItem(item service.MemoryExecutionItem) bool {
	s := strings.ToLower(strings.TrimSpace(item.Status))
	if s == "failed" || s == "error" {
		return true
	}
	if item.ExitCode != nil && *item.ExitCode != 0 {
		return true
	}
	return item.Type == "env_issue" && item.Error != ""
}

func sameFailureExecutionItem(a, b service.MemoryExecutionItem) bool {
	if !isFailureExecutionItem(a) || !isFailureExecutionItem(b) {
		return false
	}
	a.RepeatCount, b.RepeatCount = 0, 0
	aj, _ := json.Marshal(a)
	bj, _ := json.Marshal(b)
	return string(aj) == string(bj)
}

// applyTurnExecutionBudget enforces the per-turn 8,000 Unicode code point soft
// budget on execution records only, prioritizing:
//  1. user_decision, file edits/creates/deletes/moves, key failures, final verification
//  2. git and dependency operations
//  3. subagent results and external MCP summaries
//  4. read, search, web_search, and generic tool records
//
// Selected items are restored to their original chronological order, and the
// omitted count is returned explicitly.
func applyTurnExecutionBudget(items []service.MemoryExecutionItem, maxRunes int) ([]service.MemoryExecutionItem, int) {
	if len(items) == 0 {
		return nil, 0
	}
	if maxRunes <= 0 {
		maxRunes = memoryHookTurnExecutionRuneBudget
	}
	// Measure total rendered code points first.
	costs := make([]int, len(items))
	total := 0
	for i, item := range items {
		costs[i] = utf8.RuneCountInString(renderExecutionItemForBudget(item)) + 1 // +1 newline
		total += costs[i]
	}
	if total <= maxRunes {
		return items, 0
	}

	// Identify the final verification index per command so final test/build results get priority 1.
	finalVerifyIdx := map[string]int{}
	for i, item := range items {
		if item.Type == "test" || item.Type == "build" {
			finalVerifyIdx[item.Type+":"+item.Command] = i
		}
	}

	type candidate struct {
		idx      int
		priority int
		cost     int
	}
	cands := make([]candidate, len(items))
	for i, item := range items {
		prio := executionPriority(item, finalVerifyIdx[item.Type+":"+item.Command] == i)
		cands[i] = candidate{idx: i, priority: prio, cost: costs[i]}
	}

	// Reserve budget for the omission marker line: "- [omitted] N execution item(s) omitted\n" (~46 runes).
	const omissionLineReserve = 50
	budget := maxRunes - omissionLineReserve
	if budget < 0 {
		budget = 0
	}

	// Sort by priority ascending (1 first), preserving original chronological order within each tier.
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].priority != cands[j].priority {
			return cands[i].priority < cands[j].priority
		}
		return cands[i].idx < cands[j].idx
	})

	selected := make([]int, 0, len(items))
	used := 0
	for _, c := range cands {
		if used+c.cost <= budget {
			selected = append(selected, c.idx)
			used += c.cost
		}
	}
	sort.Ints(selected)
	kept := make([]service.MemoryExecutionItem, 0, len(selected))
	for _, idx := range selected {
		kept = append(kept, items[idx])
	}
	return kept, len(items) - len(kept)
}

func executionPriority(item service.MemoryExecutionItem, isFinalVerify bool) int {
	switch item.Type {
	case "user_decision", "edit", "create", "delete", "move":
		return 1
	case "test", "build":
		if isFailureExecutionItem(item) || isFinalVerify {
			return 1
		}
		return 2
	case "env_issue":
		if isFailureExecutionItem(item) {
			return 1
		}
		return 2
	case "git", "dependency":
		if isFailureExecutionItem(item) {
			return 1
		}
		return 2
	case "subagent", "mcp":
		if isFailureExecutionItem(item) {
			return 1
		}
		return 3
	default:
		return 4
	}
}

func renderExecutionItemForBudget(item service.MemoryExecutionItem) string {
	// Match server-side bullet length closely without importing unexported server helpers.
	b, _ := json.Marshal(item)
	return "- [" + item.Type + "] " + string(b)
}

func estimateTurnRunes(turn service.MemoryRawWriteTurn) int {
	total := utf8.RuneCountInString(turn.ConversationAt) +
		utf8.RuneCountInString(turn.UserInput) +
		utf8.RuneCountInString(turn.AgentResponse) + 48
	for _, att := range turn.Attachments {
		total += utf8.RuneCountInString(att.Filename) + utf8.RuneCountInString(att.MimeType) + utf8.RuneCountInString(att.Note) + 24
	}
	for _, item := range turn.Execution {
		total += utf8.RuneCountInString(renderExecutionItemForBudget(item)) + 1
	}
	if turn.ExecutionOmitted > 0 {
		total += 48
	}
	return total
}

// --- Helpers for parsing tool inputs and outputs ---

func firstStringField(m map[string]any, keys ...string) string {
	v, _ := stringField(m, keys...)
	return v
}

func stringField(m map[string]any, keys ...string) (string, bool) {
	if m == nil {
		return "", false
	}
	for _, k := range keys {
		if raw, ok := m[k]; ok {
			if s, ok := raw.(string); ok {
				return s, true
			}
		}
	}
	return "", false
}

func intField(m map[string]any, keys ...string) (int, bool) {
	if m == nil {
		return 0, false
	}
	for _, k := range keys {
		raw, ok := m[k]
		if !ok || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case int:
			return v, true
		case int64:
			return int(v), true
		case float64:
			return int(v), true
		case json.Number:
			if n, err := v.Int64(); err == nil {
				return int(n), true
			}
		}
	}
	return 0, false
}

func inspectToolResponse(resp any) (status, errMsg, summary, rawText string) {
	status = "passed"
	switch v := resp.(type) {
	case nil:
		return "unknown", "", "", ""
	case string:
		redacted := redactMemoryText(v)
		rawText = redacted
		if looksLikeFailureText(redacted) {
			status = "failed"
			errMsg = redactAndTruncate(firstErrorLine(redacted), 240)
		} else {
			summary = redactAndTruncate(redacted, 200)
		}
		return status, errMsg, summary, rawText
	case map[string]any:
		rv := redactAnyMap(v)
		if isErr, ok := rv["isError"].(bool); ok && isErr {
			status = "failed"
		}
		if ec, ok := intField(rv, "exit_code", "exitCode"); ok && ec != 0 {
			status = "failed"
		}
		if st := strings.ToLower(firstStringField(rv, "status")); st == "failed" || st == "error" {
			status = "failed"
		}
		if e := firstStringField(rv, "error", "stderr"); e != "" && status == "failed" {
			errMsg = redactAndTruncate(firstErrorLine(redactMemoryText(e)), 240)
		}
		rawText = redactMemoryText(extractTextFromStructuredResponse(rv))
		if status == "passed" && looksLikeFailureText(rawText) {
			status = "failed"
		}
		if status == "failed" && errMsg == "" {
			errMsg = redactAndTruncate(firstErrorLine(rawText), 240)
		}
		if status != "failed" {
			summary = redactAndTruncate(rawText, 200)
		}
		return status, errMsg, summary, rawText
	default:
		b, _ := json.Marshal(redactAnyValue(v))
		rawText = redactMemoryText(string(b))
		return "passed", "", redactAndTruncate(rawText, 200), rawText
	}
}

func inspectShellResponse(resp any) (status string, exitCode *int, errMsg string, rawText string) {
	status = "passed"
	switch v := resp.(type) {
	case nil:
		return "unknown", nil, "", ""
	case string:
		rawText = v
	case map[string]any:
		if ec, ok := intField(v, "exit_code", "exitCode"); ok {
			exitCode = &ec
		}
		if isErr, ok := v["isError"].(bool); ok && isErr {
			status = "failed"
		}
		if st := strings.ToLower(firstStringField(v, "status")); st == "failed" || st == "error" || st == "interrupted" {
			status = st
		}
		stdout := firstStringField(v, "stdout", "output", "aggregated_output")
		stderr := firstStringField(v, "stderr", "error")
		rawText = strings.TrimSpace(strings.Join(nonEmptyStrings(stdout, stderr), "\n"))
		if rawText == "" {
			rawText = extractTextFromStructuredResponse(v)
		}
	default:
		b, _ := json.Marshal(v)
		rawText = string(b)
	}
	rawText = redactMemoryText(rawText)

	if exitCode == nil {
		if m := reExitCodeLine.FindStringSubmatch(rawText); len(m) == 2 {
			if n, err := strconv.Atoi(m[1]); err == nil {
				exitCode = &n
			}
		}
	}
	if exitCode != nil && *exitCode != 0 {
		status = "failed"
	} else if status == "passed" && looksLikeFailureText(rawText) {
		status = "failed"
	}
	if status == "failed" || status == "error" {
		errMsg = firstErrorLine(rawText)
	}
	return status, exitCode, errMsg, rawText
}

func extractTextFromStructuredResponse(m map[string]any) string {
	if arr, ok := m["content"].([]any); ok {
		var parts []string
		for _, elem := range arr {
			if obj, ok := elem.(map[string]any); ok {
				if txt, ok := obj["text"].(string); ok && strings.TrimSpace(txt) != "" {
					parts = append(parts, txt)
				}
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	for _, k := range []string{"summary", "result", "message", "output", "text"} {
		if s := firstStringField(m, k); s != "" {
			return s
		}
	}
	b, _ := json.Marshal(m)
	return string(b)
}

func extractUserDecision(resp any) string {
	switch v := resp.(type) {
	case string:
		return strings.TrimSpace(v)
	case map[string]any:
		if s := firstStringField(v, "answer", "choice", "decision", "selected", "response", "text"); s != "" {
			return strings.TrimSpace(s)
		}
		return strings.TrimSpace(extractTextFromStructuredResponse(v))
	}
	return ""
}

func extractSafeURLsFromResponse(resp any) []string {
	text := ""
	switch v := resp.(type) {
	case string:
		text = v
	case map[string]any:
		text = extractTextFromStructuredResponse(v)
	}
	if text == "" {
		return nil
	}
	reURL := regexp.MustCompile(`https?://[^\s"'<>)\]]+`)
	matches := reURL.FindAllString(text, 8)
	var out []string
	for _, u := range matches {
		u = strings.TrimRight(u, ".,;:")
		if !reSignedURLQuery.MatchString(u) {
			out = append(out, u)
		}
	}
	return out
}

func looksLikeFailureText(s string) bool {
	if strings.TrimSpace(s) == "" {
		return false
	}
	for _, line := range strings.Split(s, "\n") {
		trimmed := strings.TrimSpace(line)
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(trimmed, "--- FAIL:") ||
			strings.HasPrefix(trimmed, "FAIL\t") ||
			strings.HasPrefix(trimmed, "FAIL ") ||
			strings.HasPrefix(trimmed, "FAILED ") ||
			strings.HasPrefix(lower, "error:") ||
			strings.HasPrefix(lower, "fatal:") ||
			strings.Contains(lower, "build failed") ||
			strings.Contains(lower, "command not found") ||
			strings.Contains(lower, "permission denied") ||
			strings.Contains(lower, "compilation failed") ||
			strings.Contains(lower, "exit status ") && !strings.Contains(lower, "exit status 0") ||
			strings.Contains(lower, "panic:") {
			return true
		}
	}
	return false
}

func extractFailedTestNames(s string) []string {
	var names []string
	for _, re := range []*regexp.Regexp{reGoTestFail, rePytestFail, reJestFail} {
		for _, m := range re.FindAllStringSubmatch(s, 10) {
			if len(m) >= 2 && strings.TrimSpace(m[1]) != "" {
				names = append(names, strings.TrimSpace(m[1]))
			}
		}
	}
	return dedupeStrings(names)
}

func extractTestSummary(s string) string {
	lines := strings.Split(s, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		if reTestSummary.MatchString(line) || strings.HasPrefix(line, "ok\t") || strings.HasPrefix(line, "FAIL\t") {
			return line
		}
	}
	return ""
}

func firstErrorLine(s string) string {
	for _, line := range strings.Split(s, "\n") {
		trimmed := strings.TrimSpace(line)
		lower := strings.ToLower(trimmed)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "--- FAIL:") ||
			strings.HasPrefix(trimmed, "FAIL") ||
			strings.HasPrefix(lower, "error:") ||
			strings.HasPrefix(lower, "fatal:") ||
			strings.Contains(lower, "panic:") ||
			strings.Contains(lower, "command not found") ||
			strings.Contains(lower, "permission denied") ||
			strings.Contains(lower, "undefined:") {
			return trimmed
		}
	}
	return ""
}

func splitSimpleShellTokens(cmd string) []string {
	var tokens []string
	var cur strings.Builder
	var quote rune
	escaped := false
	for _, r := range cmd {
		if escaped {
			cur.WriteRune(r)
			escaped = false
			continue
		}
		if r == '\\' && quote != '\'' {
			escaped = true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
			continue
		}
		if r == '\'' || r == '"' {
			quote = r
			continue
		}
		if r == ' ' || r == '\t' || r == '\n' {
			if cur.Len() > 0 {
				tokens = append(tokens, cur.String())
				cur.Reset()
			}
			continue
		}
		cur.WriteRune(r)
	}
	if cur.Len() > 0 {
		tokens = append(tokens, cur.String())
	}
	return tokens
}

func unwrapSimpleLeadingCommand(tokens []string) []string {
	// Unwrap leading `cd <dir> && <cmd...>` or `VAR=val <cmd...>` or `bash -lc <cmd>`.
	i := 0
	for i < len(tokens) {
		if tokens[i] == "cd" && i+2 < len(tokens) && (tokens[i+2] == "&&" || tokens[i+2] == ";") {
			i += 3
			continue
		}
		if strings.Contains(tokens[i], "=") && !strings.HasPrefix(tokens[i], "-") && i+1 < len(tokens) {
			i++
			continue
		}
		if tokens[i] == "env" && i+1 < len(tokens) {
			i++
			continue
		}
		break
	}
	if i >= len(tokens) {
		return tokens
	}
	rest := tokens[i:]
	if len(rest) >= 3 && (filepath.Base(rest[0]) == "bash" || filepath.Base(rest[0]) == "sh") && (rest[1] == "-c" || rest[1] == "-lc") {
		if inner := splitSimpleShellTokens(rest[2]); len(inner) > 0 {
			return unwrapSimpleLeadingCommand(inner)
		}
	}
	return rest
}

func positionalShellArgs(args []string) []string {
	var out []string
	skipNext := false
	for _, a := range args {
		if skipNext {
			skipNext = false
			continue
		}
		if a == "&&" || a == "||" || a == "|" || a == ";" {
			break
		}
		if strings.HasPrefix(a, "-") {
			if a == "-n" || a == "-e" || a == "-f" || a == "-C" || a == "-A" || a == "-B" {
				skipNext = true
			}
			continue
		}
		out = append(out, a)
	}
	return out
}

func extractReadPathsFromShell(cwd, cmd string, args []string) []string {
	pos := positionalShellArgs(args)
	if cmd == "sed" && len(pos) >= 2 {
		// sed -n '1,20p' path
		pos = pos[1:]
	}
	var out []string
	for _, p := range pos {
		if strings.HasPrefix(p, ">") || strings.HasPrefix(p, "<") || p == "-" {
			continue
		}
		out = append(out, normalizeRelativePath(cwd, p))
	}
	return dedupeStrings(out)
}

func countLineDelta(oldStr, newStr string) (added, removed int) {
	oldLines := strings.Split(oldStr, "\n")
	newLines := strings.Split(newStr, "\n")
	oldSet := map[string]int{}
	for _, l := range oldLines {
		oldSet[l]++
	}
	for _, l := range newLines {
		if oldSet[l] > 0 {
			oldSet[l]--
		} else {
			added++
		}
	}
	for _, remain := range oldSet {
		removed += remain
	}
	return added, removed
}

func countLines(s string) int {
	if s == "" {
		return 0
	}
	return strings.Count(s, "\n") + 1
}

func dedupeStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

func nonEmptyLines(s string) []string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if t := strings.TrimSpace(l); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func nonEmptyStrings(vals ...string) []string {
	var out []string
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			out = append(out, v)
		}
	}
	return out
}

func formatExecutionCountErr(err error) string {
	if err == nil {
		return ""
	}
	return fmt.Sprintf("%s", redactDiagnostic(err.Error()))
}
