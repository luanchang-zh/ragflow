package service

import (
	"fmt"
	"net/url"
	"strings"
	"unicode/utf8"
)

const (
	MemoryExecutionFailureOutputMaxRunes = 512
	MemoryTurnStatusCompleted            = "completed"
	MemoryTurnStatusInterrupted          = "interrupted"
)

// MemoryExecutionItem is one structured, deterministic execution record inside
// a Hook turn. Allowed fields are validated strictly per Type.
type MemoryExecutionItem struct {
	Type        string   `json:"type"`
	Path        string   `json:"path,omitempty"`
	Paths       []string `json:"paths,omitempty"`
	FromPath    string   `json:"from_path,omitempty"`
	ToPath      string   `json:"to_path,omitempty"`
	Added       *int     `json:"added,omitempty"`
	Removed     *int     `json:"removed,omitempty"`
	Symbols     []string `json:"symbols,omitempty"`
	Query       string   `json:"query,omitempty"`
	Queries     []string `json:"queries,omitempty"`
	Scope       string   `json:"scope,omitempty"`
	URLs        []string `json:"urls,omitempty"`
	Command     string   `json:"command,omitempty"`
	Action      string   `json:"action,omitempty"`
	Branch      string   `json:"branch,omitempty"`
	Commit      string   `json:"commit,omitempty"`
	Status      string   `json:"status,omitempty"`
	ExitCode    *int     `json:"exit_code,omitempty"`
	Error       string   `json:"error,omitempty"`
	FailedTests []string `json:"failed_tests,omitempty"`
	Summary     string   `json:"summary,omitempty"`
	Output      string   `json:"output,omitempty"`
	Tool        string   `json:"tool,omitempty"`
	Task        string   `json:"task,omitempty"`
	AgentType   string   `json:"agent_type,omitempty"`
	Question    string   `json:"question,omitempty"`
	Decision    string   `json:"decision,omitempty"`
	RepeatCount int      `json:"repeat_count,omitempty"`
}

// MemoryTurnAttachment stores safe attachment metadata without binary payloads,
// base64 data URIs, or signed/temporary download URLs.
type MemoryTurnAttachment struct {
	Count    int    `json:"count,omitempty"`
	Filename string `json:"filename,omitempty"`
	MimeType string `json:"mime_type,omitempty"`
	Note     string `json:"note,omitempty"`
}

var executionAllowedFields = map[string]map[string]bool{
	"read":          {"path": true, "paths": true},
	"search":        {"query": true, "queries": true, "scope": true, "paths": true},
	"edit":          {"path": true, "added": true, "removed": true, "symbols": true},
	"create":        {"path": true, "added": true, "removed": true, "symbols": true},
	"delete":        {"path": true},
	"move":          {"from_path": true, "to_path": true},
	"build":         {"command": true, "status": true, "exit_code": true, "error": true, "failed_tests": true, "summary": true, "output": true, "repeat_count": true},
	"test":          {"command": true, "status": true, "exit_code": true, "error": true, "failed_tests": true, "summary": true, "output": true, "repeat_count": true},
	"git":           {"action": true, "command": true, "branch": true, "commit": true, "status": true, "exit_code": true, "error": true, "summary": true, "output": true, "repeat_count": true},
	"dependency":    {"command": true, "status": true, "exit_code": true, "error": true, "summary": true, "output": true, "repeat_count": true},
	"env_issue":     {"command": true, "status": true, "exit_code": true, "error": true, "summary": true, "output": true, "repeat_count": true},
	"web_search":    {"query": true, "queries": true, "urls": true},
	"mcp":           {"tool": true, "status": true, "summary": true, "error": true, "output": true, "repeat_count": true},
	"subagent":      {"task": true, "agent_type": true, "status": true, "summary": true},
	"user_decision": {"question": true, "decision": true},
	"tool":          {"tool": true, "status": true, "repeat_count": true},
}

var executionFactsGitActions = map[string]bool{
	"commit":      true,
	"branch":      true,
	"checkout":    true,
	"switch":      true,
	"merge":       true,
	"rebase":      true,
	"cherry-pick": true,
	"tag":         true,
	"reset":       true,
	"revert":      true,
	"push":        true,
	"pull":        true,
}

func validateMemoryRawWriteTurn(index int, t MemoryRawWriteTurn) *MemoryAgentError {
	if t.ConversationAt == "" {
		return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("messages[%d]: conversation_at is required.", index))
	}
	if _, err := NormalizeConversationAt(t.ConversationAt); err != nil {
		return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("messages[%d]: %s", index, err.Error()))
	}
	if !utf8.ValidString(t.UserInput) || !utf8.ValidString(t.AgentResponse) {
		return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("messages[%d]: text must be valid UTF-8.", index))
	}
	if t.ExecutionOmitted < 0 {
		return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("messages[%d]: execution_omitted must be non-negative.", index))
	}
	for i, att := range t.Attachments {
		if e := validateMemoryTurnAttachment(index, i, att); e != nil {
			return e
		}
	}
	for i, item := range t.Execution {
		if e := validateMemoryExecutionItem(index, i, item); e != nil {
			return e
		}
	}
	hasUserText := strings.TrimSpace(t.UserInput) != ""
	hasAttachments := len(t.Attachments) > 0
	if !hasUserText && !hasAttachments {
		return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("messages[%d]: user_input or reliable attachment metadata is required.", index))
	}
	switch t.TurnStatus {
	case "", MemoryTurnStatusCompleted:
		if strings.TrimSpace(t.AgentResponse) == "" {
			return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("messages[%d]: agent_response is required unless turn_status is interrupted.", index))
		}
	case MemoryTurnStatusInterrupted:
		if len(t.Execution) == 0 {
			return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("messages[%d]: interrupted turn requires at least one execution record.", index))
		}
	default:
		return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("messages[%d]: unsupported turn_status %q.", index, t.TurnStatus))
	}
	return nil
}

func validateMemoryTurnAttachment(turnIdx, attIdx int, att MemoryTurnAttachment) *MemoryAgentError {
	prefix := fmt.Sprintf("messages[%d].attachments[%d]", turnIdx, attIdx)
	if att.Count < 0 {
		return NewMemoryAgentInvalidArgumentError(prefix + ": count must be non-negative.")
	}
	for _, s := range []string{att.Filename, att.MimeType, att.Note} {
		if !utf8.ValidString(s) {
			return NewMemoryAgentInvalidArgumentError(prefix + ": must be valid UTF-8.")
		}
		if containsDisallowedAttachmentPayload(s) {
			return NewMemoryAgentInvalidArgumentError(prefix + ": binary, base64, or signed/temporary URLs are not allowed.")
		}
	}
	if att.Count == 0 && strings.TrimSpace(att.Filename) == "" && strings.TrimSpace(att.MimeType) == "" {
		return NewMemoryAgentInvalidArgumentError(prefix + ": requires count, filename, or mime_type.")
	}
	if strings.Contains(att.Filename, "://") {
		return NewMemoryAgentInvalidArgumentError(prefix + ": filename must not be a URL.")
	}
	return nil
}

func containsDisallowedAttachmentPayload(s string) bool {
	lower := strings.ToLower(s)
	if strings.Contains(lower, "data:") && strings.Contains(lower, ";base64,") {
		return true
	}
	if isSignedOrTemporaryURL(s) {
		return true
	}
	return false
}

func isSignedOrTemporaryURL(raw string) bool {
	lower := strings.ToLower(raw)
	if !strings.Contains(lower, "http://") && !strings.Contains(lower, "https://") {
		return false
	}
	for _, token := range []string{
		"x-amz-signature=", "x-amz-credential=", "x-amz-security-token=",
		"x-goog-signature=", "x-goog-credential=",
		"signature=", "sig=", "se=", "sp=", "sv=", "sas=",
		"presigned", "temp_url_sig=", "expires=",
	} {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

func validateMemoryExecutionItem(turnIdx, itemIdx int, item MemoryExecutionItem) *MemoryAgentError {
	prefix := fmt.Sprintf("messages[%d].execution[%d]", turnIdx, itemIdx)
	allowed, ok := executionAllowedFields[item.Type]
	if !ok {
		return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s: unsupported execution type %q.", prefix, item.Type))
	}

	present := map[string]bool{
		"path":         item.Path != "",
		"paths":        len(item.Paths) > 0,
		"from_path":    item.FromPath != "",
		"to_path":      item.ToPath != "",
		"added":        item.Added != nil,
		"removed":      item.Removed != nil,
		"symbols":      len(item.Symbols) > 0,
		"query":        item.Query != "",
		"queries":      len(item.Queries) > 0,
		"scope":        item.Scope != "",
		"urls":         len(item.URLs) > 0,
		"command":      item.Command != "",
		"action":       item.Action != "",
		"branch":       item.Branch != "",
		"commit":       item.Commit != "",
		"status":       item.Status != "",
		"exit_code":    item.ExitCode != nil,
		"error":        item.Error != "",
		"failed_tests": len(item.FailedTests) > 0,
		"summary":      item.Summary != "",
		"output":       item.Output != "",
		"tool":         item.Tool != "",
		"task":         item.Task != "",
		"agent_type":   item.AgentType != "",
		"question":     item.Question != "",
		"decision":     item.Decision != "",
		"repeat_count": item.RepeatCount != 0,
	}
	for field, isSet := range present {
		if isSet && !allowed[field] {
			return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s: field %q is not allowed for type %q.", prefix, field, item.Type))
		}
	}

	for _, s := range []string{
		item.Path, item.FromPath, item.ToPath, item.Query, item.Scope,
		item.Command, item.Action, item.Branch, item.Commit, item.Status,
		item.Error, item.Summary, item.Output, item.Tool, item.Task,
		item.AgentType, item.Question, item.Decision,
	} {
		if !utf8.ValidString(s) {
			return NewMemoryAgentInvalidArgumentError(prefix + ": string fields must be valid UTF-8.")
		}
	}
	for _, list := range [][]string{item.Paths, item.Symbols, item.Queries, item.URLs, item.FailedTests} {
		for _, s := range list {
			if !utf8.ValidString(s) || strings.TrimSpace(s) == "" {
				return NewMemoryAgentInvalidArgumentError(prefix + ": list entries must be non-empty valid UTF-8 strings.")
			}
		}
	}
	if item.Added != nil && *item.Added < 0 {
		return NewMemoryAgentInvalidArgumentError(prefix + ": added must be non-negative.")
	}
	if item.Removed != nil && *item.Removed < 0 {
		return NewMemoryAgentInvalidArgumentError(prefix + ": removed must be non-negative.")
	}
	if item.RepeatCount != 0 && item.RepeatCount < 2 {
		return NewMemoryAgentInvalidArgumentError(prefix + ": repeat_count must be at least 2 when set.")
	}
	if utf8.RuneCountInString(item.Output) > MemoryExecutionFailureOutputMaxRunes {
		return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s: output exceeds %d Unicode code points.", prefix, MemoryExecutionFailureOutputMaxRunes))
	}

	switch item.Type {
	case "read":
		if strings.TrimSpace(item.Path) == "" && len(item.Paths) == 0 {
			return NewMemoryAgentInvalidArgumentError(prefix + ": read requires path or paths.")
		}
	case "search":
		if strings.TrimSpace(item.Query) == "" && len(item.Queries) == 0 {
			return NewMemoryAgentInvalidArgumentError(prefix + ": search requires query or queries.")
		}
	case "edit", "create", "delete":
		if strings.TrimSpace(item.Path) == "" {
			return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s: %s requires path.", prefix, item.Type))
		}
	case "move":
		if strings.TrimSpace(item.FromPath) == "" || strings.TrimSpace(item.ToPath) == "" {
			return NewMemoryAgentInvalidArgumentError(prefix + ": move requires from_path and to_path.")
		}
	case "build", "test", "dependency":
		if strings.TrimSpace(item.Command) == "" || strings.TrimSpace(item.Status) == "" {
			return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s: %s requires command and status.", prefix, item.Type))
		}
	case "git":
		if strings.TrimSpace(item.Action) == "" {
			return NewMemoryAgentInvalidArgumentError(prefix + ": git requires action.")
		}
	case "env_issue":
		if strings.TrimSpace(item.Error) == "" && strings.TrimSpace(item.Summary) == "" {
			return NewMemoryAgentInvalidArgumentError(prefix + ": env_issue requires error or summary.")
		}
	case "web_search":
		if strings.TrimSpace(item.Query) == "" && len(item.Queries) == 0 && len(item.URLs) == 0 {
			return NewMemoryAgentInvalidArgumentError(prefix + ": web_search requires query, queries, or urls.")
		}
		for _, u := range item.URLs {
			parsed, err := url.Parse(u)
			if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || isSignedOrTemporaryURL(u) {
				return NewMemoryAgentInvalidArgumentError(prefix + ": web_search urls must be non-signed http(s) URLs.")
			}
		}
	case "mcp", "tool":
		if strings.TrimSpace(item.Tool) == "" || strings.TrimSpace(item.Status) == "" {
			return NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s: %s requires tool and status.", prefix, item.Type))
		}
	case "subagent":
		if strings.TrimSpace(item.Status) == "" || (strings.TrimSpace(item.Task) == "" && strings.TrimSpace(item.AgentType) == "" && strings.TrimSpace(item.Summary) == "") {
			return NewMemoryAgentInvalidArgumentError(prefix + ": subagent requires status and task, agent_type, or summary.")
		}
	case "user_decision":
		if strings.TrimSpace(item.Decision) == "" {
			return NewMemoryAgentInvalidArgumentError(prefix + ": user_decision requires decision.")
		}
	}
	return nil
}

// includeExecutionInFacts selects only the durable execution evidence allowed
// to enter Facts extraction, topic indexing, and same-session history context.
func includeExecutionInFacts(item MemoryExecutionItem) bool {
	switch item.Type {
	case "edit", "create", "delete", "move", "build", "test", "dependency", "user_decision":
		return true
	case "git":
		return executionFactsGitActions[strings.ToLower(strings.TrimSpace(item.Action))]
	case "env_issue":
		status := strings.ToLower(strings.TrimSpace(item.Status))
		return strings.TrimSpace(item.Error) != "" || status == "failed" || status == "error"
	default:
		return false
	}
}

func singleLineText(s string) string {
	s = strings.ReplaceAll(s, "\r\n", `\n`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	s = strings.ReplaceAll(s, "\r", `\n`)
	return s
}

func renderExecutionLine(item MemoryExecutionItem) string {
	var parts []string
	switch item.Type {
	case "read":
		paths := item.Paths
		if len(paths) == 0 && item.Path != "" {
			paths = []string{item.Path}
		}
		parts = append(parts, singleLineText(strings.Join(paths, ", ")))
	case "search":
		queries := item.Queries
		if len(queries) == 0 && item.Query != "" {
			queries = []string{item.Query}
		}
		if len(queries) > 0 {
			parts = append(parts, singleLineText(strings.Join(queries, ", ")))
		}
		if item.Scope != "" {
			parts = append(parts, "scope: "+singleLineText(item.Scope))
		}
		if len(item.Paths) > 0 {
			parts = append(parts, "paths: "+singleLineText(strings.Join(item.Paths, ", ")))
		}
	case "edit", "create":
		s := singleLineText(item.Path)
		if item.Added != nil || item.Removed != nil {
			added, removed := 0, 0
			if item.Added != nil {
				added = *item.Added
			}
			if item.Removed != nil {
				removed = *item.Removed
			}
			s += fmt.Sprintf(" (+%d/-%d)", added, removed)
		}
		parts = append(parts, s)
		if len(item.Symbols) > 0 {
			parts = append(parts, "symbols: "+singleLineText(strings.Join(item.Symbols, ", ")))
		}
	case "delete":
		parts = append(parts, singleLineText(item.Path))
	case "move":
		parts = append(parts, singleLineText(item.FromPath)+" -> "+singleLineText(item.ToPath))
	case "build", "test", "dependency":
		head := singleLineText(item.Status)
		if item.ExitCode != nil {
			head = fmt.Sprintf("%s (exit %d)", head, *item.ExitCode)
		}
		parts = append(parts, head+": "+singleLineText(item.Command))
		if len(item.FailedTests) > 0 {
			parts = append(parts, "failed_tests: "+singleLineText(strings.Join(item.FailedTests, ", ")))
		}
		if item.Error != "" {
			parts = append(parts, "error: "+singleLineText(item.Error))
		}
		if item.Summary != "" {
			parts = append(parts, "summary: "+singleLineText(item.Summary))
		}
		if item.Output != "" {
			parts = append(parts, "output: "+singleLineText(item.Output))
		}
	case "git":
		head := singleLineText(item.Action)
		if item.Status != "" {
			head += " (" + singleLineText(item.Status) + ")"
		}
		if item.ExitCode != nil {
			head += fmt.Sprintf(" [exit %d]", *item.ExitCode)
		}
		parts = append(parts, head)
		if item.Branch != "" {
			parts = append(parts, "branch: "+singleLineText(item.Branch))
		}
		if item.Commit != "" {
			parts = append(parts, "commit: "+singleLineText(item.Commit))
		}
		if item.Command != "" {
			parts = append(parts, "cmd: "+singleLineText(item.Command))
		}
		if item.Error != "" {
			parts = append(parts, "error: "+singleLineText(item.Error))
		}
		if item.Summary != "" {
			parts = append(parts, "summary: "+singleLineText(item.Summary))
		}
		if item.Output != "" {
			parts = append(parts, "output: "+singleLineText(item.Output))
		}
	case "env_issue":
		if item.Status != "" {
			s := singleLineText(item.Status)
			if item.ExitCode != nil {
				s += fmt.Sprintf(" (exit %d)", *item.ExitCode)
			}
			parts = append(parts, s)
		}
		if item.Command != "" {
			parts = append(parts, "cmd: "+singleLineText(item.Command))
		}
		if item.Error != "" {
			parts = append(parts, "error: "+singleLineText(item.Error))
		}
		if item.Summary != "" {
			parts = append(parts, "summary: "+singleLineText(item.Summary))
		}
		if item.Output != "" {
			parts = append(parts, "output: "+singleLineText(item.Output))
		}
	case "web_search":
		queries := item.Queries
		if len(queries) == 0 && item.Query != "" {
			queries = []string{item.Query}
		}
		if len(queries) > 0 {
			parts = append(parts, "queries: "+singleLineText(strings.Join(queries, ", ")))
		}
		if len(item.URLs) > 0 {
			parts = append(parts, "urls: "+singleLineText(strings.Join(item.URLs, ", ")))
		}
	case "mcp":
		parts = append(parts, singleLineText(item.Tool)+" ("+singleLineText(item.Status)+")")
		if item.Summary != "" {
			parts = append(parts, "summary: "+singleLineText(item.Summary))
		}
		if item.Error != "" {
			parts = append(parts, "error: "+singleLineText(item.Error))
		}
		if item.Output != "" {
			parts = append(parts, "output: "+singleLineText(item.Output))
		}
	case "subagent":
		label := singleLineText(item.AgentType)
		if label == "" {
			label = "subagent"
		}
		parts = append(parts, label+" ("+singleLineText(item.Status)+")")
		if item.Task != "" {
			parts = append(parts, "task: "+singleLineText(item.Task))
		}
		if item.Summary != "" {
			parts = append(parts, "result: "+singleLineText(item.Summary))
		}
	case "user_decision":
		if item.Question != "" {
			parts = append(parts, "question: "+singleLineText(item.Question))
		}
		parts = append(parts, "decision: "+singleLineText(item.Decision))
	case "tool":
		parts = append(parts, singleLineText(item.Tool)+" ("+singleLineText(item.Status)+")")
	}
	if item.RepeatCount >= 2 {
		parts = append(parts, fmt.Sprintf("repeated x%d", item.RepeatCount))
	}
	return fmt.Sprintf("[%s] %s", item.Type, strings.Join(parts, " | "))
}

func renderAttachmentsLine(attachments []MemoryTurnAttachment) string {
	parts := make([]string, 0, len(attachments))
	for _, att := range attachments {
		var details []string
		if att.Count > 0 {
			details = append(details, fmt.Sprintf("count=%d", att.Count))
		}
		if att.Filename != "" {
			details = append(details, singleLineText(att.Filename))
		}
		if att.MimeType != "" {
			details = append(details, singleLineText(att.MimeType))
		}
		if att.Note != "" {
			details = append(details, "note: "+singleLineText(att.Note))
		}
		if len(details) > 0 {
			parts = append(parts, strings.Join(details, ", "))
		}
	}
	return strings.Join(parts, "; ")
}

// renderTranscript renders every turn with its own timestamp, attachments,
// execution records, interruption status, and assistant response for Raw storage
// and full readback. Plain turns without PR4 fields keep the exact PR3 shape.
func renderTranscript(turns []MemoryTurn) string {
	lines := make([]string, 0, len(turns)*4)
	for _, turn := range turns {
		if when := strings.TrimSpace(turn.CreatedAt); when != "" {
			lines = append(lines, "Conversation time: "+when)
		}
		plain := len(turn.Execution) == 0 && turn.ExecutionOmitted == 0 && len(turn.Attachments) == 0 && turn.TurnStatus == ""
		if plain {
			lines = append(lines, "User Input: "+turn.UserInput, "Agent Response: "+turn.AgentResponse)
			continue
		}
		if strings.TrimSpace(turn.UserInput) != "" || len(turn.Attachments) == 0 {
			lines = append(lines, "User Input: "+turn.UserInput)
		}
		if len(turn.Attachments) > 0 {
			if rendered := renderAttachmentsLine(turn.Attachments); rendered != "" {
				lines = append(lines, "User Attachments: "+rendered)
			}
		}
		if len(turn.Execution) > 0 || turn.ExecutionOmitted > 0 {
			lines = append(lines, "Execution:")
			for _, item := range turn.Execution {
				lines = append(lines, "- "+renderExecutionLine(item))
			}
			if turn.ExecutionOmitted > 0 {
				lines = append(lines, fmt.Sprintf("- [omitted] %d execution item(s) omitted", turn.ExecutionOmitted))
			}
		}
		if turn.TurnStatus == MemoryTurnStatusInterrupted {
			lines = append(lines, "Turn Status: interrupted")
		}
		if turn.TurnStatus != MemoryTurnStatusInterrupted || strings.TrimSpace(turn.AgentResponse) != "" {
			lines = append(lines, "Agent Response: "+turn.AgentResponse)
		}
	}
	return strings.Join(lines, "\n")
}

// renderFactsTranscript renders turns for Facts extraction, evidence alignment,
// session topic indexing, and same-session history context. It filters out
// Raw-only execution items and attachment metadata while clearly separating
// user input, tool evidence, and assistant conclusions.
func renderFactsTranscript(turns []MemoryTurn) string {
	lines := make([]string, 0, len(turns)*4)
	for _, turn := range turns {
		if when := strings.TrimSpace(turn.CreatedAt); when != "" {
			lines = append(lines, "Conversation time: "+when)
		}
		plain := len(turn.Execution) == 0 && turn.ExecutionOmitted == 0 && len(turn.Attachments) == 0 && turn.TurnStatus == ""
		if plain {
			lines = append(lines, "User Input: "+turn.UserInput, "Agent Response: "+turn.AgentResponse)
			continue
		}
		if strings.TrimSpace(turn.UserInput) != "" {
			lines = append(lines, "User Input: "+turn.UserInput)
		}
		var evidence []string
		for _, item := range turn.Execution {
			if includeExecutionInFacts(item) {
				evidence = append(evidence, "- "+renderExecutionLine(item))
			}
		}
		if len(evidence) > 0 {
			lines = append(lines, "Tool Evidence:")
			lines = append(lines, evidence...)
		}
		if turn.TurnStatus == MemoryTurnStatusInterrupted {
			lines = append(lines, "Turn Status: interrupted")
		}
		if turn.TurnStatus != MemoryTurnStatusInterrupted || strings.TrimSpace(turn.AgentResponse) != "" {
			lines = append(lines, "Agent Response: "+turn.AgentResponse)
		}
	}
	return strings.Join(lines, "\n")
}

// filterRenderedTranscriptForFacts is a safety fallback used only when a prior
// session row lacks raw_input_json. It strips Raw-only execution entries and
// attachment metadata lines from a rendered transcript.
func filterRenderedTranscriptForFacts(rendered string) string {
	lines := strings.Split(rendered, "\n")
	out := make([]string, 0, len(lines))
	inExec := false
	var keptExec []string
	flushExec := func() {
		if len(keptExec) > 0 {
			out = append(out, "Tool Evidence:")
			out = append(out, keptExec...)
		}
		keptExec = nil
		inExec = false
	}
	for _, line := range lines {
		if inExec {
			if strings.HasPrefix(line, "- [") {
				if isFactsExecutionBullet(line) {
					keptExec = append(keptExec, line)
				}
				continue
			}
			flushExec()
		}
		if line == "Execution:" {
			inExec = true
			continue
		}
		if strings.HasPrefix(line, "User Attachments: ") {
			continue
		}
		out = append(out, line)
	}
	if inExec {
		flushExec()
	}
	return strings.Join(out, "\n")
}

func isFactsExecutionBullet(line string) bool {
	if !strings.HasPrefix(line, "- [") {
		return false
	}
	end := strings.Index(line[3:], "]")
	if end < 0 {
		return false
	}
	kind := line[3 : 3+end]
	rest := strings.TrimSpace(line[3+end+1:])
	switch kind {
	case "edit", "create", "delete", "move", "build", "test", "dependency", "user_decision":
		return true
	case "git":
		action := strings.Fields(rest)
		if len(action) == 0 {
			return false
		}
		return executionFactsGitActions[strings.ToLower(action[0])]
	case "env_issue":
		lower := strings.ToLower(rest)
		return strings.Contains(lower, "error:") || strings.HasPrefix(lower, "failed") || strings.HasPrefix(lower, "error")
	default:
		return false
	}
}
