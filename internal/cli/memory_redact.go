package cli

import (
	"path/filepath"
	"regexp"
	"strings"

	"ragflow/internal/service"
)

const memoryRedactedPlaceholder = "[REDACTED]"

var (
	rePrivateKeyBlock    = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	rePrivateKeyUnclosed = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*$`)
	reConnStringPass     = regexp.MustCompile(`(?i)\b((?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis|rediss|amqp|amqps|mssql|sqlserver)://[^:/@\s]*:)([^@\s]+)(@)`)
	reMySQLGoDSNPass     = regexp.MustCompile(`\b([A-Za-z0-9._-]+:)([^@\s:/]+)(@(?:tcp|unix)\([^)]*\)/)`)
	reAuthHeader         = regexp.MustCompile(`(?i)((?:authorization|proxy-authorization)\s*[:=]\s*(?:bearer|basic|token|apikey)\s+)([^\s"',;}{]+)`)
	reBearerToken        = regexp.MustCompile(`(?i)\b(bearer\s+)([A-Za-z0-9._~+/=-]{12,})`)
	reKnownAPIKeys       = regexp.MustCompile(`\b(?:ragflow-[A-Za-z0-9_-]{12,}|sk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AIza[0-9A-Za-z_-]{20,}|(?:AKIA|ASIA)[0-9A-Z]{16}|xox[baprs]-[0-9A-Za-z-]{10,}|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,})\b`)
	// Quoted password/secret/api_key values in JSON, YAML, TOML, or code literals.
	reQuotedSecretField = regexp.MustCompile(`(?i)("(?:password|passwd|pwd|api[_-]?key|secret[_-]?key|client[_-]?secret|access[_-]?token|auth[_-]?token|private[_-]?key|db[_-]?pass(?:word)?|token)"\s*:\s*")([^"\n]{3,})(")`)
	reSingleQuotedField = regexp.MustCompile(`(?i)((?:password|passwd|pwd|api[_-]?key|secret[_-]?key|client[_-]?secret|access[_-]?token|auth[_-]?token|private[_-]?key|db[_-]?pass(?:word)?)\s*[:=]\s*')([^'\n]{3,})(')`)
	// Unquoted env/YAML/CLI flag secret assignments (e.g., DB_PASSWORD=foo, --password=bar, api_key: secret123).
	// Explicitly excludes code expressions containing dots/parens/brackets/spaces or empty/placeholder values.
	reAssignSecretField = regexp.MustCompile(`(?i)((?:^|[\s,;{])(?:--)?(?:[A-Z0-9_]*_)?(?:password|passwd|pwd|api[_-]?key|secret[_-]?key|client[_-]?secret|access[_-]?token|auth[_-]?token|private[_-]?key|db[_-]?pass(?:word)?)\s*(?:=|:)\s*")([^"\n]{3,})(")`)
	reBareSecretAssign  = regexp.MustCompile(`(?i)((?:^|[\s,;{])(?:--)?(?:[A-Z0-9_]*_)?(?:password|passwd|pwd|api[_-]?key|secret[_-]?key|client[_-]?secret|access[_-]?token|auth[_-]?token|private[_-]?key|db[_-]?pass(?:word)?)\s*(?:=|:)\s*)([^\s"',;}{()\[\]]{4,})`)
	reCLISpaceSecret    = regexp.MustCompile(`(?i)(--(?:password|passwd|api-key|apikey|token|secret)\s+)([^\s"'-][^\s"']{3,})`)
	reSignedURLQuery    = regexp.MustCompile(`(?i)https?://[^\s"'<>]*(?:x-amz-signature=|x-amz-credential=|x-amz-security-token=|x-goog-signature=|x-goog-credential=|signature=|sig=|se=|sp=|sv=|sas=|temp_url_sig=|expires=|presigned)[^\s"'<>]*`)
	reDataURIBase64     = regexp.MustCompile(`(?i)data:[^\s"'<>]*;base64,[A-Za-z0-9+/=_-]*`)
	reSecretMapKey      = regexp.MustCompile(`(?i)^(?:.*_)?(?:password|passwd|pwd|api[_-]?key|apikey|secret|secret[_-]?key|client[_-]?secret|access[_-]?token|auth[_-]?token|private[_-]?key|authorization|token|db[_-]?pass(?:word)?)$`)
)

// redactMemoryText deterministically replaces high-confidence credentials and
// explicit secret fields with [REDACTED] while keeping ordinary code and logs.
func redactMemoryText(s string) string {
	if s == "" {
		return ""
	}
	out := rePrivateKeyBlock.ReplaceAllString(s, memoryRedactedPlaceholder)
	out = rePrivateKeyUnclosed.ReplaceAllString(out, memoryRedactedPlaceholder)
	out = reConnStringPass.ReplaceAllString(out, "${1}"+memoryRedactedPlaceholder+"${3}")
	out = reMySQLGoDSNPass.ReplaceAllString(out, "${1}"+memoryRedactedPlaceholder+"${3}")
	out = reAuthHeader.ReplaceAllString(out, "${1}"+memoryRedactedPlaceholder)
	out = reBearerToken.ReplaceAllString(out, "${1}"+memoryRedactedPlaceholder)
	out = reKnownAPIKeys.ReplaceAllString(out, memoryRedactedPlaceholder)
	out = reQuotedSecretField.ReplaceAllString(out, "${1}"+memoryRedactedPlaceholder+"${3}")
	out = reSingleQuotedField.ReplaceAllString(out, "${1}"+memoryRedactedPlaceholder+"${3}")
	out = reAssignSecretField.ReplaceAllString(out, "${1}"+memoryRedactedPlaceholder+"${3}")
	out = reBareSecretAssign.ReplaceAllStringFunc(out, func(match string) string {
		sub := reBareSecretAssign.FindStringSubmatch(match)
		if len(sub) != 3 {
			return match
		}
		prefix, val := sub[1], sub[2]
		if looksLikeCodeIdentifierOrPlaceholder(val) {
			return match
		}
		return prefix + memoryRedactedPlaceholder
	})
	out = reCLISpaceSecret.ReplaceAllString(out, "${1}"+memoryRedactedPlaceholder)
	return out
}

func looksLikeCodeIdentifierOrPlaceholder(val string) bool {
	lower := strings.ToLower(strings.TrimSpace(val))
	if lower == "[redacted]" || lower == "true" || lower == "false" || lower == "nil" || lower == "null" || lower == "none" {
		return true
	}
	// Preserve Go/code member expressions like req.Password, cfg.APIKey, os.Getenv(...), $VAR, ${VAR}.
	if strings.HasPrefix(val, "$") || strings.Contains(val, ".") && isDottedIdentifier(val) {
		return true
	}
	return false
}

func isDottedIdentifier(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) < 2 {
		return false
	}
	for _, p := range parts {
		if p == "" {
			return false
		}
		for i, r := range p {
			isLetter := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
			isDigit := r >= '0' && r <= '9'
			if i == 0 && !isLetter {
				return false
			}
			if !isLetter && !isDigit {
				return false
			}
		}
	}
	return true
}

func redactAndTruncate(s string, maxRunes int) string {
	return truncateRunes(strings.TrimSpace(redactMemoryText(s)), maxRunes)
}

func redactAttachmentText(s string) string {
	out := redactMemoryText(s)
	out = reDataURIBase64.ReplaceAllString(out, memoryRedactedPlaceholder)
	out = reSignedURLQuery.ReplaceAllString(out, memoryRedactedPlaceholder)
	return out
}

func redactAnyMap(m map[string]any) map[string]any {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if reSecretMapKey.MatchString(strings.TrimSpace(k)) {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" && !looksLikeCodeIdentifierOrPlaceholder(s) {
				out[k] = memoryRedactedPlaceholder
				continue
			}
		}
		out[k] = redactAnyValue(v)
	}
	return out
}

func redactAnyValue(v any) any {
	switch tv := v.(type) {
	case string:
		return redactAttachmentText(tv)
	case map[string]any:
		return redactAnyMap(tv)
	case []any:
		out := make([]any, len(tv))
		for i, elem := range tv {
			out[i] = redactAnyValue(elem)
		}
		return out
	default:
		return v
	}
}

func redactDiagnostic(s string) string {
	out := redactAttachmentText(s)
	out = strings.ReplaceAll(out, "\r\n", " ")
	out = strings.ReplaceAll(out, "\n", " ")
	return truncateRunes(strings.TrimSpace(out), 300)
}

func redactExecutionItem(item service.MemoryExecutionItem) service.MemoryExecutionItem {
	item.Path = redactMemoryText(item.Path)
	item.FromPath = redactMemoryText(item.FromPath)
	item.ToPath = redactMemoryText(item.ToPath)
	item.Query = redactMemoryText(item.Query)
	item.Scope = redactMemoryText(item.Scope)
	item.Command = redactMemoryText(item.Command)
	item.Branch = redactMemoryText(item.Branch)
	item.Commit = redactMemoryText(item.Commit)
	item.Error = redactMemoryText(item.Error)
	item.Summary = redactMemoryText(item.Summary)
	item.Output = truncateRunes(redactMemoryText(item.Output), service.MemoryExecutionFailureOutputMaxRunes)
	item.Tool = redactMemoryText(item.Tool)
	item.Task = redactMemoryText(item.Task)
	item.Question = redactMemoryText(item.Question)
	item.Decision = redactMemoryText(item.Decision)
	for i := range item.Paths {
		item.Paths[i] = redactMemoryText(item.Paths[i])
	}
	for i := range item.Symbols {
		item.Symbols[i] = redactMemoryText(item.Symbols[i])
	}
	for i := range item.Queries {
		item.Queries[i] = redactMemoryText(item.Queries[i])
	}
	for i := range item.FailedTests {
		item.FailedTests[i] = redactMemoryText(item.FailedTests[i])
	}
	var safeURLs []string
	for _, u := range item.URLs {
		if !reSignedURLQuery.MatchString(u) && !reDataURIBase64.MatchString(u) {
			safeURLs = append(safeURLs, redactMemoryText(u))
		}
	}
	item.URLs = safeURLs
	return item
}

func redactTurnAttachment(att service.MemoryTurnAttachment) service.MemoryTurnAttachment {
	att.Filename = safeAttachmentFilename(att.Filename)
	att.MimeType = strings.TrimSpace(redactAttachmentText(att.MimeType))
	att.Note = strings.TrimSpace(redactAttachmentText(att.Note))
	return att
}

func safeAttachmentFilename(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || strings.Contains(s, "://") || reDataURIBase64.MatchString(s) || reSignedURLQuery.MatchString(s) {
		return ""
	}
	s = filepath.Base(filepath.Clean(s))
	if s == "." || s == "/" || s == string(filepath.Separator) {
		return ""
	}
	return redactMemoryText(s)
}

func normalizeRelativePath(cwd, raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" {
		return ""
	}
	p = strings.Trim(p, `"'`)
	if cwd != "" && filepath.IsAbs(p) {
		if rel, err := filepath.Rel(cwd, p); err == nil && rel != "" && !strings.HasPrefix(rel, "..") {
			return filepath.ToSlash(filepath.Clean(rel))
		}
	}
	return filepath.ToSlash(filepath.Clean(p))
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}
