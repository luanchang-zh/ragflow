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

package hook

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

const truncationMarker = "...[truncated]..."

var (
	privateKey   = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`)
	dsn          = regexp.MustCompile(`(?i)((?:[a-z][a-z0-9+.-]*://[^/@:\s]*|\b[\w.-]+):)[^@\s]+(@(?:tcp\(|unix\(|[\w.:-]+))`)
	bearer       = regexp.MustCompile(`(?i)\b((?:bearer|basic)\s+)[^\s"',;}{<>]+`)
	key          = regexp.MustCompile(`\b(?:ragflow-[\w-]{12,}|sk-[\w-]{16,}|gh[pousr]_[a-zA-Z0-9]{20,}|github_pat_[\w]{20,}|AIza[\w-]{20,}|(?:AKIA|ASIA)[0-9A-Z]{16}|xox[baprs]-[\w-]{10,}|eyJ[\w-]{10,}\.[\w-]{10,}\.[\w-]{10,})`)
	cookieHeader = regexp.MustCompile(`(?i)(\bcookie[ \t]*:[ \t]*)[^\r\n]+`)
	credential   = regexp.MustCompile(`(?i)((?:\b|--)(?:[\w-]+[_-])?(?:password|passwd|pwd|api[_-]?key|secret|secret[_-]?key|client[_-]?secret|access[_-]?token|auth[_-]?token|refresh[_-]?token|private[_-]?key|db[_-]?pass|token|credential|authorization|cookie|signature|sig|security[_-]?token)["']?\s*[:=]\s*|--(?:password|passwd|api-key|apikey|token|secret)\s+)(?:"(?:\\.|[^"\\])*"|'[^']*'|[^\s"',;}{&]+)`)
	encoded      = regexp.MustCompile(`(?i)data:[^\s"'<>]*;base64,[a-z0-9+/=_-]*|[a-z0-9+/=_-]{32,}`)
)

// Keep ordinary URL parameters and original whitespace in captured evidence.
// The common log redactor removes every URL query and fragment.
func sanitizeText(s string) string {
	if s == "" {
		return ""
	}
	s = strings.ToValidUTF8(s, "[binary omitted]")
	if strings.ContainsAny(s, "\x00\x01\x02\x03\x04\x05\x06\x07") {
		lines := strings.Split(s, "\n")
		for i, line := range lines {
			if strings.ContainsAny(line, "\x00\x01\x02\x03\x04\x05\x06\x07") {
				lines[i] = "[binary omitted]"
			}
		}
		s = strings.Join(lines, "\n")
	}
	if strings.Contains(s, "PRIVATE KEY") {
		s = privateKey.ReplaceAllString(s, "[REDACTED]")
	}
	if strings.Contains(s, "@") {
		s = dsn.ReplaceAllString(s, "${1}[REDACTED]${2}")
	}
	s = bearer.ReplaceAllString(s, "${1}[REDACTED]")
	if strings.ContainsAny(s, ":=") || strings.Contains(s, "--") {
		s = cookieHeader.ReplaceAllString(s, "${1}[REDACTED]")
		s = credential.ReplaceAllString(s, "${1}[REDACTED]")
	}
	s = key.ReplaceAllString(s, "[REDACTED]")
	return encoded.ReplaceAllStringFunc(s, func(raw string) string {
		if len(raw) >= 256 || strings.EqualFold(raw[:5], "data:") {
			return "[encoded data omitted]"
		}
		return raw
	})
}

func truncateHeadTail(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:(n+1)/2]) + truncationMarker + string(r[len(r)-n/2:])
}
