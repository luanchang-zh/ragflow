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
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	memorypkg "ragflow/internal/memory"
)

type memoryCLIConnection struct {
	BaseURL      string
	APIKey       string
	ControlToken string
	InstanceID   string
	Local        bool
}

func runMemorySearchCLI(args []string, _ string, _ bool, stdout, stderr io.Writer, env MemoryCLIEnv, fixedTypes []string) int {
	var (
		limit        int
		previewChars int
		filterHost   string
		agentID      string
		sessionID    string
		userID       string
		format       = "plain"
		queryParts   []string
	)
	for i := 0; i < len(args); i++ {
		name, val, hasInline := strings.Cut(args[i], "=")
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
			printMemoryAgentCLIUsage(stdout)
			return 0
		case "--limit":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --limit requires an integer.")
				return 2
			}
			n, convErr := parseStrictInt(v)
			if convErr != nil || n < 1 || n > memorypkg.MaxLimit {
				fmt.Fprintln(stderr, "Error: --limit must be between 1 and 100.")
				return 2
			}
			limit = n
		case "--preview-chars":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --preview-chars requires an integer.")
				return 2
			}
			n, convErr := parseStrictInt(v)
			if convErr != nil || n < 1 {
				fmt.Fprintln(stderr, "Error: --preview-chars must be a positive integer.")
				return 2
			}
			previewChars = n
		case "--output":
			v, ok := nextVal()
			if !ok || (v != "json" && v != "plain" && v != "text") {
				fmt.Fprintln(stderr, "Error: --output must be json or plain.")
				return 2
			}
			format = v
		case "--filter-host":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --filter-host requires a host.")
				return 2
			}
			canonical, hostErr := memorypkg.NormalizeHost(v)
			if hostErr != nil {
				fmt.Fprintln(stderr, "Error: "+hostErr.Message)
				return 2
			}
			filterHost = canonical
		case "--agent-id":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --agent-id requires a value.")
				return 2
			}
			agentID = strings.TrimSpace(v)
		case "--session-id":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --session-id requires a value.")
				return 2
			}
			sessionID = strings.TrimSpace(v)
		case "--user-id":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --user-id requires a value.")
				return 2
			}
			userID = strings.TrimSpace(v)
		default:
			if strings.HasPrefix(name, "-") {
				fmt.Fprintf(stderr, "Error: unknown search flag %q.\n", name)
				return 2
			}
			queryParts = append(queryParts, args[i])
		}
	}
	target, conn, code := resolveMemoryCLIConnection(env, stderr)
	if code != 0 {
		return code
	}
	query := strings.Join(queryParts, " ")
	if limit <= 0 {
		limit = memorypkg.DefaultLimit
	}
	if previewChars <= 0 {
		previewChars = memorypkg.DefaultPreviewChars
	}
	body := map[string]any{
		"types": append([]string(nil), fixedTypes...),
		"query": query,
		"limit": limit,
	}
	for _, kind := range fixedTypes {
		if kind == memorypkg.MessageTypeRaw {
			body["raw_agent_chars"] = 0
			break
		}
	}
	if filterHost != "" {
		body["host"] = filterHost
	}
	if agentID != "" {
		body["agent_id"] = agentID
	}
	if sessionID != "" {
		body["session_id"] = sessionID
	}
	if userID != "" {
		body["user_id"] = userID
	}
	encoded, _ := json.Marshal(body)
	endpoint := strings.TrimRight(conn.BaseURL, "/") + "/api/v1/memories/" + url.PathEscape(target.MemoryID) + "/retrieve"
	data, cliErr := doMemoryCLIRequest(env, http.MethodPost, endpoint, conn, encoded)
	if cliErr != nil {
		writeMemoryCLIError(stdout, stderr, cliErr)
		return 1
	}
	resp, parseErr := parseMemoryCLISearchResponse(data, query, previewChars)
	if parseErr != nil {
		fmt.Fprintf(stderr, "Error: malformed search response: %s\n", memorypkg.RedactDiagnostic(parseErr.Error()))
		return 1
	}
	if format == "json" {
		encodedResp, _ := json.Marshal(resp)
		fmt.Fprintln(stdout, string(encodedResp))
		return 0
	}
	if len(resp.Results) == 0 {
		fmt.Fprintln(stdout, "No matching records.")
		return 0
	}
	for _, item := range resp.Results {
		fmt.Fprintf(stdout, "[%s] %s valid_at=%s\n%s\n", item.Type, item.ID, item.ValidAt, item.Content)
	}
	return 0
}

func runMemoryReadRecordCLI(args []string, _ string, _ bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	var format = "plain"
	var positional []string
	for i := 0; i < len(args); i++ {
		name, val, hasInline := strings.Cut(args[i], "=")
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
			printMemoryAgentCLIUsage(stdout)
			return 0
		case "--output":
			v, ok := nextVal()
			if !ok || (v != "json" && v != "plain" && v != "text") {
				fmt.Fprintln(stderr, "Error: --output must be json or plain.")
				return 2
			}
			format = v
		default:
			if strings.HasPrefix(name, "-") {
				fmt.Fprintf(stderr, "Error: unknown read-record flag %q.\n", name)
				return 2
			}
			positional = append(positional, args[i])
		}
	}
	if len(positional) != 1 || strings.TrimSpace(positional[0]) == "" {
		fmt.Fprintln(stderr, "Error: read-record requires a record id.")
		return 2
	}
	target, conn, code := resolveMemoryCLIConnection(env, stderr)
	if code != 0 {
		return code
	}
	recordID := strings.TrimSpace(positional[0])
	endpoint := strings.TrimRight(conn.BaseURL, "/") + "/api/v1/messages/" + target.MemoryID + ":" + url.PathEscape(recordID) + "/content"
	data, cliErr := doMemoryCLIRequest(env, http.MethodGet, endpoint, conn, nil)
	if cliErr != nil {
		writeMemoryCLIError(stdout, stderr, cliErr)
		return 1
	}
	rec, recErr := parseMemoryCLIRecord(data, recordID)
	if recErr != nil {
		writeMemoryCLIError(stdout, stderr, recErr)
		return 1
	}
	if format == "json" {
		encodedResp, _ := json.Marshal(rec)
		fmt.Fprintln(stdout, string(encodedResp))
		return 0
	}
	fmt.Fprintf(stdout, "[%s] %s valid_at=%s\n%s\n", rec.Type, rec.ID, rec.ValidAt, rec.Content)
	return 0
}

func parseMemoryCLISearchResponse(data json.RawMessage, query string, previewChars int) (*memorypkg.SearchResponse, error) {
	var rows []map[string]any
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, err
	}
	resp := &memorypkg.SearchResponse{Results: make([]memorypkg.SearchItem, 0, len(rows))}
	for _, row := range rows {
		item, ok := memoryCLISearchItem(row, query, previewChars)
		if ok {
			resp.Results = append(resp.Results, item)
		}
	}
	return resp, nil
}

func parseMemoryCLIRecord(data json.RawMessage, fallbackID string) (*memorypkg.Record, *memoryCLIError) {
	var row map[string]any
	if err := json.Unmarshal(data, &row); err != nil || row == nil {
		if err != nil {
			return nil, &memoryCLIError{Code: memorypkg.ErrUnavailable, Message: "invalid server response", Retryable: true}
		}
		return nil, &memoryCLIError{Code: memorypkg.ErrNotFound, Message: memorypkg.NotFound().Message}
	}
	if !memoryCLIRowVisible(row) {
		return nil, &memoryCLIError{Code: memorypkg.ErrNotFound, Message: memorypkg.NotFound().Message}
	}
	kind := memoryCLIRecordType(row)
	if kind == "" {
		return nil, &memoryCLIError{Code: memorypkg.ErrNotFound, Message: memorypkg.NotFound().Message}
	}
	id := memoryCLIRecordID(row)
	if id == "" {
		id = strings.TrimSpace(fallbackID)
	}
	rec := &memorypkg.Record{
		ID:        id,
		Type:      kind,
		Content:   memoryCLIString(row["content"]),
		ValidAt:   memoryCLITimestamp(row, "valid_at", "mentioned_at"),
		InvalidAt: memoryCLINullableTimestamp(row["invalid_at"]),
	}
	if kind == memorypkg.RecordTypeRaw {
		rec.Origin = memoryCLIOrigin(row)
	} else if kind == memorypkg.RecordTypeFact {
		rec.SourceIDs = memoryCLIFactSourceIDs(row)
	} else {
		rec.Sources = memoryCLIObservationSources(row)
	}
	return rec, nil
}

func memoryCLISearchItem(row map[string]any, query string, previewChars int) (memorypkg.SearchItem, bool) {
	if row == nil {
		return memorypkg.SearchItem{}, false
	}
	kind := memoryCLIRecordType(row)
	if kind == "" {
		return memorypkg.SearchItem{}, false
	}
	id := memoryCLIRecordID(row)
	if id == "" {
		return memorypkg.SearchItem{}, false
	}
	content := memoryCLIString(row["content"])
	preview, truncated := memorypkg.PreviewContent(content, query, previewChars)
	item := memorypkg.SearchItem{
		ID:        id,
		Type:      kind,
		Content:   preview,
		ValidAt:   memoryCLITimestamp(row, "valid_at", "mentioned_at"),
		InvalidAt: memoryCLINullableTimestamp(row["invalid_at"]),
		Truncated: truncated,
	}
	switch kind {
	case memorypkg.RecordTypeRaw:
		item.Origin = memoryCLIOrigin(row)
	case memorypkg.RecordTypeFact:
		item.SourceIDs = memoryCLIFactSourceIDs(row)
	case memorypkg.RecordTypeObservation:
		item.Sources = memoryCLIObservationSources(row)
	}
	return item, true
}

func memoryCLIRecordType(row map[string]any) string {
	switch strings.ToLower(strings.TrimSpace(memoryCLIString(row["message_type"]))) {
	case memorypkg.MessageTypeRaw:
		return memorypkg.RecordTypeRaw
	case memorypkg.MessageTypeFacts:
		return memorypkg.RecordTypeFact
	case memorypkg.MessageTypeObservation:
		return memorypkg.RecordTypeObservation
	default:
		return ""
	}
}

func memoryCLIRecordID(row map[string]any) string {
	for _, key := range []string{"message_id", "id"} {
		value, ok := row[key]
		if !ok || value == nil {
			continue
		}
		switch typed := value.(type) {
		case string:
			if id := strings.TrimSpace(typed); id != "" && id != "0" {
				return id
			}
		case float64:
			if typed > 0 {
				return strconv.FormatInt(int64(typed), 10)
			}
		case int64:
			if typed > 0 {
				return strconv.FormatInt(typed, 10)
			}
		case int:
			if typed > 0 {
				return strconv.Itoa(typed)
			}
		}
	}
	return ""
}

func memoryCLIString(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	case float64:
		if typed == float64(int64(typed)) {
			return strconv.FormatInt(int64(typed), 10)
		}
		return strconv.FormatFloat(typed, 'f', -1, 64)
	default:
		return fmt.Sprint(typed)
	}
}

func memoryCLIOrigin(row map[string]any) string {
	for _, key := range []string{"origin", "origin_kwd"} {
		switch strings.ToLower(strings.TrimSpace(memoryCLIString(row[key]))) {
		case memorypkg.OriginHook:
			return memorypkg.OriginHook
		case "agent":
			return "agent"
		}
	}
	return memorypkg.OriginUnknown
}

func memoryCLITimestamp(row map[string]any, keys ...string) string {
	for _, key := range keys {
		value := strings.TrimSpace(memoryCLIString(row[key]))
		if value == "" || strings.EqualFold(value, "None") {
			continue
		}
		if parsed, err := memorypkg.ParseTimestamp(value); err == nil {
			return parsed.Format("2006-01-02 15:04:05")
		}
		return value
	}
	return ""
}

func memoryCLINullableTimestamp(value any) *string {
	text := strings.TrimSpace(memoryCLIString(value))
	if text == "" || strings.EqualFold(text, "None") {
		return nil
	}
	if parsed, err := memorypkg.ParseTimestamp(text); err == nil {
		text = parsed.Format("2006-01-02 15:04:05")
	}
	return &text
}

func memoryCLIRowVisible(row map[string]any) bool {
	if stamp := strings.TrimSpace(memoryCLIString(row["forget_at"])); stamp != "" && !strings.EqualFold(stamp, "None") {
		return false
	}
	status, ok := row["status"]
	if !ok || status == nil {
		return true
	}
	switch typed := status.(type) {
	case bool:
		return typed
	case string:
		return typed == "1" || strings.EqualFold(typed, "true")
	default:
		return memoryCLIString(status) != "0" && !strings.EqualFold(memoryCLIString(status), "false")
	}
}

func memoryCLIRowMeta(row map[string]any) map[string]any {
	switch typed := row["meta"].(type) {
	case map[string]any:
		return typed
	case string:
		var meta map[string]any
		if json.Unmarshal([]byte(strings.TrimSpace(typed)), &meta) == nil {
			return meta
		}
	}
	return nil
}

func memoryCLIFactSourceIDs(row map[string]any) []string {
	seen := map[string]bool{}
	out := []string{}
	add := func(value any) {
		id := strings.TrimSpace(memoryCLIString(value))
		if id == "" || id == "0" || strings.EqualFold(id, "None") || seen[id] {
			return
		}
		seen[id] = true
		out = append(out, id)
	}
	if sources, ok := row["sources"].([]any); ok {
		for _, item := range sources {
			if source, ok := item.(map[string]any); ok {
				add(source["raw_message_id"])
			}
		}
	}
	if ids, ok := row["source_ids"].([]any); ok {
		for _, id := range ids {
			add(id)
		}
	}
	add(row["source_id"])
	if meta := memoryCLIRowMeta(row); meta != nil {
		if sources, ok := meta["sources"].([]any); ok {
			for _, item := range sources {
				if source, ok := item.(map[string]any); ok {
					add(source["raw_message_id"])
				}
			}
		}
		if ids, ok := meta["source_ids"].([]any); ok {
			for _, id := range ids {
				add(id)
			}
		}
	}
	return out
}

func memoryCLIObservationSources(row map[string]any) []memorypkg.ObservationSource {
	seen := map[string]bool{}
	out := []memorypkg.ObservationSource{}
	add := func(factID, rawID string, invalidAt *string) {
		factID = strings.TrimSpace(factID)
		if factID == "" || factID == "0" || strings.EqualFold(factID, "None") || seen[factID] {
			return
		}
		seen[factID] = true
		out = append(out, memorypkg.ObservationSource{FactID: factID, RawID: strings.TrimSpace(rawID), InvalidAt: invalidAt})
	}
	if sources, ok := row["sources"].([]any); ok {
		for _, item := range sources {
			source, ok := item.(map[string]any)
			if !ok {
				continue
			}
			add(memoryCLIString(source["fact_id"]), memoryCLIString(source["raw_id"]), memoryCLINullableTimestamp(source["invalid_at"]))
		}
	}
	if meta := memoryCLIRowMeta(row); meta != nil {
		if ids, ok := meta["source_ids"].([]any); ok {
			for _, id := range ids {
				add(memoryCLIString(id), "", nil)
			}
		}
	}
	return out
}

// resolveMemoryCLIConnection reads only the trusted local config selected by the
// desktop/host binding and discovers the running local desktop instance. The
// model cannot choose a target, URL or credential through CLI arguments.
func resolveMemoryCLIConnection(env MemoryCLIEnv, stderr io.Writer) (memorypkg.HostTarget, memoryCLIConnection, int) {
	dir, dirErr := env.userConfigDir()
	if dirErr != nil || strings.TrimSpace(dir) == "" {
		fmt.Fprintln(stderr, "Error: cannot resolve the trusted local Agent Memory config directory.")
		return memorypkg.HostTarget{}, memoryCLIConnection{}, 1
	}
	configPath := filepath.Join(filepath.Clean(dir), "ragflow", "agent-memory", "config.json")
	cfg, err := loadMemoryConfig(configPath)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(err.Error()))
		return memorypkg.HostTarget{}, memoryCLIConnection{}, 2
	}
	// Read commands never accept a model-supplied config path or host override:
	// they use the current shared selection directly. With a trusted
	// default_host that host wins; without one, multiple readable hosts are
	// accepted only while they point at the same memory, otherwise recall fails
	// closed instead of guessing.
	target, targetCode := resolveSharedReadTarget(cfg, env, stderr)
	if targetCode != 0 {
		return memorypkg.HostTarget{}, memoryCLIConnection{}, targetCode
	}
	if strings.TrimSpace(target.MemoryID) == "" {
		fmt.Fprintln(stderr, "Error: no memory target configured (run memory setup or select a target in desktop settings).")
		return memorypkg.HostTarget{}, memoryCLIConnection{}, 2
	}
	if !target.ReadEnabled() {
		fmt.Fprintln(stderr, "Error: memory recall is disabled or has no readable target for this host.")
		return memorypkg.HostTarget{}, memoryCLIConnection{}, 2
	}
	discovery, discoveryErr := loadMemoryInstance(env)
	// Explicit remote reads use only the trusted config values, never
	// shell-injected RAGFLOW_HOST/RAGFLOW_API_KEY overrides.
	remoteBase := strings.TrimSpace(cfg.ServerURL)
	remoteKey := strings.TrimSpace(cfg.APIKey)
	if cfg.LocalInstanceID != "" {
		if discoveryErr != nil || discovery == nil || discovery.InstanceID != cfg.LocalInstanceID {
			fmt.Fprintln(stderr, "Error: DESKTOP_UNAVAILABLE: the configured local desktop instance is not running.")
			return memorypkg.HostTarget{}, memoryCLIConnection{}, 1
		}
		return target, memoryCLIConnection{
			BaseURL: discovery.Endpoint, ControlToken: discovery.ControlToken,
			InstanceID: discovery.InstanceID, Local: true,
		}, 0
	}
	if remoteBase != "" && remoteKey != "" {
		return target, memoryCLIConnection{BaseURL: remoteBase, APIKey: remoteKey}, 0
	}
	fmt.Fprintln(stderr, "Error: DESKTOP_UNAVAILABLE: local RAGFlow desktop instance is not running.")
	return memorypkg.HostTarget{}, memoryCLIConnection{}, 1
}

func resolveSharedReadTarget(cfg *memorypkg.FileConfig, env MemoryCLIEnv, stderr io.Writer) (memorypkg.HostTarget, int) {
	host := strings.TrimSpace(cfg.DefaultHost)
	if host != "" {
		target, ok := memoryTarget(cfg, host, env)
		if !ok {
			fmt.Fprintf(stderr, "Error: host %s has no configured memory target.\n", host)
			return memorypkg.HostTarget{}, 2
		}
		return target, 0
	}
	keys := make([]string, 0, len(cfg.Hosts))
	for key := range cfg.Hosts {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var (
		first    memorypkg.HostTarget
		found    bool
		memoryID string
		conflict bool
	)
	for _, key := range keys {
		target, ok := memoryTarget(cfg, key, env)
		if !ok || !target.ReadEnabled() {
			continue
		}
		mid := strings.TrimSpace(target.MemoryID)
		if !found {
			first = target
			memoryID = mid
			found = true
			continue
		}
		if mid != memoryID {
			conflict = true
		}
	}
	if !found {
		fmt.Fprintln(stderr, "Error: no readable memory target is configured.")
		return memorypkg.HostTarget{}, 2
	}
	if conflict {
		fmt.Fprintln(stderr, "Error: multiple host targets are configured; set the desktop default host.")
		return memorypkg.HostTarget{}, 2
	}
	return first, 0
}

type memoryCLIErrorEnvelope struct {
	Error memorypkg.Error `json:"error"`
}

type memoryCLIError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

func doMemoryCLIRequest(env MemoryCLIEnv, method, endpoint string, conn memoryCLIConnection, body []byte) (json.RawMessage, *memoryCLIError) {
	var reader io.Reader
	if body != nil {
		reader = strings.NewReader(string(body))
	}
	req, err := http.NewRequest(method, endpoint, reader)
	if err != nil {
		return nil, &memoryCLIError{Code: memorypkg.ErrInvalidArgument, Message: memorypkg.RedactDiagnostic(err.Error())}
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if conn.Local {
		if conn.ControlToken != "" {
			req.Header.Set(memorypkg.DesktopControlHeader, conn.ControlToken)
		}
	} else if conn.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+conn.APIKey)
	}
	resp, err := env.httpClient().Do(req)
	if err != nil {
		return nil, &memoryCLIError{Code: memorypkg.ErrUnavailable, Message: memorypkg.RedactDiagnostic(err.Error()), Retryable: true}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, memorypkg.DefaultMaxResponse+1))
	if err != nil {
		return nil, &memoryCLIError{Code: memorypkg.ErrUnavailable, Message: memorypkg.RedactDiagnostic(err.Error()), Retryable: true}
	}
	if len(raw) > memorypkg.DefaultMaxResponse {
		return nil, &memoryCLIError{Code: memorypkg.ErrPayloadTooLarge, Message: "response exceeds the maximum allowed size"}
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, &memoryCLIError{Code: memorypkg.ErrAccessDenied, Message: "Authorization is not valid."}
	}
	var envelope agentCaptureEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, &memoryCLIError{Code: memorypkg.ErrUnavailable, Message: "invalid server response", Retryable: true}
	}
	if envelope.Code != 0 {
		message := envelope.Message
		message = strings.TrimSpace(message)
		cliErr := memoryCLIErrorForEnvelopeCode(envelope.Code, message)
		var detail memoryCLIErrorEnvelope
		if json.Unmarshal(envelope.Data, &detail) == nil && detail.Error.Code != "" {
			cliErr.Code = detail.Error.Code
			cliErr.Message = detail.Error.Message
			cliErr.Retryable = detail.Error.Retryable
		}
		if cliErr.Message == "" {
			cliErr.Message = "memory request failed"
		}
		return nil, cliErr
	}
	return envelope.Data, nil
}

func memoryCLIErrorForEnvelopeCode(code int, message string) *memoryCLIError {
	cliErr := &memoryCLIError{Code: memorypkg.ErrUnavailable, Message: message}
	switch {
	case code == 101:
		cliErr.Code = memorypkg.ErrInvalidArgument
	case code == 404:
		cliErr.Code = memorypkg.ErrNotFound
	case code == 403 || code == 401:
		cliErr.Code = memorypkg.ErrAccessDenied
	case code == 409 && strings.Contains(message, "Facts pipeline is disabled"):
		cliErr.Code = memorypkg.ErrPipelineDisabled
	case code >= 500:
		cliErr.Retryable = true
	}
	return cliErr
}

func writeMemoryCLIError(stdout, stderr io.Writer, cliErr *memoryCLIError) {
	if cliErr == nil {
		return
	}
	encoded, _ := json.Marshal(memoryCLIErrorEnvelope{Error: memorypkg.Error{Code: cliErr.Code, Message: cliErr.Message, Retryable: cliErr.Retryable}})
	fmt.Fprintln(stdout, string(encoded))
	fmt.Fprintln(stderr, "Error: "+memorypkg.RedactDiagnostic(cliErr.Message))
}
