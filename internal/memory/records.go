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

package memory

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const recordTimeLayout = "2006-01-02 15:04:05"

func RecordOrigin(row map[string]any) string {
	for _, key := range []string{"origin", "origin_kwd"} {
		if origin, ok := row[key].(string); ok {
			switch origin = strings.ToLower(strings.TrimSpace(origin)); origin {
			case OriginHook, "agent":
				return origin
			}
		}
	}
	return OriginUnknown
}

func ParseRecordID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || id <= 0 {
		return 0, false
	}
	return id, true
}

// NumericRecordID converts the numeric representations shared by the JSON
// client and document engines. Text IDs are validated by the caller.
func NumericRecordID(value any) (int64, bool) {
	switch typed := value.(type) {
	case int:
		return int64(typed), typed > 0
	case int64:
		return typed, typed > 0
	case float64:
		return int64(typed), typed > 0
	default:
		return 0, false
	}
}

// RawSourceIDs extracts the ordered source links in a projected record row.
func RawSourceIDs(value any) []string {
	var ids []string
	sources, _ := value.([]any)
	for _, entry := range sources {
		if source, ok := entry.(map[string]any); ok {
			switch id := source["raw_message_id"].(type) {
			case nil:
			case float64:
				ids = append(ids, strconv.FormatFloat(id, 'f', -1, 64))
			default:
				ids = append(ids, fmt.Sprint(id))
			}
		}
	}
	return ids
}

func (r Record) Preview(query string, maxRunes int) SearchItem {
	content, truncated := PreviewContent(r.Content, query, maxRunes)
	return SearchItem{
		ID: r.ID, Type: r.Type, Origin: r.Origin, Content: content,
		ValidAt: r.ValidAt, InvalidAt: r.InvalidAt, Truncated: truncated,
		SourceIDs: r.SourceIDs, Sources: r.Sources,
	}
}
func ParseRecordTime(value any) (time.Time, bool) {
	switch typed := value.(type) {
	case time.Time:
		return typed, true
	case string:
		trimmed := strings.TrimSpace(typed)
		if trimmed == "" {
			return time.Time{}, false
		}
		if parsed, err := time.ParseInLocation(recordTimeLayout, trimmed, time.Local); err == nil {
			return parsed, true
		}
		if parsed, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
			return parsed, true
		}
		if parsed, err := time.ParseInLocation("2006-01-02", trimmed, time.Local); err == nil {
			return parsed, true
		}
	case json.Number:
		if n, err := typed.Int64(); err == nil {
			return time.Unix(n, 0), true
		}
	}
	return time.Time{}, false
}

func RecordTimestamp(value any) string {
	if stamp, ok := ParseRecordTime(value); ok {
		return stamp.Format(recordTimeLayout)
	}
	if value == nil {
		return ""
	}
	return strings.TrimSpace(fmt.Sprint(value))
}

func NullableRecordTimestamp(value any) *string {
	if stamp := RecordTimestamp(value); stamp != "" {
		return &stamp
	}
	return nil
}
