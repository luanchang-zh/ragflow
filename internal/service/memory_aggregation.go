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

package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"ragflow/internal/common"
	"ragflow/internal/entity"
	"ragflow/internal/permission"
	"ragflow/internal/server/config"

	"gorm.io/gorm"
)

const (
	memoryRawInputTurnCount = "turn_count"
	memoryRawInputCharCount = "char_count"
	memoryRawInputRequests  = "requests"

	memoryIdemCachePrefix = "memory:ingest:idem:"
	memoryIdemCacheTTL    = 24 * time.Hour
)

var errMemoryBatchKeyConflict = errors.New("memory: aggregated batch idempotency key conflict")

// memoryIdempotencyCache is the subset of Kvrocks used for cross-batch key
// deduplication. Only task identity and request hash are stored, never dialogue.
type memoryIdempotencyCache interface {
	Get(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key, value string, exp time.Duration) bool
}

type memoryIdempotencyEntry struct {
	TaskID      string `json:"task_id"`
	RequestHash string `json:"request_hash"`
}

// aggregatedBatchRequest bundles the normalized fields one accepted request
// contributes to a collecting batch.
type aggregatedBatchRequest struct {
	userID, agentID, sessionID string
	turns                      []MemoryTurn
	topCreated, topOriginal    string
	requestID, payloadHash     string
	hasKey                     bool
	ingest                     config.MemoryIngestConfig
	sourceID                   int64
}

func (s *MemoryMessageService) queueAggregatedRawTasks(ctx context.Context, memoryIDs []string, msg MemoryMessage, key string, ingest config.MemoryIngestConfig) (*QueueSaveResult, error) {
	topCreated, topOriginal, err := normalizeExplicitClock(msg.CreatedAt, msg.OriginalConversationAt)
	if err != nil {
		return nil, err
	}
	msg.CreatedAt, msg.OriginalConversationAt = topCreated, topOriginal
	hashTurns := make([]MemoryTurn, len(msg.turns()))
	for i, turn := range msg.turns() {
		turn.CreatedAt, turn.OriginalConversationAt, err = normalizeExplicitClock(turn.CreatedAt, turn.OriginalConversationAt)
		if err != nil {
			return nil, err
		}
		hashTurns[i] = turn
	}

	topFallback := topOriginal
	if topFallback == "" {
		topFallback = topCreated
	}
	hashFields := []any{msg.UserID, msg.AgentID, msg.SessionID, encodeMemoryTurnsForInput(hashTurns), topFallback}
	payload, err := json.Marshal(hashFields)
	if err != nil {
		return nil, err
	}
	payloadHash := fmt.Sprintf("%x", sha256.Sum256(payload))

	hasKey := key != ""
	callerTenant, callerUser := permission.TenantIDFromContext(ctx), permission.UserIDFromContext(ctx)
	baseReq := aggregatedBatchRequest{
		userID: msg.UserID, agentID: msg.AgentID, sessionID: msg.SessionID,
		turns: hashTurns, topCreated: topCreated, topOriginal: topOriginal,
		payloadHash: payloadHash, hasKey: hasKey, ingest: ingest,
	}
	res := &QueueSaveResult{Tasks: make([]AcceptedMemoryTask, 0, len(memoryIDs))}
	for _, memoryID := range memoryIDs {
		mem, err := s.memories.getMemoryConfig(ctx, memoryID)
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				res.NotFound = append(res.NotFound, memoryID)
			} else {
				res.Failed = append(res.Failed, MemoryFailure{MemoryID: memoryID, FailMsg: err.Error()})
			}
			continue
		}
		requestID := memoryRequestID(callerTenant, callerUser, key, memoryID)
		if hasKey {
			handled, conflict := s.reuseCachedBatch(ctx, memoryID, requestID, payloadHash, res)
			if handled || conflict {
				continue
			}
		}

		sourceID := generateRawMessageID(ctx, s.kvrocksClient)
		req := baseReq
		req.requestID, req.sourceID = requestID, sourceID
		var accepted entity.MemoryTask
		var closed bool
		err = s.memoryTaskDAO.WithMemoryLock(ctx, s.db, memoryID, func(tx *gorm.DB, _ *entity.Memory) error {
			accepted, closed, err = s.acceptAggregatedBatchInTx(tx, memoryID, req)
			return err
		})
		if errors.Is(err, errMemoryBatchKeyConflict) {
			res.Conflict = true
			res.Failed = append(res.Failed, MemoryFailure{MemoryID: memoryID, FailMsg: "Idempotency-Key conflict"})
			continue
		}
		if err != nil {
			res.Failed = append(res.Failed, MemoryFailure{MemoryID: memoryID, FailMsg: err.Error()})
			continue
		}
		res.Tasks = append(res.Tasks, AcceptedMemoryTask{memoryID, accepted.TaskID, accepted.State})
		if hasKey && s.idempotencyCache != nil {
			if encoded, err := json.Marshal(memoryIdempotencyEntry{TaskID: accepted.TaskID, RequestHash: payloadHash}); err == nil {
				s.idempotencyCache.Set(ctx, memoryIdemCachePrefix+requestID, string(encoded), memoryIdemCacheTTL)
			}
		}
		if closed {
			if err := publishMemoryTaskWakeup(ctx, s.taskPublisher, s.tierResolver, mem.TenantID, accepted.TaskID); err != nil {
				common.Warn(fmt.Sprintf("memory: batch close wake-up failed; reconciler will retry: %v", err))
			}
		}
	}
	return res, nil
}

// acceptAggregatedBatchInTx runs inside WithMemoryLock and returns the accepted
// batch and whether this request closed it for wake-up. Duplicate keys return
// the unchanged batch; mismatched bodies return errMemoryBatchKeyConflict.
func (s *MemoryMessageService) acceptAggregatedBatchInTx(tx *gorm.DB, memoryID string, req aggregatedBatchRequest) (entity.MemoryTask, bool, error) {
	now := memoryNow()
	idle := time.Duration(req.ingest.FlushIdleMinutes) * time.Minute
	newTurns := resolveAggregatedTurnTimes(req.turns, req.topCreated, req.topOriginal, now)
	newChars := utf8.RuneCountInString(renderMemoryRawContent(newTurns).Content)
	for range 8 {
		candidates, err := s.memoryTaskDAO.OpenRawBatches(tx, memoryID, now)
		if err != nil {
			return entity.MemoryTask{}, false, err
		}
		var batch *entity.MemoryTask
		for i := range candidates {
			in := candidates[i].Input
			if stringFromJSONMap(in, "user_id") == req.userID &&
				stringFromJSONMap(in, "agent_id") == req.agentID &&
				stringFromJSONMap(in, "session_id") == req.sessionID {
				batch = &candidates[i]
				break
			}
		}
		var prevTurns []MemoryTurn
		prevChars := 0
		var prevRequests map[string]string
		if batch != nil {
			prevTurns = decodeMemoryTurnsFromInput(batch.Input[memoryRawInputTurns])
			prevChars = intFromJSONMap(batch.Input, memoryRawInputCharCount)
			prevRequests = memoryStringMap(batch.Input[memoryRawInputRequests])
			if req.hasKey {
				if prev, ok := prevRequests[req.requestID]; ok {
					if prev != req.payloadHash {
						return entity.MemoryTask{}, false, errMemoryBatchKeyConflict
					}
					return *batch, false, nil
				}
			}
		}
		// render(old+new) == render(old) + "\n" + render(new) for non-empty old.
		deltaChars := newChars
		if len(prevTurns) > 0 && len(newTurns) > 0 {
			deltaChars++
		}
		charCount := prevChars + deltaChars
		turnCount := len(prevTurns) + len(newTurns)
		isClosed := turnCount >= req.ingest.FlushTurns || charCount >= req.ingest.FlushChars
		deadline := now.Add(idle)
		if isClosed {
			deadline = now
		}
		requests := make(map[string]any, len(prevRequests)+1)
		for k, v := range prevRequests {
			requests[k] = v
		}
		if req.hasKey {
			requests[req.requestID] = req.payloadHash
		}
		input := entity.JSONMap{
			"user_id":               req.userID,
			"agent_id":              req.agentID,
			"session_id":            req.sessionID,
			memoryRawInputTurnCount: turnCount,
			memoryRawInputCharCount: charCount,
			memoryRawInputRequests:  requests,
			memoryRawInputTurns:     encodeMemoryTurnsForInput(append(prevTurns, newTurns...)),
		}
		if batch == nil {
			taskRow, work := newMemoryTaskPair(newUUIDString(), memoryID, req.sourceID, now)
			work.Kind, work.State, work.Input = entity.MemoryTaskKindRaw, entity.MemoryTaskStateCollecting, input
			work.NextRetryAt, work.AttemptCount, work.LastError = &deadline, 0, ""
			if err := tx.Create(taskRow).Error; err != nil {
				return entity.MemoryTask{}, false, err
			}
			if err := tx.Create(work).Error; err != nil {
				return entity.MemoryTask{}, false, err
			}
			return *work, isClosed, nil
		}

		batch.Input = input
		ok, err := s.memoryTaskDAO.AppendRawBatch(tx, batch, now, deadline)
		if err != nil {
			return entity.MemoryTask{}, false, err
		}
		if ok {
			batch.NextRetryAt = &deadline
			return *batch, isClosed, nil
		}
	}
	return entity.MemoryTask{}, false, errors.New("memory: collecting batch kept changing during append")
}

// reuseCachedBatch checks the best-effort cross-batch cache. handled is true when
// the request was already answered (reused task or recorded conflict).
func (s *MemoryMessageService) reuseCachedBatch(ctx context.Context, memoryID, requestID, payloadHash string, res *QueueSaveResult) (handled, conflict bool) {
	if s.idempotencyCache == nil {
		return false, false
	}
	raw, err := s.idempotencyCache.Get(ctx, memoryIdemCachePrefix+requestID)
	if err != nil || raw == "" {
		return false, false
	}
	var entry memoryIdempotencyEntry
	if json.Unmarshal([]byte(raw), &entry) != nil || entry.TaskID == "" {
		return false, false
	}
	record, err := s.memoryTaskDAO.GetByID(ctx, s.db, entry.TaskID)
	if err != nil || record == nil || record.MemoryID != memoryID || record.Kind != entity.MemoryTaskKindRaw {
		return false, false
	}
	if entry.RequestHash != payloadHash {
		res.Conflict = true
		res.Failed = append(res.Failed, MemoryFailure{MemoryID: memoryID, FailMsg: "Idempotency-Key conflict"})
		return true, true
	}
	res.Tasks = append(res.Tasks, AcceptedMemoryTask{memoryID, record.TaskID, record.State})
	return true, false
}

func normalizeExplicitClock(local, original string) (string, string, error) {
	source := original
	if source == "" {
		source = local
	}
	if source == "" {
		return "", "", nil
	}
	return NormalizeConversationAt(source)
}

// resolveAggregatedTurnTimes fixes every turn's clock at acceptance: its own
// time first, then the request's explicit top-level time, then the server clock.
// Server-generated timestamps are never written back into the request hash.
func resolveAggregatedTurnTimes(hashTurns []MemoryTurn, topCreated, topOriginal string, now time.Time) []MemoryTurn {
	turns := append([]MemoryTurn(nil), hashTurns...)
	for i := range turns {
		if turns[i].CreatedAt != "" || turns[i].OriginalConversationAt != "" {
			continue
		}
		if topCreated != "" || topOriginal != "" {
			turns[i].CreatedAt, turns[i].OriginalConversationAt = topCreated, topOriginal
			continue
		}
		turns[i].CreatedAt = now.In(time.Local).Format(memoryTimeLayout)
	}
	return turns
}

func memoryRequestID(callerTenant, callerUser, key, memoryID string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join([]string{"memory-write-v1", callerTenant, callerUser, key, memoryID}, "|"))))[:32]
}

func memoryStringMap(value any) map[string]string {
	out := make(map[string]string)
	switch typed := value.(type) {
	case map[string]string:
		for k, v := range typed {
			out[k] = v
		}
	case map[string]any:
		for k, v := range typed {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
	}
	return out
}

func intFromJSONMap(values entity.JSONMap, key string) int {
	switch v := values[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	default:
		return 0
	}
}
