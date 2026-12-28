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
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine"
	enginetypes "ragflow/internal/engine/types"
	"ragflow/internal/entity"
	memorypkg "ragflow/internal/memory"
	"ragflow/internal/permission"
)

const (
	memoryCaptureKeyField  = "capture_key"
	memoryCaptureHashField = "payload_hash"
	memoryCaptureKeyScope  = "ragflow-memory-capture-key-v1"
)

type storedRawCapture struct {
	MemoryMessage
	VectorSize int `json:"vector_size"`
}

func memoryCaptureHash(value any) string {
	encoded, _ := json.Marshal(value)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

func memoryCaptureKey(tenantID, memoryID, principal, key string) string {
	encoded, _ := json.Marshal([]string{memoryCaptureKeyScope, tenantID, memoryID, principal, key})
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// memoryRawSourceID formats the Raw document ID (and its index key) for one
// memory row.
func memoryRawSourceID(memoryID string, rawID int64) string {
	return fmt.Sprintf("%s_%d", memoryID, rawID)
}

func newMemoryRawID() (int64, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, err
	}
	// Fallback only for callers without kvrocks (tests). Keep it in the 31-bit
	// range of the Infinity integer mapping; production uses the shared kvrocks
	// auto-increment generator.
	return int64(binary.BigEndian.Uint32(buf[:4])&0x7ffffffe) + 1, nil
}

func supportsModelIndependentRaw(docEngine engine.DocEngine) bool {
	if docEngine == nil {
		return false
	}
	switch engine.Type(docEngine) {
	case engine.EngineElasticsearch, engine.EngineOpenSearch, engine.EngineInfinity:
		return true
	}
	return false
}

func mapMemoryWriteAccessError(err error) *memorypkg.Error {
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, permission.ErrResourceNotFound) {
		return memorypkg.NotFound()
	}
	if errors.Is(err, permission.ErrUnauthenticated) {
		return memorypkg.AccessDenied("Authentication required.")
	}
	return memorypkg.AccessDenied("Write access is required.")
}

func mapMemoryReadAccessError(err error) *memorypkg.Error {
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, permission.ErrResourceNotFound) ||
		errors.Is(err, permission.ErrPermissionDenied) || errors.Is(err, permission.ErrMembershipNotFound) {
		return memorypkg.NotFound()
	}
	if errors.Is(err, permission.ErrUnauthenticated) {
		return memorypkg.AccessDenied("Authentication required.")
	}
	return memorypkg.NewError(memorypkg.ErrUnavailable, "Failed to load memory configuration.", true)
}

func captureMemoryMessage(req *memorypkg.CaptureRequest) MemoryMessage {
	msg := MemoryMessage{
		Origin:    memorypkg.OriginHook,
		Host:      req.Host,
		UserID:    req.UserID,
		AgentID:   req.AgentID,
		SessionID: req.SessionID,
	}
	for _, t := range req.Messages {
		local, original, _ := memorypkg.NormalizeConversationAt(t.ConversationAt)
		msg.Turns = append(msg.Turns, MemoryTurn{
			UserInput:              t.UserInput,
			AgentResponse:          t.AgentResponse,
			Progress:               t.Progress,
			CreatedAt:              local,
			OriginalConversationAt: original,
			Execution:              t.Execution,
			ExecutionOmitted:       t.ExecutionOmitted,
			Attachments:            t.Attachments,
			TurnStatus:             t.TurnStatus,
		})
	}
	if clock := msg.lastTurnAt(); clock.valid {
		msg.CreatedAt = clock.at.In(time.Local).Format(memoryTimeLayout)
		msg.OriginalConversationAt = clock.original
	}
	return msg
}

// SaveMemoryCapture confirms the Raw document before scheduling independent
// vectorization and Facts extraction tasks.
func (s *MemoryService) SaveMemoryCapture(ctx context.Context, memoryID string, req *memorypkg.CaptureRequest) (*memorypkg.CaptureReceipt, *memorypkg.Error) {
	if err := memorypkg.ValidateCaptureRequest(req); err != nil {
		return nil, err
	}
	mem, err := s.memoryWithAccess(ctx, memoryID, permission.OperationUpdate)
	if err != nil {
		return nil, mapMemoryWriteAccessError(err)
	}
	if s.docEngine == nil || s.db == nil {
		return nil, memorypkg.NewError(memorypkg.ErrUnavailable, "Memory storage is unavailable.", true)
	}
	if !supportsModelIndependentRaw(s.docEngine) {
		return nil, memorypkg.NewError(memorypkg.ErrUnavailable, "This engine does not support asynchronous raw embedding.", false)
	}
	host := memorypkg.OriginUnknown
	if strings.TrimSpace(req.Host) != "" {
		canonical, hostErr := memorypkg.NormalizeHost(req.Host)
		if hostErr != nil {
			return nil, hostErr
		}
		host = canonical
	}
	key := strings.TrimSpace(req.IdempotencyKey)
	keyed := key != ""
	if keyed {
		if err := memorypkg.ValidateOperationKey(key); err != nil {
			return nil, err
		}
	}
	principal := permission.UserIDFromContext(ctx)
	if strings.TrimSpace(principal) == "" {
		return nil, memorypkg.AccessDenied("Authentication required.")
	}
	canonical := *req
	canonical.IdempotencyKey = ""
	canonical.Host = host
	if strings.TrimSpace(canonical.UserID) == "" {
		canonical.UserID = principal
	} else if strings.TrimSpace(canonical.UserID) != principal {
		return nil, memorypkg.AccessDenied("user_id must match the authenticated principal.")
	}
	redactedMessages := make([]memorypkg.Turn, len(canonical.Messages))
	for i := range canonical.Messages {
		redactedMessages[i] = memorypkg.RedactTurn(canonical.Messages[i])
	}
	canonical.Messages = redactedMessages
	payloadHash := memoryCaptureHash(canonical)
	captureKey := ""
	if keyed {
		captureKey = memoryCaptureKey(mem.TenantID, memoryID, principal, key)
	}
	msg := captureMemoryMessage(&canonical)

	// Resolve the offline model dimension and ensure the document structure
	// (including the new capture columns) exists before the first lookup.
	vectorSize, sizeErr := s.resolveRawVectorSize(ctx, mem)
	if sizeErr != nil {
		return nil, memorypkg.NewError(memorypkg.ErrUnavailable, sizeErr.Error(), false)
	}
	indexName := MemoryIndexName(mem.TenantID)
	if err := s.docEngine.CreateChunkStore(ctx, indexName, mem.ID, vectorSize, "", ""); err != nil {
		common.Warn(fmt.Sprintf("memory: ensure capture index mapping failed: %v", err))
		return nil, memorypkg.NewError(memorypkg.ErrUnavailable, "Memory search mapping is temporarily unavailable.", true)
	}

	existingID, existingErr := s.findCapturedRawByKey(ctx, mem, captureKey, payloadHash)
	if existingErr != nil {
		return nil, existingErr
	}
	if existingID != 0 {
		taskIDs, ensureErr := s.ensureCaptureTasks(ctx, mem, existingID, msg, vectorSize)
		if ensureErr != nil {
			return nil, memorypkg.NewError(memorypkg.ErrOutcomeUnknown, "The capture was saved but its processing tasks could not be confirmed; retry the same request key.", true)
		}
		s.publishCaptureTaskWakeups(ctx, mem.TenantID, taskIDs)
		return captureReceipt(existingID, true), nil
	}

	rawID := int64(0)
	if s.kvrocksClient != nil {
		rawID = s.kvrocksClient.GenerateAutoIncrementID(ctx, "id_generator", "memory", 1, nil)
	}
	if rawID <= 0 {
		var idErr error
		rawID, idErr = newMemoryRawID()
		if idErr != nil {
			return nil, memorypkg.NewError(memorypkg.ErrUnavailable, "Failed to reserve a raw ID.", true)
		}
	}
	if e := checkCaptureReadBudget(rawID, msg); e != nil {
		return nil, e
	}
	doc := buildCapturedRawMessage(rawID, mem.ID, msg, vectorSize)
	doc[memoryCaptureKeyField] = captureKey
	doc[memoryCaptureHashField] = payloadHash
	doc["raw_input_json"] = string(mustJSON(storedRawCapture{MemoryMessage: msg, VectorSize: vectorSize}))
	if _, err := s.docEngine.InsertChunks(ctx, []map[string]any{doc}, indexName, mem.ID, ""); err != nil {
		common.Warn(fmt.Sprintf("memory: raw capture insert failed: %v", err))
		return nil, memorypkg.NewError(memorypkg.ErrOutcomeUnknown, "The capture outcome is unknown; verify the original request before retrying.", keyed)
	}
	// Confirm the Raw body is readable before scheduling derived work. A
	// transient failure leaves the turn retryable under the same key.
	row, err := s.getMemoryDocument(ctx, mem.TenantID, mem.ID, rawID)
	if err != nil || row == nil || !memoryRecordVisible(row) {
		return nil, memorypkg.NewError(memorypkg.ErrOutcomeUnknown, "The capture outcome is unknown; verify the original request before retrying.", keyed)
	}
	taskIDs, ensureErr := s.ensureCaptureTasks(ctx, mem, rawID, msg, vectorSize)
	if ensureErr != nil {
		return nil, memorypkg.NewError(memorypkg.ErrOutcomeUnknown, "The capture was saved but its processing tasks could not be confirmed; retry the same request key.", true)
	}
	s.publishCaptureTaskWakeups(ctx, mem.TenantID, taskIDs)
	return captureReceipt(rawID, false), nil
}

func captureReceipt(rawID int64, deduplicated bool) *memorypkg.CaptureReceipt {
	return &memorypkg.CaptureReceipt{
		ID:           strconv.FormatInt(rawID, 10),
		Type:         memorypkg.RecordTypeRaw,
		Origin:       memorypkg.OriginHook,
		Status:       "saved",
		Deduplicated: deduplicated,
	}
}

// findCapturedRawByKey returns 0 when a keyed search confirms no matching Raw
// exists. Any read error is surfaced as retryable instead of being mistaken for
// a miss. A hidden/forgotten matching Raw is refused rather than recreated.
func (s *MemoryService) findCapturedRawByKey(ctx context.Context, mem *entity.Memory, captureKey, payloadHash string) (int64, *memorypkg.Error) {
	if captureKey == "" {
		return 0, nil
	}
	result, err := s.docEngine.Search(ctx, &enginetypes.SearchRequest{
		IndexNames:   memorySearchIndexNames([]*entity.Memory{mem}, s.docEngine),
		SelectFields: []string{"id", "message_id", "memory_id", "message_type", "status", "forget_at", memoryCaptureKeyField, memoryCaptureHashField},
		Filter: map[string]interface{}{
			"memory_id":           []string{mem.ID},
			"message_type":        []string{memorypkg.MessageTypeRaw},
			memoryCaptureKeyField: captureKey,
		},
		IncludeUnavailable: true,
		Limit:              10,
		Offset:             0,
	})
	if err != nil {
		return 0, memorypkg.NewError(memorypkg.ErrUnavailable, "Failed to verify capture idempotency; retry with the same key.", true)
	}
	if result == nil || len(result.Chunks) == 0 {
		return 0, nil
	}
	matchingVisible := int64(0)
	hiddenSeen := false
	for _, chunk := range result.Chunks {
		if chunk == nil {
			continue
		}
		if memoryStringParam(chunk["memory_id"]) != mem.ID ||
			strings.ToLower(strings.TrimSpace(memoryStringParam(chunk["message_type"]))) != memorypkg.MessageTypeRaw {
			continue
		}
		if memoryStringParam(chunk[memoryCaptureKeyField]) != captureKey {
			continue
		}
		if memoryStringParam(chunk[memoryCaptureHashField]) != payloadHash {
			return 0, memorypkg.NewError(memorypkg.ErrIdempotency, "The request key was already used for a different payload.", false)
		}
		if !memoryRecordVisible(chunk) {
			hiddenSeen = true
			continue
		}
		id, ok := memoryRecordNumericID(chunk)
		if !ok || id <= 0 {
			if parsed, parsedOK := memorypkg.ParseRecordID(memoryRecordIDString(chunk, 0)); parsedOK {
				id, ok = parsed, true
			}
		}
		if !ok || id <= 0 {
			return 0, memorypkg.NewError(memorypkg.ErrUnavailable, "Failed to read the existing capture receipt; retry with the same key.", true)
		}
		if matchingVisible == 0 || id < matchingVisible {
			matchingVisible = id
		}
	}
	if matchingVisible > 0 {
		return matchingVisible, nil
	}
	if hiddenSeen {
		return 0, memorypkg.NotFound()
	}
	return 0, nil
}

func (s *MemoryService) publishCaptureTaskWakeups(ctx context.Context, tenantID string, taskIDs []string) {
	if len(taskIDs) == 0 {
		return
	}
	svc := NewMemoryMessageService(s)
	for _, taskID := range taskIDs {
		if publishErr := publishMemoryTaskWakeup(ctx, svc.taskPublisher, svc.tierResolver, tenantID, taskID); publishErr != nil {
			common.Warn(fmt.Sprintf("memory: capture task wake-up failed; reconciler will retry: %v", publishErr))
		}
	}
}

func captureTaskExists(tx *gorm.DB, memoryID, kind string, sourceID int64) (bool, error) {
	query := tx.Model(&entity.MemoryTask{}).Where("memory_id = ? AND kind = ? AND source_id = ?", memoryID, kind, sourceID)
	var count int64
	if err := query.Count(&count).Error; err != nil {
		return false, err
	}
	return count > 0, nil
}

// ensureCaptureTasks adds any missing independent vectorize/extract task for a
// durable Raw row. Existing tasks in any state are left untouched so replayed
// requests never re-trigger Facts or duplicate vectorization.
func (s *MemoryService) ensureCaptureTasks(ctx context.Context, mem *entity.Memory, rawID int64, msg MemoryMessage, vectorSize int) ([]string, error) {
	if s == nil || s.db == nil || mem == nil || rawID <= 0 {
		return nil, errors.New("capture task storage is unavailable")
	}
	var created []string
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var locked entity.Memory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", mem.ID).Take(&locked).Error; err != nil {
			return err
		}
		kinds := []string{entity.MemoryTaskKindVectorize}
		if len(resolveMemoryCompileKinds(dao.GetMemoryTypeHuman(locked.MemoryType))) > 0 {
			kinds = append(kinds, entity.MemoryTaskKindExtract)
		}
		for _, kind := range kinds {
			exists, err := captureTaskExists(tx, mem.ID, kind, rawID)
			if err != nil {
				return err
			}
			if exists {
				continue
			}
			// Raw owns the transcript. Jobs only need attribution and the source ID.
			work := &entity.MemoryTask{
				MemoryID: mem.ID, Kind: kind, SourceID: rawID,
				State: entity.MemoryTaskStatePending,
				Input: entity.JSONMap{
					"raw_source": true, "origin": memorypkg.OriginHook, "host": msg.Host,
					"user_id": msg.UserID, "agent_id": msg.AgentID, "session_id": msg.SessionID,
				},
			}
			if kind == entity.MemoryTaskKindExtract {
				task := newMemoryTaskProjection(rawID, mem.ID)
				if err := tx.Create(task).Error; err != nil {
					return err
				}
				work.TaskID = task.ID
			} else {
				work.TaskID = newUUIDString()
				work.Input["vector_size"] = vectorSize
			}
			if err := tx.Create(work).Error; err != nil {
				return err
			}
			created = append(created, work.TaskID)
		}
		return nil
	})
	return created, err
}

func checkCaptureReadBudget(rawID int64, msg MemoryMessage) *memorypkg.Error {
	record := memorypkg.Record{
		ID: strconv.FormatInt(rawID, 10), Type: memorypkg.RecordTypeRaw,
		Origin: memorypkg.OriginHook, Content: renderTranscript(msg.turns()), ValidAt: msg.CreatedAt,
	}
	b, _ := json.Marshal(record)
	httpBody, _ := json.Marshal(map[string]any{"code": 0, "message": "success", "data": record})
	mcpBody, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": strings.Repeat("9", 128), "result": map[string]any{"structuredContent": json.RawMessage(b), "content": []map[string]any{{"type": "text", "text": string(b)}}}})
	if e := memorypkg.CheckResponseSize(httpBody, 0); e != nil {
		return e
	}
	return memorypkg.CheckResponseSize(mcpBody, 0)
}

func buildCapturedRawMessage(rawID int64, memoryID string, msg MemoryMessage, vectorSize int) map[string]any {
	clock := msg.lastTurnAt()
	anchor := memoryNow()
	if clock.valid {
		anchor = clock.at
	}
	validAt := msg.CreatedAt
	if validAt == "" {
		validAt = anchor.Format(memoryTimeLayout)
	}
	return map[string]any{
		"id":             fmt.Sprintf("%s_%d", memoryID, rawID),
		"doc_id":         memoryID,
		"host":           msg.Host,
		"message_id":     rawID,
		"message_type":   "raw",
		"origin":         memorypkg.OriginHook,
		"source_id":      0,
		"memory_id":      memoryID,
		"user_id":        msg.UserID,
		"agent_id":       msg.AgentID,
		"session_id":     msg.SessionID,
		"content":        renderTranscript(msg.turns()),
		"valid_at":       validAt,
		"mentioned_at":   validAt,
		"invalid_at":     nil,
		"forget_at":      nil,
		"status":         true,
		"valid_at_flt":   float64(anchor.Unix()),
		"invalid_at_flt": float64(memoryOpenEndEpochSeconds),
	}
}

func mustJSON(value any) []byte {
	encoded, _ := json.Marshal(value)
	return encoded
}

func visibleRawDocument(row map[string]any) bool {
	return strings.EqualFold(strings.TrimSpace(memoryStringParam(row["message_type"])), memorypkg.MessageTypeRaw) && memoryRecordVisible(row)
}

// Recheck visibility at each checkpoint, but decode the transcript only once.
func (s *MemoryMessageService) rawTaskDocument(ctx context.Context, task *entity.MemoryTask) (map[string]any, error) {
	mem, err := s.memories.memoryDAO.GetByIDWithContext(ctx, s.memories.db, task.MemoryID)
	if err != nil {
		return nil, classifyMemoryTaskDependencyError(err)
	}
	row, err := s.memories.getMemoryDocument(ctx, mem.TenantID, mem.ID, task.SourceID)
	if err != nil {
		return nil, err
	}
	if !visibleRawDocument(row) {
		return nil, fmt.Errorf("%w: Raw source is hidden, forgotten, or missing", errPermanentMemoryTask)
	}
	return row, nil
}

// memoryRecordVisible reports whether a stored memory row is active and not
// forgotten/disabled.
func memoryRecordVisible(row map[string]any) bool {
	if row == nil {
		return false
	}
	if row["forget_at"] != nil {
		if s := strings.TrimSpace(memoryStringParam(row["forget_at"])); s != "" {
			return false
		}
	}
	status := row["status"]
	switch v := status.(type) {
	case bool:
		return v
	case string:
		return v == "1" || strings.EqualFold(v, "true")
	default:
		return memoryFloatParam(status, 0) != 0
	}
}
