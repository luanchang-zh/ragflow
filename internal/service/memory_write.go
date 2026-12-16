package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/entity"
	"ragflow/internal/permission"
)

const (
	MemoryAgentErrIdempotencyConflict = "IDEMPOTENCY_CONFLICT"
	MemoryAgentErrOutcomeUnknown      = "OUTCOME_UNKNOWN"
	MemoryWriteMaxRequestBytes        = 1 << 20
)

type MemoryRawWriteRequest struct {
	MemoryID       string               `json:"memory_id,omitempty"`
	UserID         string               `json:"user_id,omitempty"`
	AgentID        string               `json:"agent_id,omitempty"`
	SessionID      string               `json:"session_id,omitempty"`
	Origin         string               `json:"origin"`
	IdempotencyKey string               `json:"idempotency_key,omitempty"`
	ConversationAt string               `json:"conversation_at,omitempty"`
	Content        *string              `json:"content,omitempty"`
	Messages       []MemoryRawWriteTurn `json:"messages,omitempty"`
}

type MemoryRawWriteTurn struct {
	UserInput        string                 `json:"user_input"`
	AgentResponse    string                 `json:"agent_response"`
	ConversationAt   string                 `json:"conversation_at"`
	Execution        []MemoryExecutionItem  `json:"execution,omitempty"`
	ExecutionOmitted int                    `json:"execution_omitted,omitempty"`
	Attachments      []MemoryTurnAttachment `json:"attachments,omitempty"`
	TurnStatus       string                 `json:"turn_status,omitempty"`
}

type MemoryRawWriteReceipt struct {
	ID           string `json:"id"`
	Type         string `json:"type"`
	Origin       string `json:"origin"`
	Status       string `json:"status"`
	Deduplicated bool   `json:"deduplicated"`
}

var memoryOperationKeyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$`)

func ValidateMemoryOperationKey(key string) *MemoryAgentError {
	if !memoryOperationKeyPattern.MatchString(key) {
		return NewMemoryAgentInvalidArgumentError("idempotency_key must contain 1–128 ASCII letters, digits, '.', '_', ':', '/', or '-'.")
	}
	return nil
}

func DecodeMemoryRawWriteRequest(body []byte) (*MemoryRawWriteRequest, *MemoryAgentError) {
	if len(body) > MemoryWriteMaxRequestBytes {
		return nil, NewMemoryAgentPayloadTooLargeError()
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	var req MemoryRawWriteRequest
	if err := dec.Decode(&req); err != nil {
		return nil, NewMemoryAgentInvalidArgumentError("Invalid raw write request: " + err.Error())
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, NewMemoryAgentInvalidArgumentError("Unexpected trailing JSON data.")
	}
	if req.MemoryID == "" {
		return nil, NewMemoryAgentInvalidArgumentError("memory_id is required.")
	}
	if e := ValidateMemoryOperationKey(req.IdempotencyKey); e != nil {
		return nil, e
	}
	return &req, nil
}

func validateMemoryRawWrite(req *MemoryRawWriteRequest) *MemoryAgentError {
	if req == nil {
		return NewMemoryAgentInvalidArgumentError("Request is required.")
	}
	for _, v := range []string{req.UserID, req.AgentID, req.SessionID} {
		if len(v) > 128 {
			return NewMemoryAgentInvalidArgumentError("Attribution identifiers must not exceed 128 bytes.")
		}
	}
	switch req.Origin {
	case MemoryAgentOriginAgent:
		if req.Content == nil || strings.TrimSpace(*req.Content) == "" || !utf8.ValidString(*req.Content) || len(req.Messages) != 0 {
			return NewMemoryAgentInvalidArgumentError("agent requires non-whitespace UTF-8 content and no messages.")
		}
	case MemoryAgentOriginHook:
		if req.Content != nil || len(req.Messages) == 0 || req.AgentID == "" || req.SessionID == "" || req.ConversationAt != "" {
			return NewMemoryAgentInvalidArgumentError("hook requires messages, agent_id and session_id, without content or a batch timestamp.")
		}
		for i, t := range req.Messages {
			if e := validateMemoryRawWriteTurn(i, t); e != nil {
				return e
			}
		}
	default:
		return NewMemoryAgentInvalidArgumentError("origin must be agent or hook.")
	}
	if req.ConversationAt != "" {
		if _, err := NormalizeConversationAt(req.ConversationAt); err != nil {
			return NewMemoryAgentInvalidArgumentError(err.Error())
		}
	}
	return nil
}

func memoryWriteHash(value any) string {
	b, _ := json.Marshal(value)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func memoryRawSourceID(memoryID string, rawID int64) string {
	return fmt.Sprintf("%s_%d", memoryID, rawID)
}

func newMemoryRawID() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint64(b[:])&((1<<53)-2)) + 1, nil
}

// SaveRawMemory never calls a model. A durable reservation survives a crash
// between document insertion and the transaction that publishes the source.
func (s *MemoryService) SaveRawMemory(ctx context.Context, memoryID string, req *MemoryRawWriteRequest) (*MemoryRawWriteReceipt, *MemoryAgentError) {
	if e := validateMemoryRawWrite(req); e != nil {
		return nil, e
	}
	mem, err := s.memoryWithAccess(ctx, memoryID, permission.OperationUpdate)
	if err != nil {
		return nil, mapMemoryWriteAccessError(err)
	}
	if s.docEngine == nil || s.db == nil {
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "Memory storage is unavailable.", true)
	}
	if !supportsModelIndependentRaw(s.docEngine) {
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "This engine does not support asynchronous raw embedding.", false)
	}
	if req.MemoryID != "" && req.MemoryID != memoryID {
		return nil, NewMemoryAgentInvalidArgumentError("Only one target memory is allowed.")
	}
	key := req.IdempotencyKey
	keyed := key != ""
	if keyed {
		if e := ValidateMemoryOperationKey(key); e != nil {
			return nil, e
		}
	} else {
		key = common.GenerateUUID()
	}
	principal := permission.UserIDFromContext(ctx)
	canonical := *req
	canonical.MemoryID = memoryID
	canonical.IdempotencyKey = ""
	if canonical.UserID == "" {
		canonical.UserID = principal
	}
	id, err := newMemoryRawID()
	if err != nil {
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "Failed to reserve a raw ID.", true)
	}
	op := entity.MemoryWriteOperation{ID: memoryWriteHash([]string{mem.TenantID, memoryID, principal, key}), MemoryID: memoryID, TenantID: mem.TenantID, PrincipalID: principal, PayloadHash: memoryWriteHash(canonical), RawID: id, UserID: canonical.UserID, AgentID: req.AgentID, SessionID: req.SessionID, ValidAt: req.ConversationAt, Origin: req.Origin, State: "reserved"}
	if op.AgentID == "" {
		op.AgentID = "api"
	}
	if op.SessionID == "" {
		op.SessionID = common.GenerateUUID()
	}
	if req.Origin == "hook" {
		op.ValidAt = memoryWriteMessage(req, &op).lastTurnAt()
	}
	if op.ValidAt == "" {
		op.ValidAt = memoryNow().Format(time.RFC3339Nano)
	}
	msg := memoryWriteMessage(req, &op)
	if e := checkMemoryRawReadBudget(id, msg); e != nil {
		return nil, e
	}
	result := s.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&op)
	if result.Error != nil {
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "Failed to reserve the operation.", true)
	}
	wasExisting := result.RowsAffected == 0
	var receipt *MemoryRawWriteReceipt
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", op.ID).Take(&op).Error; err != nil {
			return err
		}
		if op.State == "forgotten" {
			return NewMemoryAgentNotFoundError()
		}
		if op.PayloadHash != memoryWriteHash(canonical) {
			return NewMemoryAgentError(MemoryAgentErrIdempotencyConflict, "The operation key was already used for a different payload.", false)
		}
		msg = memoryWriteMessage(req, &op)
		if err := s.completeRawWrite(ctx, tx, mem, &op, &msg); err != nil {
			return err
		}
		receipt = &MemoryRawWriteReceipt{ID: strconv.FormatInt(op.RawID, 10), Type: "raw", Origin: op.Origin, Status: "saved", Deduplicated: wasExisting}
		return nil
	})
	if err != nil {
		common.Warn(fmt.Sprintf("memory: raw save completion failed: %v", err))
		var ae *MemoryAgentError
		if errors.As(err, &ae) {
			return nil, ae
		}
		return nil, NewMemoryAgentError(MemoryAgentErrOutcomeUnknown, "The save outcome is unknown; verify the original operation before retrying.", keyed)
	}
	return receipt, nil
}

func mapMemoryWriteAccessError(err error) *MemoryAgentError {
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, permission.ErrResourceNotFound) {
		return NewMemoryAgentNotFoundError()
	}
	return NewMemoryAgentError(MemoryAgentErrAccessDenied, "Write access is required.", false)
}

func memoryWriteMessage(req *MemoryRawWriteRequest, op *entity.MemoryWriteOperation) MemoryMessage {
	m := MemoryMessage{UserID: op.UserID, AgentID: op.AgentID, SessionID: op.SessionID, CreatedAt: op.ValidAt, Origin: op.Origin}
	if req.Content != nil {
		m.Content = *req.Content
	} else {
		m.CreatedAt = ""
		for _, t := range req.Messages {
			m.Turns = append(m.Turns, MemoryTurn{
				UserInput:        t.UserInput,
				AgentResponse:    t.AgentResponse,
				CreatedAt:        t.ConversationAt,
				Execution:        t.Execution,
				ExecutionOmitted: t.ExecutionOmitted,
				Attachments:      t.Attachments,
				TurnStatus:       t.TurnStatus,
			})
		}
		m.CreatedAt = m.lastTurnAt()
	}
	return m
}

// checkMemoryRawReadBudget measures both actual response shapes, including the
// JSON embedded as MCP text and structuredContent. IDs use the longest width.
func checkMemoryRawReadBudget(rawID int64, msg MemoryMessage) *MemoryAgentError {
	content := msg.Content
	if msg.Origin != "agent" {
		content = renderTranscript(msg.turns())
	}
	r := MemoryAgentRecord{ID: strconv.FormatInt(rawID, 10), Type: "raw", Origin: msg.Origin, Content: content, ValidAt: msg.CreatedAt}
	b, _ := json.Marshal(r)
	httpBody, _ := json.Marshal(map[string]any{"code": 0, "message": "success", "data": r})
	mcpBody, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": strings.Repeat("9", 128), "result": map[string]any{"structuredContent": json.RawMessage(b), "content": []map[string]any{{"type": "text", "text": string(b)}}}})
	if e := CheckMemoryAgentResponseSize(httpBody, 0); e != nil {
		return e
	}
	return CheckMemoryAgentResponseSize(mcpBody, 0)
}

// Persist the original dimension with the document so that a retry cannot
// select a different vector column after a model configuration change.
type storedRawInput struct {
	MemoryMessage
	VectorSize int `json:"vector_size"`
}

func (s *MemoryService) completeRawWrite(ctx context.Context, tx *gorm.DB, mem *entity.Memory, op *entity.MemoryWriteOperation, msg *MemoryMessage) error {
	// Serialize completion and source transitions for this memory, including
	// legacy writers. The SQL lock remains held while confirming the document.
	var locked entity.Memory
	if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", mem.ID).Take(&locked).Error; err != nil {
		return err
	}
	sourceID := memoryRawSourceID(mem.ID, op.RawID)
	var source entity.MemoryRawSource
	lookup := tx.Where("id = ?", sourceID).Take(&source).Error
	if lookup != nil && !errors.Is(lookup, gorm.ErrRecordNotFound) {
		return lookup
	}
	if lookup == nil && (source.Forgotten || !source.Visible) {
		return NewMemoryAgentNotFoundError()
	}
	row, err := s.docEngine.GetChunk(ctx, MemoryIndexName(mem.TenantID), sourceID, []string{mem.ID})
	if err != nil && !isMessageDocumentNotFound(err) {
		return err
	}
	if row == nil || isMessageDocumentNotFound(err) {
		if op.State == "saved" {
			return NewMemoryAgentNotFoundError()
		}
		if msg == nil {
			return gorm.ErrRecordNotFound
		}
		m := buildRawMessage(op.RawID, mem.ID, *msg)
		m["id"] = sourceID
		m["doc_id"] = mem.ID
		modelCtx := permission.WithIdentity(ctx, locked.UserID, locked.TenantID)
		info, err := NewModelFactory().ResolveInfo(modelCtx, entity.ModelTypeEmbedding, locked.EmbdID)
		if err != nil {
			return NewMemoryAgentError(MemoryAgentErrUnavailable, "Cannot resolve the memory embedding model.", true)
		}
		size, err := rawVectorSize(info)
		if err != nil {
			return NewMemoryAgentError(MemoryAgentErrUnavailable, "Configure the embedding model dimension before saving.", false)
		}
		encoded, err := json.Marshal(storedRawInput{MemoryMessage: *msg, VectorSize: size})
		if err != nil {
			return err
		}
		m["raw_input_json"] = string(encoded)
		// Omit the vector until reconciliation. Infinity fills missing vector
		// columns with zeros, while ES and OpenSearch store a sparse document.
		if err := s.docEngine.CreateChunkStore(ctx, MemoryIndexName(mem.TenantID), mem.ID, size, "", ""); err != nil {
			return err
		}
		if _, err := s.docEngine.InsertChunks(ctx, []map[string]any{m}, MemoryIndexName(mem.TenantID), mem.ID, ""); err != nil {
			return err
		}
		row, err = s.docEngine.GetChunk(ctx, MemoryIndexName(mem.TenantID), sourceID, []string{mem.ID})
		if err != nil {
			return err
		}
	}
	doc, ok := row.(map[string]any)
	if !ok || !memoryAgentRowVisible(doc) {
		return NewMemoryAgentNotFoundError()
	}
	if msg == nil {
		msg = new(MemoryMessage)
		if err := json.Unmarshal([]byte(memoryStringParam(doc["raw_input_json"])), msg); err != nil {
			return err
		}
	}
	if op.State == "saved" {
		return nil
	}
	if lookup != nil {
		source = entity.MemoryRawSource{ID: sourceID, MemoryID: mem.ID, RawID: op.RawID, Version: 1, Visible: true}
		if err := tx.Create(&source).Error; err != nil {
			return err
		}
		if err := tx.Create(&entity.MemoryRawChange{MemoryID: mem.ID, RawID: op.RawID, Version: 1, Kind: "saved"}).Error; err != nil {
			return err
		}
		if len(resolveMemoryCompileKinds(getMemoryTypes(mem))) > 0 {
			task, mt := buildMemoryTaskRecords(op.RawID, mem.ID, *msg)
			mt.Input = entity.JSONMap{"raw_source": true, "source_version": 1}
			if err := tx.Create(task).Error; err != nil {
				return err
			}
			if err := tx.Create(mt).Error; err != nil {
				return err
			}
		}
	}
	return tx.Model(op).Updates(map[string]any{"state": "saved", "next_check_at": nil}).Error
}

func getMemoryTypes(mem *entity.Memory) []string { return dao.GetMemoryTypeHuman(mem.MemoryType) }

// ReconcileRawWrites only completes reservations whose Raw is already stored;
// it never reconstructs missing text from an operation record.
func (s *MemoryService) ReconcileRawWrites(ctx context.Context, limit int) error {
	var ops []entity.MemoryWriteOperation
	if err := s.db.WithContext(ctx).Where("state = ? AND (next_check_at IS NULL OR next_check_at <= ?)", "reserved", memoryNow()).
		Order("CASE WHEN next_check_at IS NULL THEN 0 ELSE 1 END, next_check_at, id").Limit(limit).Find(&ops).Error; err != nil {
		return err
	}
	var allErr error
	for _, op := range ops {
		err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", op.ID).Take(&op).Error; err != nil {
				return err
			}
			if op.State != "reserved" {
				return nil
			}
			var mem entity.Memory
			if err := tx.Where("id = ?", op.MemoryID).Take(&mem).Error; err != nil {
				return err
			}
			return s.completeRawWrite(ctx, tx, &mem, &op, nil)
		})
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return errors.Join(allErr, ctx.Err())
		}
		// A client may never replay a reservation made before insertion.
		// Rotate it out of the current batch without blocking explicit replay.
		retry := memoryNow().Add(30 * time.Second)
		updateErr := s.db.WithContext(ctx).Model(&entity.MemoryWriteOperation{}).
			Where("id = ? AND state = ?", op.ID, "reserved").Update("next_check_at", retry).Error
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			allErr = errors.Join(allErr, err)
		}
		allErr = errors.Join(allErr, updateErr)
	}
	return allErr
}
