package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"ragflow/internal/engine"
	"ragflow/internal/entity"
	"ragflow/internal/permission"
)

func parseMemoryTimestamp(value string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, memoryTimeLayout, "2006-01-02T15:04:05", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, value, time.Local); err == nil && isValidMemoryTime(t) {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("Invalid memory timestamp %q", value)
}

func LatestMemoryTurnAt(msg MemoryMessage) string { return msg.lastTurnAt() }

func supportsModelIndependentRaw(e engine.DocEngine) bool {
	if e == nil {
		return false
	}
	switch engine.Type(e) {
	case engine.EngineElasticsearch, engine.EngineOpenSearch, engine.EngineInfinity:
		return true
	}
	return false
}

func (s *MemoryService) filterWritableMemories(ctx context.Context, ids []string) ([]*entity.Memory, error) {
	var out []*entity.Memory
	for _, id := range splitFilterValues(ids) {
		mem, err := s.memoryWithAccess(ctx, id, permission.OperationUpdate)
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, permission.ErrResourceNotFound) || errors.Is(err, permission.ErrPermissionDenied) {
				continue
			}
			return nil, err
		}
		out = append(out, mem)
	}
	return out, nil
}

func (s *MemoryService) saveLegacyRaw(ctx context.Context, mem *CreateMemoryResponse, rawID int64, msg MemoryMessage) error {
	if msg.Origin == "" {
		msg.Origin = MemoryAgentOriginUnknown
	}
	if msg.CreatedAt == "" {
		msg.CreatedAt = memoryNow().Format(time.RFC3339Nano)
	}
	op := entity.MemoryWriteOperation{ID: memoryWriteHash([]string{mem.ID, fmt.Sprint(rawID)}), MemoryID: mem.ID, TenantID: mem.TenantID, PrincipalID: permission.UserIDFromContext(ctx), RawID: rawID, UserID: msg.UserID, AgentID: msg.AgentID, SessionID: msg.SessionID, ValidAt: msg.CreatedAt, Origin: msg.Origin, State: "reserved"}
	if err := s.db.WithContext(ctx).Create(&op).Error; err != nil {
		return err
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return s.completeRawWrite(ctx, tx, &mem.Memory, &op, &msg) })
}

func lockRawTaskSource(tx *gorm.DB, task *entity.MemoryTask) error {
	var source entity.MemoryRawSource
	if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", memoryRawSourceID(task.MemoryID, task.SourceID)).Take(&source).Error; err != nil {
		return err
	}
	version := int64(memoryFloatParam(task.Input["source_version"], 0))
	if source.Forgotten || !source.Visible || source.Version != version {
		return fmt.Errorf("%w: Raw source is withdrawn or superseded", errPermanentMemoryTask)
	}
	return nil
}

func (s *MemoryMessageService) loadRawTaskInput(ctx context.Context, task *entity.MemoryTask) (MemoryMessage, error) {
	var mem entity.Memory
	if err := s.db.WithContext(ctx).Where("id = ?", task.MemoryID).Take(&mem).Error; err != nil {
		return MemoryMessage{}, err
	}
	row, err := s.memories.docEngine.GetChunk(ctx, MemoryIndexName(mem.TenantID), memoryRawSourceID(mem.ID, task.SourceID), []string{mem.ID})
	if err != nil {
		return MemoryMessage{}, err
	}
	doc, ok := row.(map[string]any)
	if !ok || !memoryAgentRowVisible(doc) {
		return MemoryMessage{}, fmt.Errorf("%w: Raw source not found", errPermanentMemoryTask)
	}
	var msg MemoryMessage
	err = json.Unmarshal([]byte(memoryStringParam(doc["raw_input_json"])), &msg)
	return msg, err
}

// transitionRawSource makes withdrawal authoritative before changing the
// search projection. A failed projection update cannot expose withdrawn text.
func (s *MemoryService) transitionRawSource(ctx context.Context, mem *entity.Memory, rawID int64, visible, forgotten bool) error {
	if !s.db.Migrator().HasTable(&entity.MemoryRawSource{}) {
		return nil
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if forgotten {
			if err := tx.Model(&entity.MemoryWriteOperation{}).Where("memory_id = ? AND raw_id = ?", mem.ID, rawID).Update("state", "forgotten").Error; err != nil {
				return err
			}
		}
		var locked entity.Memory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", mem.ID).Take(&locked).Error; err != nil {
			return err
		}
		var source entity.MemoryRawSource
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", memoryRawSourceID(mem.ID, rawID)).Take(&source).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if source.Forgotten {
			if visible {
				return NewMemoryAgentNotFoundError()
			}
			return nil
		}
		if source.Visible == visible && !forgotten {
			return nil
		}
		source.Visible = visible
		source.Forgotten = forgotten
		source.Version++
		if err := tx.Save(&source).Error; err != nil {
			return err
		}
		kind := "disabled"
		if visible {
			kind = "restored"
		}
		if forgotten {
			kind = "forgotten"
		}
		return tx.Create(&entity.MemoryRawChange{MemoryID: mem.ID, RawID: rawID, Version: source.Version, Kind: kind}).Error
	})
}

func (s *MemoryService) rawSourceReadable(ctx context.Context, memoryID string, rawID int64) (bool, error) {
	if s.db == nil || !s.db.Migrator().HasTable(&entity.MemoryRawSource{}) {
		return true, nil
	}
	var source entity.MemoryRawSource
	err := s.db.WithContext(ctx).Where("id = ?", memoryRawSourceID(memoryID, rawID)).Take(&source).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return source.Visible && !source.Forgotten, nil
}
