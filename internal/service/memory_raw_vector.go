package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"ragflow/internal/common"
	"ragflow/internal/entity"
	"ragflow/internal/entity/models"
	"ragflow/internal/permission"
)

// rawVectorSize uses only the configured model catalog. The write path must
// work without an embedding endpoint, even for the first document.
func rawVectorSize(info *models.ModelInfo) (int, error) {
	if info != nil && info.Catalog != nil {
		catalog := info.Catalog
		if catalog.MaxDimension != nil && *catalog.MaxDimension > 0 {
			return *catalog.MaxDimension, nil
		}
		var size int
		for _, dim := range catalog.Dimensions {
			size = max(size, dim)
		}
		if size > 0 {
			return size, nil
		}
	}
	return 0, errors.New("embedding model has no configured vector size")
}

// ReconcileRawVectors fills vectors in place. It never replaces the original
// document, including on Infinity, whose InsertChunks replaces existing rows.
func (s *MemoryService) ReconcileRawVectors(ctx context.Context, limit int) error {
	var sources []entity.MemoryRawSource
	now := memoryNow()
	if err := s.db.WithContext(ctx).Where("vector_ready = ? AND visible = ? AND forgotten = ? AND (next_vector_retry_at IS NULL OR next_vector_retry_at <= ?)", false, true, false, now).Limit(limit).Find(&sources).Error; err != nil {
		return err
	}
	var allErr error
	for _, source := range sources {
		if ctx.Err() != nil {
			return errors.Join(allErr, ctx.Err())
		}
		err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", source.ID).Take(&source).Error; err != nil {
				return err
			}
			if source.VectorReady || !source.Visible || source.Forgotten {
				return nil
			}
			mem, err := s.getMemoryConfig(ctx, source.MemoryID)
			if err != nil {
				return err
			}
			row, err := s.docEngine.GetChunk(ctx, MemoryIndexName(mem.TenantID), source.ID, []string{mem.ID})
			if err != nil {
				return err
			}
			doc, ok := row.(map[string]any)
			if !ok || !memoryAgentRowVisible(doc) {
				return errors.New("Raw source is not readable")
			}
			modelCtx := permission.WithIdentity(ctx, mem.UserID, mem.TenantID)
			model, err := NewModelFactory().NewEmbeddingModel(modelCtx, mem.EmbdID)
			if err != nil {
				return err
			}
			var input storedRawInput
			if err := json.Unmarshal([]byte(memoryStringParam(doc["raw_input_json"])), &input); err != nil {
				return err
			}
			size := input.VectorSize
			if size <= 0 {
				return errors.New("missing stored raw vector size")
			}
			vectors, err := model.Embed(modelCtx, models.EmbedRequest{Texts: []string{memoryStringParam(doc["content"])}}, &models.EmbeddingConfig{Dimension: size}, nil)
			if err != nil {
				return err
			}
			if len(vectors) != 1 || len(vectors[0].Embedding) != size {
				return fmt.Errorf("expected one raw embedding of dimension %d", size)
			}
			vector := vectors[0].Embedding
			if err := s.docEngine.UpdateChunks(ctx, map[string]any{"id": source.ID}, map[string]any{common.VectorColumnName(size): vector}, MemoryIndexName(mem.TenantID), mem.ID); err != nil {
				return err
			}
			return tx.Model(&source).Updates(map[string]any{"vector_ready": true, "next_vector_retry_at": nil}).Error
		})
		if err != nil {
			retry := now.Add(30 * time.Second)
			writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			updateErr := s.db.WithContext(writeCtx).Model(&entity.MemoryRawSource{}).Where("id = ? AND vector_ready = ?", source.ID, false).Update("next_vector_retry_at", retry).Error
			cancel()
			allErr = errors.Join(allErr, fmt.Errorf("Raw vector reconciliation: %w", err), updateErr)
		}
	}
	return allErr
}
