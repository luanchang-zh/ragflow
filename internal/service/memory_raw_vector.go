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
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"gorm.io/gorm"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/entity"
	"ragflow/internal/entity/models"
	"ragflow/internal/permission"
)

// rawVectorSize reads only the configured model catalog. Saving a Raw must work
// with the embedding endpoint offline.
func rawVectorSize(info *models.ModelInfo) (int, error) {
	if info != nil && info.Catalog != nil {
		catalog := info.Catalog
		if catalog.MaxDimension != nil && *catalog.MaxDimension > 0 {
			return *catalog.MaxDimension, nil
		}
		best := 0
		for _, dim := range catalog.Dimensions {
			if dim > best {
				best = dim
			}
		}
		if best > 0 {
			return best, nil
		}
	}
	if info != nil && strings.EqualFold(strings.TrimSpace(info.ProviderName), "Builtin") {
		// Builtin embedding models ship in the desktop app without a provider
		// catalog row; their known embedding dimensions still allow Raw to be
		// persisted offline while async vector backfill waits for a local TEI.
		switch strings.TrimSpace(info.Name) {
		case "BAAI/bge-small-en-v1.5":
			return 384, nil
		case "BAAI/bge-m3", "Qwen/Qwen3-Embedding-0.6B":
			return 1024, nil
		}
	}
	return 0, errors.New("embedding model has no configured vector size")
}

func (s *MemoryService) resolveRawVectorSize(ctx context.Context, mem *entity.Memory) (int, error) {
	if s == nil || s.db == nil || mem == nil {
		return 0, errors.New("memory is not initialized")
	}
	modelCtx := permission.WithIdentity(ctx, mem.UserID, mem.TenantID)
	info, err := NewModelFactory().ResolveInfo(modelCtx, entity.ModelTypeEmbedding, mem.EmbdID)
	if err != nil {
		return 0, fmt.Errorf("resolve memory embedding model: %w", err)
	}
	size, err := rawVectorSize(info)
	if err != nil {
		return 0, fmt.Errorf("configure the embedding model dimension before saving: %w", err)
	}
	return size, nil
}

// resumeVectorizeTask executes the independent Raw embedding task state
// machine (pending -> completed). It never creates or extracts Facts and never
// rewrites the Raw body; failures are retried by the shared memory task lease
// machinery with bounded attempts.
func (s *MemoryMessageService) resumeVectorizeTask(ctx context.Context, task *entity.MemoryTask, leaseOwner string) error {
	switch task.State {
	case entity.MemoryTaskStateCompleted, entity.MemoryTaskStateFailed:
		return nil
	case entity.MemoryTaskStatePending:
		return s.vectorizeRawTask(ctx, task, leaseOwner)
	default:
		return fmt.Errorf("%w: vectorize task %s has state %q", errPermanentMemoryTask, task.TaskID, task.State)
	}
}

func (s *MemoryMessageService) vectorizeRawTask(ctx context.Context, task *entity.MemoryTask, leaseOwner string) error {
	if s == nil || s.memories == nil || s.memories.db == nil || s.memories.docEngine == nil {
		return errors.New("memory: vectorize storage is not initialized")
	}
	mem, err := s.memories.getMemoryConfig(ctx, task.MemoryID)
	if err != nil {
		return classifyMemoryTaskDependencyError(err)
	}
	ctx = permission.WithIdentity(ctx, mem.Memory.UserID, mem.Memory.TenantID)
	ctx = permission.WithTenantID(ctx, mem.Memory.TenantID)
	row, err := s.memories.getMemoryDocument(ctx, mem.TenantID, mem.ID, task.SourceID)
	if err != nil {
		return fmt.Errorf("memory: load raw source for vectorize: %w", err)
	}
	if !visibleRawDocument(row) {
		return fmt.Errorf("%w: Raw source is hidden, forgotten, or missing", errPermanentMemoryTask)
	}
	var stored storedRawCapture
	rawInput := strings.TrimSpace(memoryStringParam(row["raw_input_json"]))
	if rawInput == "" {
		return fmt.Errorf("%w: Raw source has no stored input", errPermanentMemoryTask)
	}
	if err := json.Unmarshal([]byte(rawInput), &stored); err != nil {
		return fmt.Errorf("%w: decode stored raw input: %v", errPermanentMemoryTask, err)
	}
	size := stored.VectorSize
	if size <= 0 {
		size = int(memoryFloatParam(task.Input["vector_size"], 0))
	}
	if size <= 0 {
		size, err = s.memories.resolveRawVectorSize(ctx, &mem.Memory)
		if err != nil {
			return classifyMemoryTaskDependencyError(err)
		}
	}
	content := memoryStringParam(row["content"])
	if strings.TrimSpace(content) == "" && len(stored.MemoryMessage.turns()) > 0 {
		content = renderTranscript(stored.MemoryMessage.turns())
	}
	if strings.TrimSpace(content) == "" {
		return fmt.Errorf("%w: Raw source content is empty", errPermanentMemoryTask)
	}
	vector, err := s.embedRawContent(ctx, mem, content, size)
	if err != nil {
		return classifyMemoryTaskDependencyError(err)
	}
	// Re-check the document immediately before writing the vector so a hidden,
	// forgotten, or deleted Raw is never restored by a stale task.
	current, err := s.memories.getMemoryDocument(ctx, mem.TenantID, mem.ID, task.SourceID)
	if err != nil {
		return fmt.Errorf("memory: recheck raw source before vector update: %w", err)
	}
	if !visibleRawDocument(current) {
		return fmt.Errorf("%w: Raw source was withdrawn before vector update", errPermanentMemoryTask)
	}
	docID := memoryRawSourceID(mem.ID, task.SourceID)
	if err := s.memories.docEngine.UpdateChunks(ctx,
		map[string]any{"id": docID},
		map[string]any{common.VectorColumnName(size): vector},
		MemoryIndexName(mem.TenantID), mem.ID); err != nil {
		if isMessageDocumentNotFound(err) {
			return fmt.Errorf("%w: Raw source disappeared before vector update", errPermanentMemoryTask)
		}
		return fmt.Errorf("memory: update raw vector: %w", err)
	}
	return s.withOwnedMemoryWork(ctx, task, leaseOwner, func(tx *gorm.DB, memory *entity.Memory, _ *entity.MemoryTask) (string, error) {
		ok, completeErr := s.memoryTaskDAO.Complete(ctx, tx, task, leaseOwner, "Raw vector generated.", memoryNow())
		if completeErr != nil {
			return "", completeErr
		}
		if !ok {
			return "", dao.ErrMemoryTaskLeaseLost
		}
		return "", nil
	})
}

func (s *MemoryMessageService) embedRawContent(ctx context.Context, mem *CreateMemoryResponse, content string, size int) ([]float64, error) {
	var vector []float64
	err := dao.InvokeWithGroupFailover(ctx, s.db, mem.TenantID, entity.ModelTypeEmbedding, mem.EmbdID,
		func(ctx context.Context) (*models.EmbeddingModel, error) {
			return NewModelFactory().NewEmbeddingModel(permission.WithTenantID(ctx, mem.TenantID), mem.EmbdID)
		}, nil,
		func(ctx context.Context, embeddingModel *models.EmbeddingModel) error {
			if err := memoryTaskContextError(ctx); err != nil {
				return err
			}
			vectors, embedErr := embeddingModel.Embed(ctx, models.EmbedRequest{Texts: []string{content}}, &models.EmbeddingConfig{Dimension: size}, nil)
			if embedErr != nil {
				return fmt.Errorf("embed raw memory: %w", embedErr)
			}
			if len(vectors) != 1 || len(vectors[0].Embedding) != size {
				return fmt.Errorf("expected one raw embedding of dimension %d", size)
			}
			vector = vectors[0].Embedding
			return nil
		}, func(m *models.EmbeddingModel) string { return m.ModelID }, AuxChatFailoverCanRetry)
	if err != nil {
		return nil, err
	}
	if len(vector) != size {
		return nil, fmt.Errorf("expected one raw embedding of dimension %d", size)
	}
	return vector, nil
}
