package migration

import (
	"context"
	"gorm.io/gorm"
	"ragflow/internal/entity"
)

func init() { register("Persist raw memory operations and source changes", migrateMemoryRawWrites) }

func migrateMemoryRawWrites(ctx context.Context, db *gorm.DB) error {
	return db.WithContext(ctx).AutoMigrate(&entity.MemoryWriteOperation{}, &entity.MemoryRawSource{}, &entity.MemoryRawChange{})
}
