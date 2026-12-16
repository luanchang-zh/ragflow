package entity

import "time"

// MemoryWriteOperation contains no original text. Its key scopes an operation
// to the owning tenant, memory and authenticated principal.
type MemoryWriteOperation struct {
	ID          string     `gorm:"primaryKey;size:64"`
	MemoryID    string     `gorm:"size:32;not null;index"`
	TenantID    string     `gorm:"size:32;not null"`
	PrincipalID string     `gorm:"size:32;not null"`
	PayloadHash string     `gorm:"size:64;not null"`
	RawID       int64      `gorm:"not null"`
	UserID      string     `gorm:"size:128;not null"`
	AgentID     string     `gorm:"size:128;not null"`
	SessionID   string     `gorm:"size:128;not null"`
	ValidAt     string     `gorm:"size:64;not null"`
	Origin      string     `gorm:"size:16;not null"`
	State       string     `gorm:"size:16;not null;index:idx_raw_reservation_due,priority:1"`
	NextCheckAt *time.Time `gorm:"index:idx_raw_reservation_due,priority:2"`
}

func (MemoryWriteOperation) TableName() string { return "memory_write_operation" }

// MemoryRawSource is the authoritative visibility and version of a new Raw.
type MemoryRawSource struct {
	ID                string     `gorm:"primaryKey;size:64"`
	MemoryID          string     `gorm:"size:32;not null;index"`
	RawID             int64      `gorm:"not null"`
	Version           int64      `gorm:"not null"`
	Visible           bool       `gorm:"not null"`
	Forgotten         bool       `gorm:"not null"`
	NextVectorRetryAt *time.Time `gorm:"index"`
	VectorReady       bool       `gorm:"not null"`
}

func (MemoryRawSource) TableName() string { return "memory_raw_source" }

// MemoryRawChange orders writes and visibility changes independently of the
// time when the material happened. Sequence gaps are allowed within a memory.
type MemoryRawChange struct {
	Sequence uint64 `gorm:"primaryKey;autoIncrement"`
	MemoryID string `gorm:"size:32;not null;index"`
	RawID    int64  `gorm:"not null"`
	Version  int64  `gorm:"not null"`
	Kind     string `gorm:"size:16;not null"`
}

func (MemoryRawChange) TableName() string { return "memory_raw_change" }
