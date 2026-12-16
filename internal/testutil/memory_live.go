//go:build integration || e2e

package testutil

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine"
	"ragflow/internal/engine/elasticsearch"
	"ragflow/internal/engine/infinity"
	"ragflow/internal/engine/opensearch"
	"ragflow/internal/entity"
	"ragflow/internal/permission"
	"ragflow/internal/server/config"
)

type LiveMemoryFixture struct {
	DB          *gorm.DB
	Engine      engine.DocEngine
	Context     context.Context
	UserID      string
	RawMemory   *entity.Memory
	FactsMemory *entity.Memory
}

// NewLiveMemoryFixture uses an explicitly designated scratch relational DB
// and real document engine. It never uses a substitute for the write path.
func NewLiveMemoryFixture(t *testing.T, kind string) *LiveMemoryFixture {
	t.Helper()
	dsn := os.Getenv("RAW_WRITE_MYSQL_DSN")
	if dsn == "" {
		t.Fatal("RAW_WRITE_MYSQL_DSN must designate a scratch database")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: NewDBLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&entity.Memory{}, &entity.User{}, &entity.UserTenant{}, &entity.Tenant{}, &entity.Task{}, &entity.MemoryTask{}, &entity.MemoryWriteOperation{}, &entity.MemoryRawSource{}, &entity.MemoryRawChange{}, &entity.TenantModelProvider{}, &entity.TenantModelInstance{}, &entity.TenantModel{}); err != nil {
		t.Fatal(err)
	}
	orig := dao.DB
	dao.DB = db
	t.Cleanup(func() { dao.DB = orig; conn, _ := db.DB(); _ = conn.Close() })
	uid := common.GenerateUUID()
	ctx := permission.WithIdentity(context.Background(), uid, uid)
	var doc engine.DocEngine
	switch kind {
	case "elasticsearch":
		doc, err = elasticsearch.NewEngine(ctx, config.ElasticsearchConfig{Hosts: "http://127.0.0.1:1200", Username: "elastic", Password: os.Getenv("RAW_WRITE_ES_PASSWORD")})
	case "opensearch":
		doc, err = opensearch.NewEngine(ctx, config.OpenSearchConfig{Hosts: "http://127.0.0.1:19600"})
	case "infinity":
		doc, err = infinity.NewEngine(ctx, config.InfinityConfig{URI: "127.0.0.1:19617", DBName: "coding_memory_step2"})
	default:
		t.Fatalf("unsupported test engine %s", kind)
	}
	if err != nil {
		t.Fatal(err)
	}
	status := "1"
	if err := db.Create(&entity.User{ID: uid, Nickname: "Raw write test", Status: &status, IsActive: "1"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&entity.Tenant{ID: uid, Status: &status}).Error; err != nil {
		t.Fatal(err)
	}
	owner := &entity.UserTenant{ID: common.GenerateUUID(), TenantID: uid, UserID: uid, Role: "owner", Status: &status}
	provider := &entity.TenantModelProvider{ID: common.GenerateUUID(), UserID: uid, TenantID: uid, ProviderName: "OpenAI-API-Compatible"}
	instance := &entity.TenantModelInstance{ID: common.GenerateUUID(), ProviderID: provider.ID, InstanceName: "local", APIKey: "test", Extra: `{"base_url":"http://127.0.0.1:1/v1"}`}
	model := &entity.TenantModel{ID: common.GenerateUUID(), ProviderID: provider.ID, InstanceID: instance.ID, ModelName: "offline-embedding", ModelType: int(entity.ModelTypeEmbedding), Extra: `{"max_dimension":8}`}
	for _, record := range []any{owner, provider, instance, model} {
		if err := db.Create(record).Error; err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Delete(record) })
	}
	f := &LiveMemoryFixture{DB: db, Engine: doc, Context: ctx, UserID: uid}
	for i, typ := range []int64{dao.MemoryTypeRaw, dao.MemoryTypeRaw | dao.MemoryTypeFacts} {
		m := &entity.Memory{ID: common.GenerateUUID(), Name: fmt.Sprintf("raw-write-%d-%d", i, time.Now().UnixNano()), TenantID: uid, UserID: uid, MemoryType: typ, StorageType: "table", EmbdID: model.ID, LLMID: "offline-chat", Permissions: "me", MemorySize: 64 << 20, ForgettingPolicy: "FIFO"}
		if err := db.Create(m).Error; err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			f.RawMemory = m
		} else {
			f.FactsMemory = m
		}
		t.Cleanup(func() { _ = doc.DropChunkStore(context.Background(), "memory_"+uid, m.ID) })
	}
	t.Cleanup(func() {
		for _, m := range []*entity.Memory{f.RawMemory, f.FactsMemory} {
			db.Where("memory_id = ?", m.ID).Delete(&entity.MemoryWriteOperation{})
			db.Where("memory_id = ?", m.ID).Delete(&entity.MemoryRawSource{})
			db.Where("memory_id = ?", m.ID).Delete(&entity.MemoryRawChange{})
			db.Where("memory_id = ?", m.ID).Delete(&entity.MemoryTask{})
			db.Where("doc_id = ?", m.ID).Delete(&entity.Task{})
			db.Where("id = ?", m.ID).Delete(&entity.Memory{})
		}
		db.Where("id = ?", uid).Delete(&entity.User{})
		db.Where("id = ?", uid).Delete(&entity.Tenant{})
	})
	return f
}
