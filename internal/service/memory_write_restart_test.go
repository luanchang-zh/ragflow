//go:build integration || e2e

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"testing"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine/elasticsearch"
	"ragflow/internal/entity"
	"ragflow/internal/permission"
	"ragflow/internal/server/config"
	"ragflow/internal/testutil"
)

// The child exits without deferred cleanup. Only the parent owns the fixture.
func TestRawWriteProcessRecovery(t *testing.T) {
	if os.Getenv("RAW_WRITE_TEST") != "1" {
		t.Skip("requires scratch MySQL and Elasticsearch")
	}
	if stage := os.Getenv("RAW_WRITE_CHILD_STAGE"); stage != "" {
		rawWriteChild(t, stage)
		return
	}
	f := testutil.NewLiveMemoryFixture(t, "elasticsearch")
	mem := f.FactsMemory
	service := NewMemoryService(f.DB, f.Engine)
	for _, stage := range []string{"reserved", "stored", "committed"} {
		t.Run(stage, func(t *testing.T) {
			run := func(action string, code int) {
				t.Helper()
				cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRawWriteProcessRecovery$")
				cmd.Env = append(os.Environ(), "RAW_WRITE_CHILD_STAGE="+action, "RAW_WRITE_CHILD_OWNER="+f.UserID, "RAW_WRITE_CHILD_MEMORY="+mem.ID, "RAW_WRITE_CHILD_KEY="+stage)
				output, err := cmd.CombinedOutput()
				if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != code {
					t.Fatalf("%s: %v %s", action, err, output)
				}
			}
			run(stage, 77)
			var op entity.MemoryWriteOperation
			opID := memoryWriteHash([]string{f.UserID, mem.ID, f.UserID, stage})
			if err := f.DB.Where("id = ?", opID).Take(&op).Error; err != nil {
				t.Fatal(err)
			}
			count := func(model any, field string, want int64) {
				t.Helper()
				var n int64
				if err := f.DB.Model(model).Where("memory_id = ? AND "+field+" = ?", mem.ID, op.RawID).Count(&n).Error; err != nil || n != want {
					t.Fatalf("%T: got %d want %d, %v", model, n, want, err)
				}
			}
			id := strconv.FormatInt(op.RawID, 10)
			if stage != "committed" {
				count(&entity.MemoryTask{}, "source_id", 0)
			}
			if stage == "reserved" {
				if _, e := service.GetAgentMemoryMessage(f.Context, mem.ID, id); e == nil {
					t.Fatal("read unpersisted Raw")
				}
				run("replay", 0)
			} else {
				run("reconcile", 0)
			}
			run("replay", 0)
			count(&entity.MemoryRawSource{}, "raw_id", 1)
			count(&entity.MemoryRawChange{}, "raw_id", 1)
			count(&entity.MemoryTask{}, "source_id", 1)
			raw, e := service.GetAgentMemoryMessage(f.Context, mem.ID, id)
			if e != nil || raw.Content != "restart "+stage {
				t.Fatalf("read after restart=%+v %v", raw, e)
			}
			if err := service.ForgetMessage(f.Context, mem.ID, op.RawID); err != nil {
				t.Fatal(err)
			}
			run("forgotten", 0)
			var task entity.MemoryTask
			if err := f.DB.Where("memory_id = ? AND source_id = ?", mem.ID, op.RawID).Take(&task).Error; err != nil {
				t.Fatal(err)
			}
			worker := NewMemoryMessageService(service)
			if _, err := worker.HandleSaveToMemoryTask(f.Context, task.TaskID, "late-worker"); !errors.Is(err, errPermanentMemoryTask) {
				t.Fatalf("late worker error=%v", err)
			}
			if _, e := service.GetAgentMemoryMessage(f.Context, mem.ID, id); e == nil || e.Code != MemoryAgentErrNotFound {
				t.Fatalf("late worker revived source: %v", e)
			}
		})
	}
}

// Exit at the queue boundary before the durable task can be delivered.
type exitBeforePublish struct{ taskID string }

func (p exitBeforePublish) PublishTaskMessage(_ string, msg common.TaskMessage) error {
	if msg.TaskID == p.taskID && msg.TaskType == common.TaskTypeMemory {
		os.Exit(77)
	}
	return nil
}

func rawWriteChild(t *testing.T, stage string) {
	db, err := gorm.Open(mysql.Open(os.Getenv("RAW_WRITE_MYSQL_DSN")), &gorm.Config{Logger: testutil.NewDBLogger()})
	if err != nil {
		t.Fatal(err)
	}
	dao.DB = db
	owner, mem, key := os.Getenv("RAW_WRITE_CHILD_OWNER"), os.Getenv("RAW_WRITE_CHILD_MEMORY"), os.Getenv("RAW_WRITE_CHILD_KEY")
	ctx := permission.WithIdentity(context.Background(), owner, owner)
	doc, err := elasticsearch.NewEngine(ctx, config.ElasticsearchConfig{Hosts: "http://127.0.0.1:1200", Username: "elastic", Password: os.Getenv("RAW_WRITE_ES_PASSWORD")})
	if err != nil {
		t.Fatal(err)
	}
	s := NewMemoryService(db, doc)
	if stage == "reserved" {
		err = db.Callback().Create().After("gorm:commit_or_rollback_transaction").Register("test:reserved", func(tx *gorm.DB) {
			if tx.Statement.Table == "memory_write_operation" && tx.Error == nil {
				os.Exit(77)
			}
		})
	} else if stage == "stored" {
		err = db.Callback().Create().Before("gorm:create").Register("test:stored", func(tx *gorm.DB) {
			if tx.Statement.Table == "memory_raw_source" {
				os.Exit(77)
			}
		})
	} else if stage == "reconcile" {
		publisher := &recordingTaskPublisher{}
		worker := NewMemoryMessageService(s)
		worker.taskPublisher = publisher
		if err := worker.ReconcileMemoryTasks(ctx, 100); err != nil {
			t.Fatal(err)
		}
		var op entity.MemoryWriteOperation
		if err := db.Where("id = ?", memoryWriteHash([]string{owner, mem, owner, key})).Take(&op).Error; err != nil || op.State != "saved" {
			t.Fatalf("reconcile=%s err=%v", op.State, err)
		}
		var task entity.MemoryTask
		if err := db.Where("memory_id = ? AND source_id = ?", mem, op.RawID).Take(&task).Error; err != nil {
			t.Fatal(err)
		}
		delivered := 0
		for _, msg := range publisher.messages {
			if msg.TaskID == task.TaskID && msg.TaskType == common.TaskTypeMemory {
				delivered++
			}
		}
		if delivered != 1 {
			t.Fatalf("wake-ups after restart = %d", delivered)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	text := "restart " + key
	req := &MemoryRawWriteRequest{IdempotencyKey: key, Origin: "agent", Content: &text}
	if data := os.Getenv("RAW_WRITE_CHILD_REQUEST"); data != "" {
		req = new(MemoryRawWriteRequest)
		if err := json.Unmarshal([]byte(data), req); err != nil {
			t.Fatal(err)
		}
	}
	r, e := s.SaveRawMemory(ctx, mem, req)
	if stage == "forgotten" {
		if r != nil || e == nil || e.Code != MemoryAgentErrNotFound {
			t.Fatalf("forgotten replay=%+v %v", r, e)
		}
		return
	}
	if e != nil {
		t.Fatal(e)
	}
	if stage == "committed" {
		var task entity.MemoryTask
		if err := db.Where("memory_id = ? AND source_id = ?", mem, r.ID).Take(&task).Error; err != nil || task.State != entity.MemoryTaskStatePending {
			t.Fatalf("expected committed pending task: %v %s", err, task.State)
		}
		worker := NewMemoryMessageService(s)
		worker.taskPublisher = exitBeforePublish{taskID: task.TaskID}
		t.Fatalf("expected exit before delivery, got %v", worker.ReconcileMemoryTasks(ctx, 100))
	}
	var op entity.MemoryWriteOperation
	if err := db.Where("id = ?", memoryWriteHash([]string{owner, mem, owner, key})).Take(&op).Error; err != nil || !r.Deduplicated || r.ID != fmt.Sprint(op.RawID) {
		t.Fatalf("unexpected replay=%+v %v", r, err)
	}
}

func TestRawWriteUnknownOutcome(t *testing.T) {
	if os.Getenv("RAW_WRITE_TEST") != "1" {
		t.Skip("requires scratch MySQL and Elasticsearch")
	}
	f := testutil.NewLiveMemoryFixture(t, "elasticsearch")
	s := NewMemoryService(f.DB, f.Engine)
	// Cancel after the real document write and before the SQL commit.
	ctx, cancel := context.WithCancel(f.Context)
	defer cancel()
	if err := f.DB.Callback().Create().Before("gorm:create").Register("test:interrupt", func(tx *gorm.DB) {
		if tx.Statement.Table == "memory_raw_source" {
			cancel()
		}
	}); err != nil {
		t.Fatal(err)
	}
	text := "unkeyed marker"
	r, e := s.SaveRawMemory(ctx, f.RawMemory.ID, &MemoryRawWriteRequest{Origin: "agent", Content: &text})
	if r != nil || e == nil || e.Code != MemoryAgentErrOutcomeUnknown || e.Retryable {
		t.Fatalf("unkeyed uncertain outcome %+v %v", r, e)
	}
	if err := f.DB.Callback().Create().Remove("test:interrupt"); err != nil {
		t.Fatal(err)
	}
	// A permanently empty reservation at the front must not starve this Raw.
	empty := entity.MemoryWriteOperation{ID: "00000000" + f.UserID, MemoryID: f.RawMemory.ID, RawID: 1, State: "reserved"}
	if err := f.DB.Create(&empty).Error; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.ReconcileRawWrites(f.Context, 1); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.DB.Take(&empty).Error; err != nil || empty.NextCheckAt == nil || empty.State != "reserved" {
		t.Fatalf("empty reservation not deferred: %v", err)
	}
	var op entity.MemoryWriteOperation
	if err := f.DB.Where("memory_id = ? AND id <> ?", f.RawMemory.ID, empty.ID).Take(&op).Error; err != nil || op.State != "saved" {
		t.Fatalf("unkeyed recovery: %v %s", err, op.State)
	}
}
