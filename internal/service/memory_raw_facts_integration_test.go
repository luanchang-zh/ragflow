//go:build integration || e2e

package service_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"ragflow/internal/common"
	"ragflow/internal/engine"
	"ragflow/internal/entity"
	"ragflow/internal/ingestion/task"
	"ragflow/internal/service"
	"ragflow/internal/testutil"
)

// Capture the serialized message instead of delivering it to a shared broker.
type restartQueue struct {
	engine.MessageQueue
	messages []common.TaskMessage
}

func (q *restartQueue) PublishTask(_ string, payload []byte) error {
	var msg common.TaskMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return err
	}
	q.messages = append(q.messages, msg)
	return nil
}

// Exercise the production worker and compiler, including a provider error and
// the valid empty-extraction response, without sending test data off the host.
func TestRawWriteFactsWorker(t *testing.T) {
	if os.Getenv("RAW_WRITE_TEST") != "1" {
		t.Skip("requires scratch MySQL and Elasticsearch")
	}
	t.Setenv("ALLOW_ANY_HOST", "1")
	f := testutil.NewLiveMemoryFixture(t, "elasticsearch")
	task.InitKnowledgeCompilerDeps(f.DB, f.Engine)
	t.Cleanup(func() { task.InitKnowledgeCompilerDeps(nil, nil) })
	var prompts []string
	var mu sync.Mutex
	var offline atomic.Bool
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			http.Error(w, "provider rejected request", http.StatusBadRequest)
			return
		}
		var request struct{ Messages []struct{ Content string } }
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		mu.Lock()
		for _, msg := range request.Messages {
			prompts = append(prompts, msg.Content)
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"index":0,"message":{"role":"assistant","content":"{\"items\":[]}"},"finish_reason":"stop"}]}`)
	}))
	defer endpoint.Close()
	var emb entity.TenantModel
	if err := f.DB.Where("id = ?", f.FactsMemory.EmbdID).Take(&emb).Error; err != nil {
		t.Fatal(err)
	}
	chat := entity.TenantModel{ID: common.GenerateUUID(), ModelName: "scratch-chat", ModelType: int(entity.ModelTypeChat), ProviderID: emb.ProviderID, InstanceID: emb.InstanceID}
	if err := f.DB.Create(&chat).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.DB.Delete(&chat) })
	if err := f.DB.Model(&entity.TenantModelInstance{}).Where("id = ?", emb.InstanceID).Update("extra", fmt.Sprintf(`{"base_url":"%s/v1"}`, endpoint.URL)).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.DB.Model(f.FactsMemory).Update("llm_id", chat.ID).Error; err != nil {
		t.Fatal(err)
	}
	s := service.NewMemoryService(f.DB, f.Engine)
	mem := f.FactsMemory.ID
	exitFail := 1
	addedTwo := 2
	first := service.MemoryRawWriteTurn{
		UserInput:      "orange-marker",
		AgentResponse:  "peach-marker",
		ConversationAt: "2026-11-02T09:00:00+08:00",
		Execution: []service.MemoryExecutionItem{
			{Type: "read", Paths: []string{"rawonly_read_token_alpha.go"}},
			{Type: "search", Queries: []string{"rawonly_search_token_beta"}},
			{Type: "mcp", Tool: "github_issue", Status: "ok", Summary: "rawonly_mcp_token_gamma"},
			{Type: "edit", Path: "facts_edit_token_epsilon.go", Added: &addedTwo},
			{Type: "test", Command: "go test ./...", Status: "failed", ExitCode: &exitFail, Error: "facts_test_token_zeta"},
			{Type: "git", Action: "commit", Branch: "feat/pr4", Commit: "facts_git_token_eta", Status: "ok"},
			{Type: "user_decision", Question: "Keep hook only?", Decision: "facts_decision_token_theta"},
		},
		ExecutionOmitted: 3,
		Attachments: []service.MemoryTurnAttachment{
			{Count: 1, Filename: "rawonly_att_token_delta.png", MimeType: "image/png"},
		},
	}
	second := service.MemoryRawWriteTurn{UserInput: "violet-marker", AgentResponse: "green-marker", ConversationAt: "2026-11-01T09:00:00+08:00"}
	note := "standalone-marker " + strings.Repeat("a line of independent text. ", 50)
	for i, req := range []service.MemoryRawWriteRequest{
		{Origin: "hook", Messages: []service.MemoryRawWriteTurn{first}},
		{Origin: "hook", Messages: []service.MemoryRawWriteTurn{second}},
		{Origin: "agent", Content: &note},
	} {
		req.AgentID = "fixture"
		req.SessionID = "same-session"
		req.IdempotencyKey = fmt.Sprintf("facts-%d", i)
		var r *service.MemoryRawWriteReceipt
		if i == 0 {
			// Save a real Hook in a separate process, then kill its first
			// publication. No client replay is allowed on this recovery path.
			data, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRawWriteProcessRecovery$")
			cmd.Env = append(os.Environ(), "RAW_WRITE_CHILD_STAGE=committed", "RAW_WRITE_CHILD_OWNER="+f.UserID, "RAW_WRITE_CHILD_MEMORY="+mem, "RAW_WRITE_CHILD_REQUEST="+string(data))
			output, err := cmd.CombinedOutput()
			if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 77 {
				t.Fatalf("child: %v %s", err, output)
			}
			queue := &restartQueue{}
			s = service.NewMemoryService(f.DB, f.Engine, service.WithMemoryMQEngine(queue))
			if err := service.NewMemoryMessageService(s).ReconcileMemoryTasks(f.Context, 100); err != nil {
				t.Fatal(err)
			}
			var pending entity.MemoryTask
			if err := f.DB.Where("memory_id = ?", mem).Take(&pending).Error; err != nil {
				t.Fatal(err)
			}
			if len(queue.messages) != 1 || queue.messages[0].TaskID != pending.TaskID || queue.messages[0].TaskType != common.TaskTypeMemory {
				t.Fatalf("unexpected recovery wake-ups: %+v", queue.messages)
			}
			r = &service.MemoryRawWriteReceipt{ID: strconv.FormatInt(pending.SourceID, 10)}
		} else {
			var e *service.MemoryAgentError
			r, e = s.SaveRawMemory(f.Context, mem, &req)
			if e != nil {
				t.Fatal(e)
			}
		}
		var job entity.MemoryTask
		if err := f.DB.Where("memory_id = ? AND source_id = ?", mem, r.ID).Take(&job).Error; err != nil || strconv.FormatInt(job.SourceID, 10) != r.ID {
			t.Fatalf("source %s: %v", r.ID, err)
		}
		if i == 0 {
			offline.Store(true)
			if _, err := service.NewMemoryMessageService(s).HandleSaveToMemoryTask(f.Context, job.TaskID, "before"); err == nil {
				t.Fatal("expected provider failure")
			}
			if raw, e := s.GetAgentMemoryMessage(f.Context, mem, r.ID); e != nil || !strings.Contains(raw.Content, first.UserInput) {
				t.Fatalf("lost raw after error: %v", e)
			}
			if err := f.DB.Model(&job).Update("next_retry_at", nil).Error; err != nil {
				t.Fatal(err)
			}
			offline.Store(false)
		}
		mu.Lock()
		prompts = nil
		mu.Unlock()
		if _, err := service.NewMemoryMessageService(s).HandleSaveToMemoryTask(f.Context, job.TaskID, "after"); err != nil {
			t.Fatal(err)
		}
		if err := f.DB.Where("task_id = ?", job.TaskID).Take(&job).Error; err != nil || job.State != entity.MemoryTaskStateCompleted {
			t.Fatalf("state=%s err=%v", job.State, err)
		}
		mu.Lock()
		sent := strings.Join(prompts, "\n")
		mu.Unlock()
		if i == 2 {
			if !strings.Contains(sent, strings.TrimSpace(note)) || strings.Contains(sent, first.UserInput) {
				t.Fatalf("standalone input mixed or absent (%d bytes)", len(sent))
			}
		} else {
			for _, turn := range req.Messages {
				if !strings.Contains(sent, "User Input: "+turn.UserInput) || !strings.Contains(sent, "Agent Response: "+turn.AgentResponse) {
					t.Fatalf("missing input for %s (%d bytes)", turn.UserInput, len(sent))
				}
			}
			// Raw-only execution fields & attachments MUST NEVER leak into Facts prompts
			// (neither on the original batch after process recovery nor in same-session follow-up context!).
			for _, forbidden := range []string{
				"rawonly_read_token_alpha",
				"rawonly_search_token_beta",
				"rawonly_mcp_token_gamma",
				"rawonly_att_token_delta",
				"[omitted]",
				"Execution Omitted:",
			} {
				if strings.Contains(sent, forbidden) {
					t.Fatalf("batch %d leaked Raw-only token %q into Facts LLM prompt:\n%s", i, forbidden, sent)
				}
			}
			if i == 0 {
				// Facts-eligible evidence MUST appear on Batch 0 (including after process crash recovery!).
				for _, required := range []string{
					"Tool Evidence:",
					"facts_edit_token_epsilon.go",
					"facts_test_token_zeta",
					"facts_git_token_eta",
					"facts_decision_token_theta",
				} {
					if !strings.Contains(sent, required) {
						t.Fatalf("batch 0 missing Facts-eligible evidence %q in prompt:\n%s", required, sent)
					}
				}
				// Verify Raw itself still preserves the Raw-only tokens!
				rawDoc, re := s.GetAgentMemoryMessage(f.Context, mem, r.ID)
				if re != nil || !strings.Contains(rawDoc.Content, "rawonly_read_token_alpha.go") || !strings.Contains(rawDoc.Content, "rawonly_att_token_delta.png") {
					t.Fatalf("raw readback lost raw-only tokens: %+v err=%v", rawDoc, re)
				}
			}
		}
	}
	// Facts-disabled memory (Raw-only) MUST NOT create any MemoryTask for enhanced Hook batches!
	if _, e := s.SaveRawMemory(f.Context, f.RawMemory.ID, &service.MemoryRawWriteRequest{
		Origin:         "hook",
		AgentID:        "fixture",
		SessionID:      "raw-only-session",
		IdempotencyKey: "facts-disabled-check",
		Messages:       []service.MemoryRawWriteTurn{first},
	}); e != nil {
		t.Fatal(e)
	}
	var rawOnlyTasks int64
	f.DB.Model(&entity.MemoryTask{}).Where("memory_id = ?", f.RawMemory.ID).Count(&rawOnlyTasks)
	if rawOnlyTasks != 0 {
		t.Fatalf("expected 0 facts tasks on Raw-only memory, got %d", rawOnlyTasks)
	}
}
