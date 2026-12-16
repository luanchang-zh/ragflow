//go:build integration || e2e

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ragflow/internal/entity"
	"ragflow/internal/permission"
	"ragflow/internal/testutil"
)

func TestRawWriteRealEngines(t *testing.T) {
	if os.Getenv("RAW_WRITE_TEST") != "1" {
		t.Skip("requires designated scratch MySQL and three real engines")
	}
	for _, kind := range strings.Split(os.Getenv("RAW_WRITE_ENGINES"), ",") {
		t.Run(kind, func(t *testing.T) {
			f := testutil.NewLiveMemoryFixture(t, kind)
			s := NewMemoryService(f.DB, f.Engine)
			// Only the remote model response is controlled. Run the real driver,
			// storage, retry scanner and document update for each backend.
			var calls, dimension atomic.Int32
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var body struct {
					Input      []string
					Dimensions int
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Input) != 1 || body.Dimensions != 8 {
					t.Errorf("unexpected embedding request: %+v, %v", body, err)
				}
				n := dimension.Load()
				if n == 0 {
					http.Error(w, "offline", http.StatusServiceUnavailable)
					return
				}
				vector := make([]float64, n)
				vector[0] = 1
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(map[string]any{"data": []any{map[string]any{"index": 0, "embedding": vector}}})
			}))
			defer endpoint.Close()
			var model entity.TenantModel
			if err := f.DB.Where("id = ?", f.RawMemory.EmbdID).Take(&model).Error; err != nil {
				t.Fatal(err)
			}
			if err := f.DB.Model(&entity.TenantModelInstance{}).Where("id = ?", model.InstanceID).Update("extra", fmt.Sprintf(`{"base_url":"%s/v1"}`, endpoint.URL)).Error; err != nil {
				t.Fatal(err)
			}
			t.Setenv("ALLOW_ANY_HOST", "1")
			text := "  # Durable Raw\n\n原话 SearchFacts keywordmarker\n\n```go\nconst path = \"C:\\\\notes\"\n```\n  "
			req := &MemoryRawWriteRequest{Origin: "agent", IdempotencyKey: "first-note", Content: &text}
			first, e := s.SaveRawMemory(f.Context, f.RawMemory.ID, req)
			if e != nil {
				t.Fatalf("save=%v recovery=%v", e, s.ReconcileRawWrites(f.Context, 100))
			}
			if first.Deduplicated || first.Origin != "agent" || first.Status != "saved" {
				t.Fatalf("first=%+v", first)
			}
			assertRead := func(receipt *MemoryRawWriteReceipt, want string) {
				t.Helper()
				r, e := s.GetAgentMemoryMessage(f.Context, f.RawMemory.ID, receipt.ID)
				if e != nil || r.ID != receipt.ID || r.Content != want || r.Origin != receipt.Origin {
					t.Fatalf("read=%+v err=%v want=%q", r, e, want)
				}
			}
			assertRead(first, text)
			if calls.Load() != 0 {
				t.Fatal("raw write contacted the embedding endpoint")
			}
			sourceID := memoryRawSourceID(f.RawMemory.ID, mustRawID(t, first.ID))
			checkVector := func(ready bool) {
				t.Helper()
				row, err := f.Engine.GetChunk(f.Context, MemoryIndexName(f.UserID), sourceID, []string{f.RawMemory.ID})
				if err != nil || row == nil {
					t.Fatalf("read back vector: %v", err)
				}
				doc := row.(map[string]any)
				value := doc["content_embed"]
				if !ready && kind != "infinity" {
					if value != nil {
						t.Fatalf("unexpected initial vector %v", value)
					}
				} else {
					data, _ := json.Marshal(value)
					var got []float64
					if err := json.Unmarshal(data, &got); err != nil || len(got) != 8 || (ready && got[0] != 1) || (!ready && got[0] != 0) {
						t.Fatalf("ready=%t vector=%s err=%v", ready, data, err)
					}
				}
				var source entity.MemoryRawSource
				if err := f.DB.Where("id = ?", sourceID).Take(&source).Error; err != nil || source.VectorReady != ready {
					t.Fatalf("source=%+v err=%v", source, err)
				}
				assertRead(first, text)
			}
			checkVector(false)
			// A changed provider default must not change the original column.
			if err := f.DB.Model(&model).Update("extra", `{"max_dimension":16}`).Error; err != nil {
				t.Fatal(err)
			}
			for _, dim := range []int32{0, 4, 8} {
				dimension.Store(dim)
				if err := f.DB.Model(&entity.MemoryRawSource{}).Where("id = ?", sourceID).Update("next_vector_retry_at", nil).Error; err != nil {
					t.Fatal(err)
				}
				before := calls.Load()
				err := s.ReconcileRawVectors(f.Context, 10)
				if calls.Load() == before || (err == nil) != (dim == 8) {
					t.Fatalf("backfill dimension=%d calls=%d error=%v", dim, calls.Load()-before, err)
				}
				checkVector(dim == 8)
			}
			if err := f.DB.Model(&model).Update("extra", `{"max_dimension":8}`).Error; err != nil {
				t.Fatal(err)
			}
			dimension.Store(0)
			second, e := NewMemoryService(f.DB, f.Engine).SaveRawMemory(f.Context, f.RawMemory.ID, req)
			if e != nil || second.ID != first.ID || !second.Deduplicated {
				t.Fatalf("replay=%+v err=%v", second, e)
			}
			var op entity.MemoryWriteOperation
			f.DB.Where("memory_id = ? AND raw_id = ?", f.RawMemory.ID, mustRawID(t, first.ID)).Take(&op)
			originalSession, originalTime := op.SessionID, op.ValidAt
			changed := text + "changed"
			conflict := *req
			conflict.Content = &changed
			if _, e = s.SaveRawMemory(f.Context, f.RawMemory.ID, &conflict); e == nil || e.Code != MemoryAgentErrIdempotencyConflict {
				t.Fatalf("conflict=%v", e)
			}
			unkeyed := *req
			unkeyed.IdempotencyKey = ""
			unkeyed.ConversationAt = "2022-01-02T00:00:00Z"
			a, e := s.SaveRawMemory(f.Context, f.RawMemory.ID, &unkeyed)
			if e != nil {
				t.Fatal(e)
			}
			unkeyed.ConversationAt = "2022-01-01T00:00:00Z"
			b, e := s.SaveRawMemory(f.Context, f.RawMemory.ID, &unkeyed)
			if e != nil || a.ID == b.ID {
				t.Fatalf("unkeyed=%+v %+v %v", a, b, e)
			}
			var sessions []string
			f.DB.Model(&entity.MemoryWriteOperation{}).Where("memory_id = ? AND raw_id IN ?", f.RawMemory.ID, []int64{mustRawID(t, a.ID), mustRawID(t, b.ID)}).Pluck("session_id", &sessions)
			if len(sessions) != 2 || sessions[0] == sessions[1] {
				t.Fatalf("sessions=%v", sessions)
			}
			f.DB.Where("id = ?", op.ID).Take(&op)
			if op.SessionID != originalSession || op.ValidAt != originalTime {
				t.Fatal("replay changed defaults")
			}
			var wg sync.WaitGroup
			var mu sync.Mutex
			var receipts []*MemoryRawWriteReceipt
			var errs []error
			for i := 0; i < 6; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					r, e := NewMemoryService(f.DB, f.Engine).SaveRawMemory(f.Context, f.RawMemory.ID, &MemoryRawWriteRequest{Origin: "agent", IdempotencyKey: "parallel", Content: &text})
					mu.Lock()
					defer mu.Unlock()
					if e != nil {
						errs = append(errs, e)
					} else {
						receipts = append(receipts, r)
					}
				}()
			}
			wg.Wait()
			if len(errs) > 0 || len(receipts) != 6 {
				t.Fatalf("parallel errors=%v receipts=%d", errs, len(receipts))
			}
			for _, r := range receipts {
				if r.ID != receipts[0].ID {
					t.Fatal("duplicate parallel Raw")
				}
			}
			for _, receipt := range []*MemoryRawWriteReceipt{first, a, b} {
				assertRead(receipt, text)
			}
			var count int64
			f.DB.Model(&entity.MemoryTask{}).Where("memory_id = ?", f.RawMemory.ID).Count(&count)
			if count != 0 {
				t.Fatalf("raw-only compilation tasks=%d", count)
			}
			// Keyword visibility is a separate eventual result, never the save receipt.
			deadline := time.Now().Add(12 * time.Second)
			found := false
			for time.Now().Before(deadline) {
				r, e := s.SearchAgentMemory(f.Context, f.RawMemory.ID, &MemoryAgentSearchRequest{Scope: "raw", Query: "keywordmarker", Limit: 20, PreviewChars: 100})
				if e == nil && len(r.Results) >= 4 {
					for _, item := range r.Results {
						if item.Origin != "agent" || item.ValidAt == "" {
							t.Fatalf("keyword hit lost origin or timestamp: %+v", item)
						}
						if item.ID == first.ID {
							found = true
						}
					}
					break
				}
				time.Sleep(250 * time.Millisecond)
			}
			if !found {
				t.Fatal("raw keyword search never became visible")
			}
			browse, e := s.SearchAgentMemory(f.Context, f.RawMemory.ID, &MemoryAgentSearchRequest{Scope: "raw", Limit: 20, PreviewChars: 100})
			if e != nil || len(browse.Results) != 4 || browse.Results[2].ID != a.ID || browse.Results[3].ID != b.ID {
				t.Fatalf("browse late arrivals: %+v %v", browse, e)
			}
			var ordered []entity.MemoryRawChange
			if err := f.DB.Where("memory_id = ?", f.RawMemory.ID).Order("sequence ASC").Find(&ordered).Error; err != nil || len(ordered) != 4 || ordered[1].RawID != mustRawID(t, a.ID) || ordered[2].RawID != mustRawID(t, b.ID) {
				t.Fatalf("write sequence: %+v %v", ordered, err)
			}
			for _, turns := range [][]MemoryRawWriteTurn{
				{{UserInput: "first user", AgentResponse: "first answer", ConversationAt: "2026-12-01T03:00:00-04:00"}},
				{{UserInput: "first user", AgentResponse: "first answer", ConversationAt: "2026-12-01T03:00:00-04:00"}, {UserInput: "earlier user", AgentResponse: "earlier answer", ConversationAt: "2026-12-01T10:00:00+08:00"}},
			} {
				r, e := s.SaveRawMemory(f.Context, f.FactsMemory.ID, &MemoryRawWriteRequest{Origin: "hook", AgentID: "codex", SessionID: "real-session", IdempotencyKey: fmt.Sprintf("hook-%d", len(turns)), Messages: turns})
				if e != nil {
					t.Fatal(e)
				}
				raw, e := s.GetAgentMemoryMessage(f.Context, f.FactsMemory.ID, r.ID)
				if e != nil || raw.ValidAt != "2026-12-01T03:00:00-04:00" || raw.Origin != "hook" {
					t.Fatalf("hook=%+v %v", raw, e)
				}
				var task entity.MemoryTask
				if err := f.DB.Where("memory_id = ? AND source_id = ?", f.FactsMemory.ID, mustRawID(t, r.ID)).Take(&task).Error; err != nil {
					t.Fatal(err)
				}
				input, err := NewMemoryMessageService(s).loadRawTaskInput(f.Context, &task)
				if err != nil || len(input.Turns) != len(turns) || input.Turns[0].UserInput != turns[0].UserInput {
					t.Fatalf("hook input=%+v err=%v", input, err)
				}
				for i, turn := range turns {
					got := input.Turns[i]
					if got.UserInput != turn.UserInput || got.AgentResponse != turn.AgentResponse || got.CreatedAt != turn.ConversationAt || !strings.Contains(raw.Content, "Conversation time: "+turn.ConversationAt+"\nUser Input: "+turn.UserInput+"\nAgent Response: "+turn.AgentResponse) {
						t.Fatalf("turn %d: %+v, raw=%s", i, got, raw.Content)
					}
				}
				if strings.Contains(fmt.Sprint(task.Input), "first user") {
					t.Fatal("task duplicates original text")
				}
			}
			long, e := s.SaveRawMemory(f.Context, f.FactsMemory.ID, &MemoryRawWriteRequest{Origin: "agent", IdempotencyKey: "independent-text", Content: &text})
			if e != nil {
				t.Fatal(e)
			}
			var task entity.MemoryTask
			f.DB.Where("memory_id = ? AND source_id = ?", f.FactsMemory.ID, mustRawID(t, long.ID)).Take(&task)
			input, err := NewMemoryMessageService(s).loadRawTaskInput(f.Context, &task)
			if err != nil || input.Content != text || input.Origin != "agent" || len(input.Turns) != 0 {
				t.Fatalf("long input=%+v err=%v", input, err)
			}

			// PR4 enhanced hook batch across all three engines: execution[], execution_omitted,
			// interrupted turn, pure-attachment turn, replay, execution conflict, Raw search, and
			// raw_input_json recovery.
			exitOne := 1
			addedThree := 3
			removedOne := 1
			pr4Turns := []MemoryRawWriteTurn{
				{
					ConversationAt: "2026-12-16T10:00:00+08:00",
					UserInput:      "Check timezone test first.",
					Execution: []MemoryExecutionItem{
						{Type: "read", Paths: []string{"internal/service/memory_search.go"}},
						{Type: "test", Command: "bash build.sh --test ./internal/service", Status: "failed", ExitCode: &exitOne, Error: "TestPR4UniqueErrToken", FailedTests: []string{"TestPR4UniqueErrToken"}},
					},
					AgentResponse: "Reproduced timezone issue without edits.",
				},
				{
					ConversationAt: "2026-12-16T10:03:00+08:00",
					UserInput:      "Fix and retest.",
					Execution: []MemoryExecutionItem{
						{Type: "edit", Path: "internal/service/pr4_unique_path.go", Added: &addedThree, Removed: &removedOne},
					},
					ExecutionOmitted: 2,
					TurnStatus:       "interrupted",
				},
				{
					ConversationAt: "2026-12-16T10:05:00+08:00",
					Attachments: []MemoryTurnAttachment{
						{Count: 1, Filename: "arch.png", MimeType: "image/png", Note: "diagram"},
					},
					AgentResponse: "Reviewed arch.png.",
				},
			}
			pr4Req := &MemoryRawWriteRequest{
				Origin:         "hook",
				AgentID:        "codex-cli",
				SessionID:      "pr4-enhanced-session",
				IdempotencyKey: "pr4-enhanced-batch-01",
				Messages:       pr4Turns,
			}
			pr4Saved, e := s.SaveRawMemory(f.Context, f.FactsMemory.ID, pr4Req)
			if e != nil || pr4Saved.Deduplicated || pr4Saved.Origin != "hook" || pr4Saved.Status != "saved" {
				t.Fatalf("pr4 save=%+v err=%v", pr4Saved, e)
			}
			pr4Replay, e := NewMemoryService(f.DB, f.Engine).SaveRawMemory(f.Context, f.FactsMemory.ID, pr4Req)
			if e != nil || pr4Replay.ID != pr4Saved.ID || !pr4Replay.Deduplicated {
				t.Fatalf("pr4 replay=%+v err=%v", pr4Replay, e)
			}
			// Modifying execution on the same key MUST trigger IDEMPOTENCY_CONFLICT!
			pr4Conflict := *pr4Req
			pr4ConflictTurns := append([]MemoryRawWriteTurn(nil), pr4Turns...)
			pr4ConflictTurns[0].Execution = []MemoryExecutionItem{{Type: "read", Paths: []string{"other.go"}}}
			pr4Conflict.Messages = pr4ConflictTurns
			if _, ce := s.SaveRawMemory(f.Context, f.FactsMemory.ID, &pr4Conflict); ce == nil || ce.Code != MemoryAgentErrIdempotencyConflict {
				t.Fatalf("pr4 execution conflict=%v", ce)
			}
			pr4Raw, e := s.GetAgentMemoryMessage(f.Context, f.FactsMemory.ID, pr4Saved.ID)
			if e != nil || pr4Raw.ValidAt != "2026-12-16T10:05:00+08:00" || pr4Raw.Origin != "hook" {
				t.Fatalf("pr4 read=%+v err=%v", pr4Raw, e)
			}
			for _, wantSub := range []string{
				"Conversation time: 2026-12-16T10:00:00+08:00",
				"TestPR4UniqueErrToken",
				"internal/service/pr4_unique_path.go",
				"[omitted] 2 execution item(s) omitted",
				"Turn Status: interrupted",
				"User Attachments: count=1, arch.png, image/png, note: diagram",
			} {
				if !strings.Contains(pr4Raw.Content, wantSub) {
					t.Fatalf("pr4 raw missing %q in:\n%s", wantSub, pr4Raw.Content)
				}
			}
			var pr4Task entity.MemoryTask
			if err := f.DB.Where("memory_id = ? AND source_id = ?", f.FactsMemory.ID, mustRawID(t, pr4Saved.ID)).Take(&pr4Task).Error; err != nil {
				t.Fatal(err)
			}
			pr4Loaded, err := NewMemoryMessageService(s).loadRawTaskInput(f.Context, &pr4Task)
			if err != nil || len(pr4Loaded.Turns) != 3 || len(pr4Loaded.Turns[0].Execution) != 2 || pr4Loaded.Turns[1].TurnStatus != "interrupted" || pr4Loaded.Turns[1].ExecutionOmitted != 2 || len(pr4Loaded.Turns[2].Attachments) != 1 {
				t.Fatalf("pr4 recovered input=%+v err=%v", pr4Loaded, err)
			}
			// Raw search MUST hit execution-only tokens across ES, OpenSearch, and Infinity.
			pr4Deadline := time.Now().Add(12 * time.Second)
			pr4Hit := false
			for time.Now().Before(pr4Deadline) {
				res, se := s.SearchAgentMemory(f.Context, f.FactsMemory.ID, &MemoryAgentSearchRequest{Scope: "raw", Query: "TestPR4UniqueErrToken", Limit: 10, PreviewChars: 200})
				if se == nil {
					for _, item := range res.Results {
						if item.ID == pr4Saved.ID {
							pr4Hit = true
							break
						}
					}
					if pr4Hit {
						break
					}
				}
				time.Sleep(250 * time.Millisecond)
			}
			if !pr4Hit {
				t.Fatalf("engine %s: raw search never hit execution-only token TestPR4UniqueErrToken", kind)
			}
			// Disabled and forgotten sources are checked against relational state even
			// if the search engine projection is stale.
			id := mustRawID(t, first.ID)
			if ok, err := s.UpdateMessageStatus(f.Context, f.RawMemory.ID, id, false); err != nil || !ok {
				t.Fatal(err)
			}
			if _, e := s.GetAgentMemoryMessage(f.Context, f.RawMemory.ID, first.ID); e == nil || e.Code != MemoryAgentErrNotFound {
				t.Fatalf("disabled read=%v", e)
			}
			if ok, err := s.UpdateMessageStatus(f.Context, f.RawMemory.ID, id, true); err != nil || !ok {
				t.Fatal(err)
			}
			assertRead(first, text)
			if err := s.ForgetMessage(f.Context, f.RawMemory.ID, id); err != nil {
				t.Fatal(err)
			}
			if _, e := NewMemoryService(f.DB, f.Engine).SaveRawMemory(f.Context, f.RawMemory.ID, req); e == nil || e.Code != MemoryAgentErrNotFound {
				t.Fatalf("forgotten replay=%v", e)
			}
			if _, err := s.UpdateMessageStatus(f.Context, f.RawMemory.ID, id, true); err == nil {
				t.Fatal("restored a forgotten Raw")
			}
			f.DB.Where("id = ?", op.ID).Take(&op)
			encoded, _ := json.Marshal(op)
			if strings.Contains(string(encoded), text) || op.State != "forgotten" {
				t.Fatalf("unsafe tombstone=%s", encoded)
			}
			fresh := *req
			fresh.IdempotencyKey = "after-forget"
			r, e := s.SaveRawMemory(f.Context, f.RawMemory.ID, &fresh)
			if e != nil || r.ID == first.ID {
				t.Fatalf("new key=%+v %v", r, e)
			}
			assertRead(r, text)
			if err := f.DB.Model(&entity.Memory{}).Where("id = ?", f.RawMemory.ID).Update("user_id", "new-owner").Error; err != nil {
				t.Fatal(err)
			}
			if receipt, e := s.SaveRawMemory(f.Context, f.RawMemory.ID, &fresh); receipt != nil || e == nil || strings.Contains(e.Error(), r.ID) {
				t.Fatalf("revoked identity recovered receipt: %+v %v", receipt, e)
			}
			if err := f.DB.Model(&entity.Memory{}).Where("id = ?", f.RawMemory.ID).Update("user_id", f.UserID).Error; err != nil {
				t.Fatal(err)
			}
			if _, e := s.SaveRawMemory(permission.WithIdentity(context.Background(), "outsider", f.UserID), f.RawMemory.ID, req); e == nil {
				t.Fatal("outsider can replay a receipt")
			}
			if _, e := s.GetAgentMemoryMessage(f.Context, f.FactsMemory.ID, r.ID); e == nil || e.Code != MemoryAgentErrNotFound {
				t.Fatalf("cross-library read=%v", e)
			}
			var changes []entity.MemoryRawChange
			f.DB.Where("memory_id = ? AND raw_id = ?", f.RawMemory.ID, id).Order("sequence").Find(&changes)
			if len(changes) != 4 || changes[0].Kind != "saved" || changes[1].Kind != "disabled" || changes[2].Kind != "restored" || changes[3].Kind != "forgotten" {
				t.Fatalf("changes=%+v", changes)
			}
		})
	}
}

func mustRawID(t *testing.T, id string) int64 {
	t.Helper()
	n, e := strconv.ParseInt(id, 10, 64)
	if e != nil {
		t.Fatal(e)
	}
	return n
}
