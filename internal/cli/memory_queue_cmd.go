package cli

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// memoryQueueListItem exposes ONLY redacted batch metadata (never raw conversation text or credentials).
type memoryQueueListItem struct {
	BatchID        string `json:"batch_id"`
	IdempotencyKey string `json:"idempotency_key"`
	BaseURL        string `json:"base_url"`
	MemoryID       string `json:"memory_id"`
	PrincipalID    string `json:"principal_id,omitempty"`
	SessionID      string `json:"session_id"`
	Host           string `json:"host,omitempty"`
	State          string `json:"state"`
	Reason         string `json:"reason,omitempty"`
	SealTrigger    string `json:"seal_trigger,omitempty"`
	TurnCount      int    `json:"turn_count"`
	PayloadBytes   int    `json:"payload_bytes"`
	SealedAt       string `json:"sealed_at"`
	Attempts       int    `json:"attempts"`
	NextRetryAt    string `json:"next_retry_at,omitempty"`
	LastError      string `json:"last_error,omitempty"`
}

func runMemoryQueueCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "Error: missing queue subcommand (expected: list, retry, discard).")
		return 2
	}
	switch args[0] {
	case "--help", "-h":
		printMemoryCLIUsage(stdout)
		return 0
	case "list":
		return runMemoryQueueListCLI(args[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "retry":
		return runMemoryQueueRetryCLI(args[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "discard":
		return runMemoryQueueDiscardCLI(args[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	default:
		fmt.Fprintf(stderr, "Error: unknown queue subcommand %q (expected: list, retry, discard).\n", args[0])
		return 2
	}
}

func runMemoryQueueListCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	outputFormat := "json"
	for i := 0; i < len(args); i++ {
		name, val, hasInline := strings.Cut(args[i], "=")
		nextVal := func() (string, bool) {
			if hasInline {
				return val, true
			}
			if i+1 >= len(args) {
				return "", false
			}
			i++
			return args[i], true
		}
		switch name {
		case "--help", "-h":
			printMemoryCLIUsage(stdout)
			return 0
		case "--config":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --config requires a file path.")
				return 2
			}
			explicitConfigPath = v
			hasExplicitConfig = true
		case "--output":
			v, ok := nextVal()
			if !ok || (v != "json" && v != "plain" && v != "text") {
				fmt.Fprintln(stderr, "Error: --output must be json, plain, or text.")
				return 2
			}
			outputFormat = v
		default:
			fmt.Fprintf(stderr, "Error: unknown queue list flag %q.\n", name)
			return 2
		}
	}

	store, err := openMemoryQueueStore(env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 2
	}
	var items []memoryQueueListItem
	err = store.withLock(func(state *memoryQueueState) error {
		batches, listErr := store.listBatchesLocked()
		if listErr != nil {
			return listErr
		}
		items = make([]memoryQueueListItem, 0, len(batches))
		for _, b := range batches {
			items = append(items, memoryQueueListItem{
				BatchID:        b.BatchID,
				IdempotencyKey: b.IdempotencyKey,
				BaseURL:        b.BaseURL,
				MemoryID:       b.MemoryID,
				PrincipalID:    b.PrincipalID,
				SessionID:      b.SessionID,
				Host:           b.Host,
				State:          b.State,
				Reason:         b.Reason,
				SealTrigger:    b.SealTrigger,
				TurnCount:      b.TurnCount,
				PayloadBytes:   b.PayloadBytes,
				SealedAt:       b.SealedAt,
				Attempts:       b.Attempts,
				NextRetryAt:    b.NextRetryAt,
				LastError:      redactDiagnostic(b.LastError),
			})
		}
		return nil
	})
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 1
	}

	if outputFormat == "json" {
		b, _ := json.Marshal(map[string]any{"batches": items})
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	if len(items) == 0 {
		fmt.Fprintln(stdout, "No local batches queued.")
		return 0
	}
	for _, it := range items {
		fmt.Fprintf(stdout, "%s state=%s reason=%s memory=%s turns=%d bytes=%d attempts=%d key=%s\n",
			it.BatchID, it.State, nonEmptyOrDash(it.Reason), it.MemoryID, it.TurnCount, it.PayloadBytes, it.Attempts, it.IdempotencyKey)
	}
	return 0
}

func runMemoryQueueRetryCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	outputFormat := "json"
	var positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if strings.HasPrefix(arg, "-") {
			name, val, hasInline := strings.Cut(arg, "=")
			nextVal := func() (string, bool) {
				if hasInline {
					return val, true
				}
				if i+1 >= len(args) {
					return "", false
				}
				i++
				return args[i], true
			}
			switch name {
			case "--help", "-h":
				printMemoryCLIUsage(stdout)
				return 0
			case "--config":
				v, ok := nextVal()
				if !ok {
					fmt.Fprintln(stderr, "Error: --config requires a file path.")
					return 2
				}
				explicitConfigPath = v
				hasExplicitConfig = true
			case "--output":
				v, ok := nextVal()
				if !ok || (v != "json" && v != "plain" && v != "text") {
					fmt.Fprintln(stderr, "Error: --output must be json, plain, or text.")
					return 2
				}
				outputFormat = v
			default:
				fmt.Fprintf(stderr, "Error: unknown queue retry flag %q.\n", name)
				return 2
			}
			continue
		}
		positional = append(positional, arg)
	}
	if len(positional) != 1 || !isSafeBatchID(positional[0]) {
		fmt.Fprintln(stderr, "Error: memory queue retry requires exactly one valid batch_id.")
		return 2
	}
	batchID := positional[0]

	settings, err := resolveMemoryHookSettings(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 2
	}
	summary, err := runMemoryFlushOnce(settings, env, batchID, true)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 1
	}
	if outputFormat == "json" {
		b, _ := json.Marshal(summary)
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	fmt.Fprintf(stdout, "Retry %s: uploaded=%d deduplicated=%d retry=%d paused=%d quarantined=%d\n",
		batchID, summary.UploadedCount, summary.Deduplicated, summary.RetryCount, summary.PausedCount, summary.QuarantinedCount)
	return 0
}

func runMemoryQueueDiscardCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	outputFormat := "json"
	confirmed := false
	var positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if strings.HasPrefix(arg, "-") {
			name, val, hasInline := strings.Cut(arg, "=")
			nextVal := func() (string, bool) {
				if hasInline {
					return val, true
				}
				if i+1 >= len(args) {
					return "", false
				}
				i++
				return args[i], true
			}
			switch name {
			case "--help", "-h":
				printMemoryCLIUsage(stdout)
				return 0
			case "--yes", "-y":
				confirmed = true
			case "--config":
				v, ok := nextVal()
				if !ok {
					fmt.Fprintln(stderr, "Error: --config requires a file path.")
					return 2
				}
				explicitConfigPath = v
				hasExplicitConfig = true
			case "--output":
				v, ok := nextVal()
				if !ok || (v != "json" && v != "plain" && v != "text") {
					fmt.Fprintln(stderr, "Error: --output must be json, plain, or text.")
					return 2
				}
				outputFormat = v
			default:
				fmt.Fprintf(stderr, "Error: unknown queue discard flag %q.\n", name)
				return 2
			}
			continue
		}
		positional = append(positional, arg)
	}
	if len(positional) != 1 || !isSafeBatchID(positional[0]) {
		fmt.Fprintln(stderr, "Error: memory queue discard requires exactly one valid batch_id.")
		return 2
	}
	batchID := positional[0]

	settings, err := resolveMemoryHookSettings(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 2
	}
	store, err := openMemoryQueueStore(env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 2
	}

	// Verify batch exists before prompting.
	var exists bool
	if err := store.withLock(func(state *memoryQueueState) error {
		_, loadErr := store.loadBatchLocked(batchID)
		exists = loadErr == nil
		return nil
	}); err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 1
	}
	if !exists {
		fmt.Fprintf(stderr, "Error: local batch %s not found.\n", batchID)
		return 2
	}

	if !confirmed {
		fmt.Fprintf(stderr, "Discard local pending batch %s? This removes only the local copy and cannot be undone. [y/N]: ", batchID)
		reader := bufio.NewReader(memoryCLIStdin(env))
		line, _ := reader.ReadString('\n')
		ans := strings.ToLower(strings.TrimSpace(line))
		if ans != "y" && ans != "yes" {
			if outputFormat == "json" {
				b, _ := json.Marshal(map[string]any{"batch_id": batchID, "discarded": false, "cancelled": true})
				fmt.Fprintln(stdout, string(b))
			} else {
				fmt.Fprintf(stdout, "Cancelled; batch %s was not modified.\n", batchID)
			}
			return 0
		}
	}

	err = store.withLock(func(state *memoryQueueState) error {
		if err := store.deleteBatchLocked(batchID); err != nil {
			return err
		}
		if state.CapacityPaused && store.totalUsageBytesLocked() < settings.QueueMaxBytes {
			state.CapacityPaused = false
		}
		return nil
	})
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 1
	}
	if outputFormat == "json" {
		b, _ := json.Marshal(map[string]any{"batch_id": batchID, "discarded": true})
		fmt.Fprintln(stdout, string(b))
	} else {
		fmt.Fprintf(stdout, "Discarded local batch %s.\n", batchID)
	}
	return 0
}
