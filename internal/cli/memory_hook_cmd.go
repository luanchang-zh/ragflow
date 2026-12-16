package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

func runMemoryHookCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	host := "codex"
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
		case "--host":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --host requires a value.")
				return 2
			}
			host = strings.TrimSpace(v)
		case "--config":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --config requires a file path.")
				return 2
			}
			explicitConfigPath = v
			hasExplicitConfig = true
		default:
			fmt.Fprintf(stderr, "Error: unknown hook flag %q.\n", name)
			return 2
		}
	}

	raw, err := io.ReadAll(io.LimitReader(memoryCLIStdin(env), 4<<20))
	if err != nil {
		fmt.Fprintf(stderr, "Error: failed to read hook event from stdin: %s\n", redactDiagnostic(err.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		fmt.Fprintln(stdout, "{}")
		return 0
	}

	ev, err := decodeHookEventJSON(raw)
	if err != nil {
		fmt.Fprintf(stderr, "Warning: ignoring malformed hook JSON: %s\n", redactDiagnostic(err.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}

	settings, err := resolveMemoryHookSettings(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Warning: failed to load memory hook config: %s\n", redactDiagnostic(err.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}

	store, err := openMemoryQueueStore(env)
	if err != nil {
		fmt.Fprintf(stderr, "Warning: failed to open local memory queue: %s\n", redactDiagnostic(err.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}

	// Hook processing is STRICTLY local: zero HTTP/network calls!
	ingestRes, err := store.ingestHookEvent(memoryCLINow(env), host, settings, ev)
	if err != nil {
		fmt.Fprintf(stderr, "Warning: local hook capture failed: %s\n", redactDiagnostic(err.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}

	// Non-blocking wake-up when a batch was sealed (never performs HTTP inside Hook!).
	if ingestRes.ShouldWakeFlush {
		if env.WakeScheduler != nil {
			_ = env.WakeScheduler()
		} else {
			_ = memoryCLIScheduler(env).Wake()
		}
	}

	if ingestRes.ReminderText != "" && ev.HookEventName == "UserPromptSubmit" {
		out := map[string]any{
			"hookSpecificOutput": map[string]any{
				"hookEventName":     "UserPromptSubmit",
				"additionalContext": ingestRes.ReminderText,
			},
		}
		b, _ := json.Marshal(out)
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	fmt.Fprintln(stdout, "{}")
	return 0
}

func runMemoryFlushCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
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
				fmt.Fprintln(stderr, "Error: --output must be json, text, or plain.")
				return 2
			}
			outputFormat = v
		default:
			fmt.Fprintf(stderr, "Error: unknown flush flag %q.\n", name)
			return 2
		}
	}

	settings, err := resolveMemoryHookSettings(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 2
	}
	summary, err := runMemoryFlushOnce(settings, env, "", false)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 1
	}
	if outputFormat == "json" {
		b, _ := json.Marshal(summary)
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	fmt.Fprintf(stdout, "Flush completed: sealed=%d uploaded=%d deduplicated=%d retry=%d paused=%d quarantined=%d forgotten_cleared=%d\n",
		summary.SealedCount, summary.UploadedCount, summary.Deduplicated, summary.RetryCount, summary.PausedCount, summary.QuarantinedCount, summary.ForgottenCleared)
	return 0
}
