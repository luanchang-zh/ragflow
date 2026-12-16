package cli

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

type pendingMemoryAdd struct {
	OperationID string          `json:"operation_id"`
	BaseURL     string          `json:"base_url"`
	MemoryID    string          `json:"memory_id"`
	PrincipalID string          `json:"principal_id"`
	Request     json.RawMessage `json:"request"`
}

func runMemoryAddCLI(args []string, configPath string, hasConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	var content, file, retry string
	var inputs int
	output := "json"
	for i := 0; i < len(args); i++ {
		name, value, inline := strings.Cut(args[i], "=")
		if name == "--help" || name == "-h" {
			printMemoryCLIUsage(stdout)
			return 0
		}
		if name != "--content" && name != "--file" && name != "--retry" && name != "--config" && name != "--output" {
			fmt.Fprintf(stderr, "Error: unknown add argument %q.\n", name)
			return 2
		}
		if !inline {
			i++
			if i >= len(args) {
				fmt.Fprintf(stderr, "Error: %s requires a value.\n", name)
				return 2
			}
			value = args[i]
		}
		switch name {
		case "--content":
			content = value
			inputs++
		case "--file":
			file = value
			inputs++
		case "--retry":
			retry = value
			inputs++
		case "--config":
			configPath = value
			hasConfig = true
		case "--output":
			output = value
		}
	}
	if inputs != 1 || (output != "json" && output != "plain") {
		fmt.Fprintln(stderr, "Error: use exactly one of --content, --file, or --retry; output must be json or plain.")
		return 2
	}
	cfg, err := resolveMemoryCLIConfig(configPath, hasConfig, env)
	if err != nil {
		fmt.Fprintln(stderr, "Error:", err)
		return 2
	}
	identity, errEnv := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, cfg.BaseURL+"/api/v1/users/me", cfg.APIKey, nil)
	if errEnv != nil {
		writeMemoryCLIServerError(stdout, stderr, *errEnv)
		return 1
	}
	var user struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(identity, &user) != nil || user.ID == "" {
		writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "UNAVAILABLE", Message: "Failed to resolve the authenticated user.", Retryable: true}})
		return 1
	}
	root, err := env.UserConfigDir()
	if err != nil {
		fmt.Fprintln(stderr, "Error:", err)
		return 2
	}
	dir := filepath.Join(root, "ragflow", "memory-operations")
	if err := os.MkdirAll(dir, 0700); err != nil {
		fmt.Fprintln(stderr, "Error:", err)
		return 2
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		fmt.Fprintln(stderr, "Error: invalid private operation directory.")
		return 2
	}
	if err := os.Chmod(dir, 0700); err != nil {
		fmt.Fprintln(stderr, "Error:", err)
		return 2
	}
	var pending pendingMemoryAdd
	var path string
	if retry != "" {
		if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(retry) {
			fmt.Fprintln(stderr, "Error: invalid operation ID.")
			return 2
		}
		path = filepath.Join(dir, retry+".json")
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			fmt.Fprintln(stderr, "Error: pending operation must be a private regular file.")
			return 2
		}
		data, err := os.ReadFile(path)
		if err != nil || json.Unmarshal(data, &pending) != nil {
			fmt.Fprintln(stderr, "Error: cannot load pending operation.")
			return 2
		}
		if pending.OperationID != retry || pending.BaseURL != cfg.BaseURL || pending.MemoryID != cfg.MemoryID || pending.PrincipalID != user.ID {
			fmt.Fprintln(stderr, "Error: pending operation is bound to a different service, memory, or user.")
			return 2
		}
	} else {
		if file != "" {
			var reader io.Reader
			var handle *os.File
			if file == "-" {
				reader = env.Stdin
				if reader == nil {
					reader = os.Stdin
				}
			} else {
				handle, err = os.Open(file)
				if err != nil {
					fmt.Fprintln(stderr, "Error:", err)
					return 2
				}
				defer handle.Close()
				reader = handle
			}
			data, err := io.ReadAll(io.LimitReader(reader, (1<<20)+1))
			if err != nil {
				fmt.Fprintln(stderr, "Error:", err)
				return 2
			}
			content = string(data)
		}
		if strings.TrimSpace(content) == "" || !utf8.ValidString(content) {
			fmt.Fprintln(stderr, "Error: content must be non-whitespace UTF-8 text.")
			return 2
		}
		var opBytes [16]byte
		if _, err := rand.Read(opBytes[:]); err != nil {
			fmt.Fprintln(stderr, "Error:", err)
			return 2
		}
		id := hex.EncodeToString(opBytes[:])
		request, _ := json.Marshal(map[string]any{"memory_id": cfg.MemoryID, "user_id": user.ID, "agent_id": "cli", "session_id": id, "origin": "agent", "idempotency_key": id, "conversation_at": time.Now().Format(time.RFC3339Nano), "content": content})
		if len(request) > 1<<20 {
			fmt.Fprintln(stderr, "Error: serialized request exceeds 1 MiB.")
			return 2
		}
		pending = pendingMemoryAdd{OperationID: id, BaseURL: cfg.BaseURL, MemoryID: cfg.MemoryID, PrincipalID: user.ID, Request: request}
		path = filepath.Join(dir, id+".json")
		if err := persistPendingMemoryAdd(dir, path, pending); err != nil {
			fmt.Fprintln(stderr, "Error:", err)
			return 2
		}
	}
	data, errEnv := doMemoryCLIRequest(env.HTTPClient, http.MethodPost, cfg.BaseURL+"/api/v1/messages", cfg.APIKey, pending.Request)
	if errEnv != nil {
		writeMemoryCLIServerError(stdout, stderr, *errEnv)
		fmt.Fprintf(stderr, "Pending operation: %s; recover with memory add --retry %s.\n", pending.OperationID, pending.OperationID)
		return 1
	}
	var receipt struct {
		ID           string `json:"id"`
		Type         string `json:"type"`
		Origin       string `json:"origin"`
		Status       string `json:"status"`
		Deduplicated *bool  `json:"deduplicated"`
	}
	if json.Unmarshal(data, &receipt) != nil || receipt.ID == "" || receipt.Type != "raw" || receipt.Status != "saved" || receipt.Deduplicated == nil {
		writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "OUTCOME_UNKNOWN", Message: "Invalid save receipt; retain and verify the pending operation.", Retryable: true}})
		fmt.Fprintln(stderr, "Pending operation:", pending.OperationID)
		return 1
	}
	if err := os.Remove(path); err != nil {
		fmt.Fprintln(stderr, "Error: save confirmed but failed to clear pending text:", err)
		return 1
	}
	if output == "plain" {
		fmt.Fprintf(stdout, "id=%s type=%s origin=%s status=%s deduplicated=%t\n", receipt.ID, receipt.Type, receipt.Origin, receipt.Status, *receipt.Deduplicated)
	} else {
		fmt.Fprintln(stdout, string(data))
	}
	return 0
}

func persistPendingMemoryAdd(dir, path string, pending pendingMemoryAdd) error {
	f, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	b, err := json.Marshal(pending)
	if err != nil {
		f.Close()
		return err
	}
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
