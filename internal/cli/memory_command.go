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

package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	memoryCLIDefaultHost         = "http://127.0.0.1:9380"
	memoryCLIDefaultLimit        = 10
	memoryCLIMaxLimit            = 100
	memoryCLIDefaultPreviewChars = 500
	memoryCLIRequestTimeout      = 60 * time.Second
)

type memoryCLIConfigFile struct {
	Host     string                 `yaml:"host"`
	APIKey   string                 `yaml:"api_key"`
	MemoryID string                 `yaml:"memory_id"`
	Memory   memoryCLIMemorySection `yaml:"memory"`
}

type memoryCLIMemorySection struct {
	MemoryID string                 `yaml:"memory_id,omitempty"`
	Search   memoryCLISearchSection `yaml:"search,omitempty"`
	Hook     memoryCLIHookSection   `yaml:"hook,omitempty"`
}

type memoryCLISearchSection struct {
	Limit        *int                  `yaml:"limit"`
	PreviewChars *int                  `yaml:"preview_chars"`
	FactOptions  *memoryCLIFactOptions `yaml:"fact_options"`
}

type memoryCLIFactOptions struct {
	SimilarityThreshold      *float64 `yaml:"similarity_threshold" json:"similarity_threshold,omitempty"`
	KeywordsSimilarityWeight *float64 `yaml:"keywords_similarity_weight" json:"keywords_similarity_weight,omitempty"`
}

type resolvedMemoryCLIConfig struct {
	BaseURL      string
	APIKey       string
	MemoryID     string
	Limit        int
	PreviewChars int
	FactOptions  *memoryCLIFactOptions
}

type memoryCLIErrorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

type memoryCLIErrorEnvelope struct {
	Error memoryCLIErrorBody `json:"error"`
}

type memoryCLISearchRequestBody struct {
	Scope        string                `json:"scope"`
	Query        string                `json:"query,omitempty"`
	Limit        int                   `json:"limit"`
	PreviewChars int                   `json:"preview_chars"`
	FactOptions  *memoryCLIFactOptions `json:"fact_options,omitempty"`
}

type memoryCLIObservationSource struct {
	FactID    string  `json:"fact_id"`
	RawID     string  `json:"raw_id"`
	InvalidAt *string `json:"invalid_at"`
}

type memoryCLISearchItem struct {
	ID        string                       `json:"id"`
	Type      string                       `json:"type"`
	Origin    string                       `json:"origin,omitempty"`
	Content   string                       `json:"content"`
	ValidAt   string                       `json:"valid_at"`
	InvalidAt *string                      `json:"invalid_at"`
	Truncated bool                         `json:"truncated"`
	SourceIDs []string                     `json:"source_ids,omitempty"`
	Sources   []memoryCLIObservationSource `json:"sources,omitempty"`
}

type memoryCLISearchResponse struct {
	Results []memoryCLISearchItem `json:"results"`
}

type memoryCLIRecord struct {
	ID        string                       `json:"id"`
	Type      string                       `json:"type"`
	Origin    string                       `json:"origin,omitempty"`
	Content   string                       `json:"content"`
	ValidAt   string                       `json:"valid_at"`
	InvalidAt *string                      `json:"invalid_at"`
	SourceIDs []string                     `json:"source_ids,omitempty"`
	Sources   []memoryCLIObservationSource `json:"sources,omitempty"`
}

// MemoryCLIEnv allows tests to inject environment, config dir, clock, scheduler, and HTTP transport.
type MemoryCLIEnv struct {
	Stdin         io.Reader
	LookupEnv     func(string) (string, bool)
	UserConfigDir func() (string, error)
	HomeDir       func() (string, error)
	Getwd         func() (string, error)
	Now           func() time.Time
	Executable    func() (string, error)
	HTTPClient    *http.Client
	Scheduler     memoryScheduler
	WakeScheduler func() error
}

func defaultMemoryCLIEnv() MemoryCLIEnv {
	return MemoryCLIEnv{
		LookupEnv:     os.LookupEnv,
		UserConfigDir: os.UserConfigDir,
		HomeDir:       os.UserHomeDir,
		Getwd:         os.Getwd,
		Now:           time.Now,
		Executable:    os.Executable,
		HTTPClient:    &http.Client{Timeout: memoryCLIRequestTimeout},
	}
}

func memoryCLINow(env MemoryCLIEnv) time.Time {
	if env.Now != nil {
		return env.Now()
	}
	return time.Now()
}

func memoryCLIGetwd(env MemoryCLIEnv) (string, error) {
	if env.Getwd != nil {
		return env.Getwd()
	}
	return os.Getwd()
}

func memoryCLIHomeDir(env MemoryCLIEnv) (string, error) {
	if env.HomeDir != nil {
		return env.HomeDir()
	}
	return os.UserHomeDir()
}

func memoryCLIStdin(env MemoryCLIEnv) io.Reader {
	if env.Stdin != nil {
		return env.Stdin
	}
	return os.Stdin
}

func memoryCLIExecutable(env MemoryCLIEnv) (string, error) {
	if env.Executable != nil {
		return env.Executable()
	}
	p, err := os.Executable()
	if err != nil {
		return "", err
	}
	return canonicalLocalPath(p), nil
}

func memoryCLIScheduler(env MemoryCLIEnv) memoryScheduler {
	if env.Scheduler != nil {
		return env.Scheduler
	}
	return newDefaultMemoryScheduler(env)
}

// IsMemoryCommand reports whether args invoke the new-style `memory` subcommand.
func IsMemoryCommand(args []string) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "--config" {
			i++
			continue
		}
		if strings.HasPrefix(arg, "--config=") {
			continue
		}
		if strings.HasPrefix(arg, "-") {
			return false
		}
		return arg == "memory"
	}
	return false
}

// RunMemoryCLI executes `ragflow-cli memory ...` and returns the process exit code:
//   - 0: success (including empty search results)
//   - 1: server business error or network error (single JSON error on stdout, diagnostic on stderr)
//   - 2: argument or local configuration error (empty stdout, diagnostic on stderr)
func RunMemoryCLI(args []string, stdout, stderr io.Writer) int {
	return RunMemoryCLIWithEnv(args, stdout, stderr, defaultMemoryCLIEnv())
}

// RunMemoryCLIWithEnv executes `ragflow-cli memory ...` using injectable environment hooks.
func RunMemoryCLIWithEnv(args []string, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	if env.LookupEnv == nil {
		env.LookupEnv = os.LookupEnv
	}
	if env.UserConfigDir == nil {
		env.UserConfigDir = os.UserConfigDir
	}
	if env.HTTPClient == nil {
		env.HTTPClient = &http.Client{Timeout: memoryCLIRequestTimeout}
	}

	var explicitConfigPath string
	hasExplicitConfig := false
	subArgs := make([]string, 0, len(args))
	foundMemory := false

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !foundMemory {
			if arg == "--config" {
				if i+1 >= len(args) {
					fmt.Fprintln(stderr, "Error: --config requires a file path.")
					return 2
				}
				explicitConfigPath = args[i+1]
				hasExplicitConfig = true
				i++
				continue
			}
			if strings.HasPrefix(arg, "--config=") {
				explicitConfigPath = strings.TrimPrefix(arg, "--config=")
				hasExplicitConfig = true
				continue
			}
			if arg == "memory" {
				foundMemory = true
				continue
			}
			fmt.Fprintf(stderr, "Error: unexpected argument before memory command: %s\n", arg)
			return 2
		}
		subArgs = append(subArgs, arg)
	}

	if !foundMemory || len(subArgs) == 0 {
		fmt.Fprintln(stderr, "Error: missing memory subcommand (expected: setup, hook, flush, status, queue, add, search, get).")
		return 2
	}

	switch subArgs[0] {
	case "--help", "-h":
		printMemoryCLIUsage(stdout)
		return 0
	case "setup":
		return runMemorySetupCLI(subArgs[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "hook":
		return runMemoryHookCLI(subArgs[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "flush":
		return runMemoryFlushCLI(subArgs[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "status":
		return runMemoryStatusCLI(subArgs[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "queue":
		return runMemoryQueueCLI(subArgs[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "add":
		return runMemoryAddCLI(subArgs[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "search":
		return runMemorySearchCLI(subArgs[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	case "get":
		return runMemoryGetCLI(subArgs[1:], explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	default:
		fmt.Fprintf(stderr, "Error: unknown memory subcommand %q (expected: setup, hook, flush, status, queue, add, search, get).\n", subArgs[0])
		return 2
	}
}

func printMemoryCLIUsage(w io.Writer) {
	fmt.Fprintln(w, `Usage:
  ragflow-cli memory setup [--memory-id ID] [--dir PATH]... [--host URL] [--enable-capture|--no-capture] [--enable-remind|--no-remind] [--install-hooks|--no-hooks] [--install-scheduler|--no-scheduler] [--disable|--uninstall] [--non-interactive] [--output text|json] [--config PATH]
  ragflow-cli memory hook [--host codex|codex-cli|codex-desktop] [--config PATH] < event.json
  ragflow-cli memory flush [--output json|text] [--config PATH]
  ragflow-cli memory status [--dir PATH] [--output text|json] [--config PATH]
  ragflow-cli memory queue list [--output json|plain] [--config PATH]
  ragflow-cli memory queue retry <batch_id> [--output json|plain] [--config PATH]
  ragflow-cli memory queue discard <batch_id> [--yes] [--output json|plain] [--config PATH]
  ragflow-cli memory add (--content TEXT | --file PATH | --file - | --retry OPERATION_ID) [--output json|plain] [--config PATH]
  ragflow-cli memory search [query] [--scope facts|raw] [--limit N] [--preview-chars N] [--output json|plain] [--config PATH]
  ragflow-cli memory get <id> [--output json|plain] [--config PATH]

Trusted configuration resolution:
  1. --config <path>
  2. RAGFLOW_CONFIG_FILE
  3. <UserConfigDir>/ragflow/rf.yml

Environment overrides (higher precedence than config file):
  RAGFLOW_HOST       Base URL (http(s)://host[:port][/prefix]) or host[:port]
  RAGFLOW_API_KEY    API key for Bearer authentication
  RAGFLOW_MEMORY_ID  Target memory ID`)
}

func runMemorySearchCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	scope := "facts"
	outputFormat := "json"
	var limitFlag *int
	var previewCharsFlag *int
	var positional []string
	endOfFlags := false

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !endOfFlags && arg == "--" {
			endOfFlags = true
			continue
		}
		if !endOfFlags && strings.HasPrefix(arg, "-") && arg != "-" {
			name, val, hasInlineVal := strings.Cut(arg, "=")
			nextVal := func() (string, bool) {
				if hasInlineVal {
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
			case "--scope":
				v, ok := nextVal()
				if !ok {
					fmt.Fprintln(stderr, "Error: --scope requires a value (facts or raw).")
					return 2
				}
				if v != "facts" && v != "raw" {
					fmt.Fprintf(stderr, "Error: invalid --scope %q (must be facts or raw).\n", v)
					return 2
				}
				scope = v
			case "--limit":
				v, ok := nextVal()
				if !ok {
					fmt.Fprintln(stderr, "Error: --limit requires an integer between 1 and 100.")
					return 2
				}
				n, err := strconv.Atoi(v)
				if err != nil || n < 1 || n > memoryCLIMaxLimit {
					fmt.Fprintf(stderr, "Error: invalid --limit %q (must be an integer between 1 and 100).\n", v)
					return 2
				}
				limitFlag = &n
			case "--preview-chars":
				v, ok := nextVal()
				if !ok {
					fmt.Fprintln(stderr, "Error: --preview-chars requires a positive integer.")
					return 2
				}
				n, err := strconv.Atoi(v)
				if err != nil || n < 1 {
					fmt.Fprintf(stderr, "Error: invalid --preview-chars %q (must be a positive integer).\n", v)
					return 2
				}
				previewCharsFlag = &n
			case "--output":
				v, ok := nextVal()
				if !ok {
					fmt.Fprintln(stderr, "Error: --output requires a value (json or plain).")
					return 2
				}
				if v != "json" && v != "plain" {
					fmt.Fprintf(stderr, "Error: invalid --output %q (must be json or plain).\n", v)
					return 2
				}
				outputFormat = v
			default:
				fmt.Fprintf(stderr, "Error: unknown flag %q.\n", name)
				return 2
			}
			continue
		}
		positional = append(positional, arg)
	}

	if len(positional) > 1 {
		fmt.Fprintln(stderr, "Error: memory search accepts at most one query argument.")
		return 2
	}
	query := ""
	if len(positional) == 1 {
		query = positional[0]
	}

	cfg, err := resolveMemoryCLIConfig(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", err.Error())
		return 2
	}

	limit := cfg.Limit
	if limitFlag != nil {
		limit = *limitFlag
	}
	previewChars := cfg.PreviewChars
	if previewCharsFlag != nil {
		previewChars = *previewCharsFlag
	}

	reqBody := memoryCLISearchRequestBody{
		Scope:        scope,
		Query:        query,
		Limit:        limit,
		PreviewChars: previewChars,
	}
	if scope == "facts" && strings.TrimSpace(query) != "" && cfg.FactOptions != nil {
		reqBody.FactOptions = cfg.FactOptions
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		fmt.Fprintf(stderr, "Error: failed to encode request: %s\n", err.Error())
		return 2
	}

	endpoint := fmt.Sprintf("%s/api/v1/memories/%s/search", cfg.BaseURL, url.PathEscape(cfg.MemoryID))
	rawData, errEnv := doMemoryCLIRequest(env.HTTPClient, http.MethodPost, endpoint, cfg.APIKey, payload)
	if errEnv != nil {
		writeMemoryCLIServerError(stdout, stderr, *errEnv)
		return 1
	}

	if outputFormat == "json" {
		var parsed memoryCLISearchResponse
		if err := json.Unmarshal(rawData, &parsed); err != nil {
			writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{
				Error: memoryCLIErrorBody{
					Code:      "UNAVAILABLE",
					Message:   "Server returned malformed search response JSON.",
					Retryable: true,
				},
			})
			return 1
		}
		var out bytes.Buffer
		if err := json.Compact(&out, rawData); err != nil {
			out.Write(rawData)
		}
		out.WriteByte('\n')
		_, _ = stdout.Write(out.Bytes())
		return 0
	}

	var parsed memoryCLISearchResponse
	if err := json.Unmarshal(rawData, &parsed); err != nil {
		writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{
			Error: memoryCLIErrorBody{
				Code:      "UNAVAILABLE",
				Message:   "Server returned malformed search response JSON.",
				Retryable: true,
			},
		})
		return 1
	}
	writeMemorySearchPlain(stdout, parsed.Results)
	return 0
}

func runMemoryGetCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	outputFormat := "json"
	var positional []string
	endOfFlags := false

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !endOfFlags && arg == "--" {
			endOfFlags = true
			continue
		}
		if !endOfFlags && strings.HasPrefix(arg, "-") && arg != "-" {
			name, val, hasInlineVal := strings.Cut(arg, "=")
			nextVal := func() (string, bool) {
				if hasInlineVal {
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
				if !ok {
					fmt.Fprintln(stderr, "Error: --output requires a value (json or plain).")
					return 2
				}
				if v != "json" && v != "plain" {
					fmt.Fprintf(stderr, "Error: invalid --output %q (must be json or plain).\n", v)
					return 2
				}
				outputFormat = v
			default:
				fmt.Fprintf(stderr, "Error: unknown flag %q.\n", name)
				return 2
			}
			continue
		}
		positional = append(positional, arg)
	}

	if len(positional) != 1 || strings.TrimSpace(positional[0]) == "" {
		fmt.Fprintln(stderr, "Error: memory get requires exactly one non-empty record ID.")
		return 2
	}
	recordID := positional[0]

	cfg, err := resolveMemoryCLIConfig(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", err.Error())
		return 2
	}

	endpoint := fmt.Sprintf("%s/api/v1/messages/%s:%s/content?view=agent",
		cfg.BaseURL, url.PathEscape(cfg.MemoryID), url.PathEscape(recordID))
	rawData, errEnv := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, endpoint, cfg.APIKey, nil)
	if errEnv != nil {
		writeMemoryCLIServerError(stdout, stderr, *errEnv)
		return 1
	}

	var parsed memoryCLIRecord
	if err := json.Unmarshal(rawData, &parsed); err != nil {
		writeMemoryCLIServerError(stdout, stderr, memoryCLIErrorEnvelope{
			Error: memoryCLIErrorBody{
				Code:      "UNAVAILABLE",
				Message:   "Server returned malformed record response JSON.",
				Retryable: true,
			},
		})
		return 1
	}

	if outputFormat == "json" {
		var out bytes.Buffer
		if err := json.Compact(&out, rawData); err != nil {
			out.Write(rawData)
		}
		out.WriteByte('\n')
		_, _ = stdout.Write(out.Bytes())
		return 0
	}

	_, _ = io.WriteString(stdout, parsed.Content)
	return 0
}

func resolveMemoryCLIConfig(explicitPath string, hasExplicitFlag bool, env MemoryCLIEnv) (*resolvedMemoryCLIConfig, error) {
	var configPath string
	mustExist := false

	if hasExplicitFlag {
		if strings.TrimSpace(explicitPath) == "" {
			return nil, errors.New("--config path must not be empty")
		}
		configPath = explicitPath
		mustExist = true
	} else if envPath, ok := env.LookupEnv("RAGFLOW_CONFIG_FILE"); ok && strings.TrimSpace(envPath) != "" {
		configPath = strings.TrimSpace(envPath)
		mustExist = true
	} else if dir, err := env.UserConfigDir(); err == nil && strings.TrimSpace(dir) != "" {
		configPath = filepath.Join(dir, "ragflow", "rf.yml")
		mustExist = false
	}

	var fileCfg memoryCLIConfigFile
	if configPath != "" {
		data, err := os.ReadFile(configPath)
		if err != nil {
			if os.IsNotExist(err) && !mustExist {
				// Default user config file is optional when env vars supply required settings.
			} else {
				return nil, fmt.Errorf("failed to read config file %s: %w", configPath, err)
			}
		} else if len(bytes.TrimSpace(data)) > 0 {
			if err := yaml.Unmarshal(data, &fileCfg); err != nil {
				return nil, fmt.Errorf("failed to parse config file %s: %w", configPath, err)
			}
		}
	}

	rawHost := strings.TrimSpace(fileCfg.Host)
	if envHost, ok := env.LookupEnv("RAGFLOW_HOST"); ok && strings.TrimSpace(envHost) != "" {
		rawHost = strings.TrimSpace(envHost)
	}
	if rawHost == "" {
		rawHost = memoryCLIDefaultHost
	}
	baseURL, err := normalizeMemoryCLIBaseURL(rawHost)
	if err != nil {
		return nil, err
	}

	apiKey := strings.TrimSpace(fileCfg.APIKey)
	if envKey, ok := env.LookupEnv("RAGFLOW_API_KEY"); ok && strings.TrimSpace(envKey) != "" {
		apiKey = strings.TrimSpace(envKey)
	}
	if apiKey == "" {
		return nil, errors.New("API key is required (set RAGFLOW_API_KEY or api_key in trusted config)")
	}

	memoryID := strings.TrimSpace(fileCfg.Memory.MemoryID)
	if memoryID == "" {
		memoryID = strings.TrimSpace(fileCfg.MemoryID)
	}
	if envMemID, ok := env.LookupEnv("RAGFLOW_MEMORY_ID"); ok && strings.TrimSpace(envMemID) != "" {
		memoryID = strings.TrimSpace(envMemID)
	}
	if memoryID == "" && len(fileCfg.Memory.Hook.Bindings) > 0 {
		if cwd, wdErr := memoryCLIGetwd(env); wdErr == nil && strings.TrimSpace(cwd) != "" {
			if bound, ok := newLocalDirTargetResolver(fileCfg.Memory.Hook.Bindings).ResolveCLITarget(cwd); ok {
				memoryID = bound.MemoryID
			}
		}
	}
	if memoryID == "" {
		return nil, errors.New("target memory_id is required (set RAGFLOW_MEMORY_ID, memory.memory_id, or bind the current directory via memory setup)")
	}

	limit := memoryCLIDefaultLimit
	if fileCfg.Memory.Search.Limit != nil {
		limit = *fileCfg.Memory.Search.Limit
		if limit < 1 || limit > memoryCLIMaxLimit {
			return nil, fmt.Errorf("invalid memory.search.limit in config: %d (must be between 1 and 100)", limit)
		}
	}

	previewChars := memoryCLIDefaultPreviewChars
	if fileCfg.Memory.Search.PreviewChars != nil {
		previewChars = *fileCfg.Memory.Search.PreviewChars
		if previewChars < 1 {
			return nil, fmt.Errorf("invalid memory.search.preview_chars in config: %d (must be a positive integer)", previewChars)
		}
	}

	var factOpts *memoryCLIFactOptions
	if fileCfg.Memory.Search.FactOptions != nil {
		fo := fileCfg.Memory.Search.FactOptions
		if fo.SimilarityThreshold != nil {
			v := *fo.SimilarityThreshold
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
				return nil, errors.New("invalid memory.search.fact_options.similarity_threshold in config (must be between 0 and 1)")
			}
		}
		if fo.KeywordsSimilarityWeight != nil {
			v := *fo.KeywordsSimilarityWeight
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
				return nil, errors.New("invalid memory.search.fact_options.keywords_similarity_weight in config (must be between 0 and 1)")
			}
		}
		factOpts = fo
	}

	return &resolvedMemoryCLIConfig{
		BaseURL:      baseURL,
		APIKey:       apiKey,
		MemoryID:     memoryID,
		Limit:        limit,
		PreviewChars: previewChars,
		FactOptions:  factOpts,
	}, nil
}

func normalizeMemoryCLIBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("host must not be empty")
	}
	candidate := trimmed
	if !strings.Contains(candidate, "://") {
		candidate = "http://" + candidate
	}
	parsed, err := url.Parse(candidate)
	if err != nil {
		return "", fmt.Errorf("invalid host %q: %w", raw, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("unsupported host scheme %q (expected http or https)", parsed.Scheme)
	}
	if strings.TrimSpace(parsed.Host) == "" || strings.TrimSpace(parsed.Hostname()) == "" {
		return "", fmt.Errorf("invalid host %q: missing hostname", raw)
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("invalid host %q: query and fragment are not allowed", raw)
	}
	parsed.Scheme = scheme
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	parsed.RawPath = ""
	return parsed.String(), nil
}

func doMemoryCLIRequest(client *http.Client, method, endpoint, apiKey string, body []byte) (json.RawMessage, *memoryCLIErrorEnvelope) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, endpoint, bodyReader)
	if err != nil {
		return nil, &memoryCLIErrorEnvelope{
			Error: memoryCLIErrorBody{
				Code:      "UNAVAILABLE",
				Message:   fmt.Sprintf("Failed to create HTTP request: %s.", err.Error()),
				Retryable: true,
			},
		}
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, &memoryCLIErrorEnvelope{
			Error: memoryCLIErrorBody{
				Code:      "UNAVAILABLE",
				Message:   fmt.Sprintf("Network request failed: %s.", err.Error()),
				Retryable: true,
			},
		}
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &memoryCLIErrorEnvelope{
			Error: memoryCLIErrorBody{
				Code:      "UNAVAILABLE",
				Message:   fmt.Sprintf("Failed to read server response: %s.", err.Error()),
				Retryable: true,
			},
		}
	}

	return parseMemoryCLIHTTPResponse(resp.StatusCode, respBody)
}

func parseMemoryCLIHTTPResponse(statusCode int, body []byte) (json.RawMessage, *memoryCLIErrorEnvelope) {
	// 1. Valid server data.error always takes precedence.
	if errEnv, ok := extractValidMemoryCLIError(body); ok {
		return nil, &errEnv
	}

	// 2. Non-200 HTTP status without structured data.error is normalized by HTTP status table.
	if statusCode != http.StatusOK {
		errEnv := normalizeHTTPStatusError(statusCode, extractFallbackErrorMessage(body, statusCode))
		return nil, &errEnv
	}

	// 3. HTTP 200 must carry a RAGFlow numeric-code JSON envelope.
	var env struct {
		Code    *int            `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil || env.Code == nil {
		return nil, &memoryCLIErrorEnvelope{
			Error: memoryCLIErrorBody{
				Code:      "UNAVAILABLE",
				Message:   "Server returned an unexpected non-JSON response.",
				Retryable: true,
			},
		}
	}

	if *env.Code != 0 {
		errEnv := normalizeRAGFlowCodeError(*env.Code, strings.TrimSpace(env.Message))
		return nil, &errEnv
	}

	trimmedData := bytes.TrimSpace(env.Data)
	if len(trimmedData) == 0 || bytes.Equal(trimmedData, []byte("null")) {
		return nil, &memoryCLIErrorEnvelope{
			Error: memoryCLIErrorBody{
				Code:      "UNAVAILABLE",
				Message:   "Server returned an empty data payload.",
				Retryable: true,
			},
		}
	}
	return trimmedData, nil
}

func extractValidMemoryCLIError(body []byte) (memoryCLIErrorEnvelope, bool) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return memoryCLIErrorEnvelope{}, false
	}

	var outer map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &outer); err != nil {
		return memoryCLIErrorEnvelope{}, false
	}

	// Check RAGFlow envelope `data.error` first.
	if rawData, ok := outer["data"]; ok {
		var dataObj map[string]json.RawMessage
		if err := json.Unmarshal(rawData, &dataObj); err == nil {
			if rawErr, ok := dataObj["error"]; ok {
				if parsed, valid := parseStrictMemoryErrorBody(rawErr); valid {
					return memoryCLIErrorEnvelope{Error: parsed}, true
				}
			}
		}
	}

	// Also accept a direct top-level `{"error": {...}}` object if present.
	if rawErr, ok := outer["error"]; ok {
		if parsed, valid := parseStrictMemoryErrorBody(rawErr); valid {
			return memoryCLIErrorEnvelope{Error: parsed}, true
		}
	}

	return memoryCLIErrorEnvelope{}, false
}

func parseStrictMemoryErrorBody(raw json.RawMessage) (memoryCLIErrorBody, bool) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return memoryCLIErrorBody{}, false
	}
	codeRaw, okCode := fields["code"]
	msgRaw, okMsg := fields["message"]
	retryRaw, okRetry := fields["retryable"]
	if !okCode || !okMsg || !okRetry {
		return memoryCLIErrorBody{}, false
	}
	var code, msg string
	var retryable bool
	if err := json.Unmarshal(codeRaw, &code); err != nil || strings.TrimSpace(code) == "" {
		return memoryCLIErrorBody{}, false
	}
	if err := json.Unmarshal(msgRaw, &msg); err != nil || strings.TrimSpace(msg) == "" {
		return memoryCLIErrorBody{}, false
	}
	if err := json.Unmarshal(retryRaw, &retryable); err != nil {
		return memoryCLIErrorBody{}, false
	}
	return memoryCLIErrorBody{
		Code:      strings.TrimSpace(code),
		Message:   msg,
		Retryable: retryable,
	}, true
}

func extractFallbackErrorMessage(body []byte, statusCode int) string {
	var env struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &env) == nil && strings.TrimSpace(env.Message) != "" {
		return strings.TrimSpace(env.Message)
	}
	statusText := http.StatusText(statusCode)
	if statusText == "" {
		return fmt.Sprintf("Server returned HTTP %d.", statusCode)
	}
	return fmt.Sprintf("Server returned HTTP %d (%s).", statusCode, statusText)
}

func normalizeHTTPStatusError(statusCode int, message string) memoryCLIErrorEnvelope {
	if message == "" {
		message = fmt.Sprintf("Server returned HTTP %d.", statusCode)
	}
	code := "UNAVAILABLE"
	retryable := false
	switch {
	case statusCode == http.StatusBadRequest || statusCode == http.StatusUnprocessableEntity:
		code = "INVALID_ARGUMENT"
		retryable = false
	case statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		code = "ACCESS_DENIED"
		retryable = false
	case statusCode == http.StatusNotFound:
		code = "NOT_FOUND"
		retryable = false
	case statusCode == http.StatusRequestTimeout:
		code = "UNAVAILABLE"
		retryable = true
	case statusCode == http.StatusRequestEntityTooLarge:
		code = "PAYLOAD_TOO_LARGE"
		retryable = false
	case statusCode == http.StatusTooManyRequests:
		code = "UNAVAILABLE"
		retryable = true
	case statusCode >= 400 && statusCode < 500:
		code = "UNAVAILABLE"
		retryable = false
	case statusCode >= 500:
		code = "UNAVAILABLE"
		retryable = true
	}
	return memoryCLIErrorEnvelope{
		Error: memoryCLIErrorBody{
			Code:      code,
			Message:   message,
			Retryable: retryable,
		},
	}
}

func normalizeRAGFlowCodeError(code int, message string) memoryCLIErrorEnvelope {
	if message == "" {
		message = fmt.Sprintf("Server returned error code %d.", code)
	}
	switch code {
	case 101, 400:
		return memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "INVALID_ARGUMENT", Message: message, Retryable: false}}
	case 109, 401, 403:
		return memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "ACCESS_DENIED", Message: message, Retryable: false}}
	case 404:
		return memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "NOT_FOUND", Message: message, Retryable: false}}
	default:
		retryable := code >= 500
		return memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "UNAVAILABLE", Message: message, Retryable: retryable}}
	}
}

func writeMemoryCLIServerError(stdout, stderr io.Writer, errEnv memoryCLIErrorEnvelope) {
	encoded, err := json.Marshal(errEnv)
	if err != nil {
		encoded = []byte(`{"error":{"code":"UNAVAILABLE","message":"Failed to encode error response.","retryable":true}}`)
	}
	_, _ = stdout.Write(append(encoded, '\n'))
	fmt.Fprintf(stderr, "Error [%s]: %s\n", errEnv.Error.Code, errEnv.Error.Message)
}

func writeMemorySearchPlain(stdout io.Writer, items []memoryCLISearchItem) {
	if len(items) == 0 {
		return
	}
	for i, item := range items {
		if i > 0 {
			_, _ = io.WriteString(stdout, "\n")
		}
		invalidAt := "null"
		if item.InvalidAt != nil && strings.TrimSpace(*item.InvalidAt) != "" {
			invalidAt = *item.InvalidAt
		}
		if item.Type == "raw" {
			origin := item.Origin
			if origin == "" {
				origin = "unknown"
			}
			fmt.Fprintf(stdout, "id=%s type=%s origin=%s valid_at=%s invalid_at=%s truncated=%t\n",
				item.ID, item.Type, origin, item.ValidAt, invalidAt, item.Truncated)
		} else {
			fmt.Fprintf(stdout, "id=%s type=%s valid_at=%s invalid_at=%s truncated=%t\n",
				item.ID, item.Type, item.ValidAt, invalidAt, item.Truncated)
		}
		_, _ = io.WriteString(stdout, item.Content)
		_, _ = io.WriteString(stdout, "\n")
	}
}
