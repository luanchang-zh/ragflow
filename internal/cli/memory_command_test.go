package cli

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode"
)

func TestIsMemoryCommandDoesNotHijackLegacyCommands(t *testing.T) {
	cases := []struct {
		args []string
		want bool
	}{
		{[]string{"memory", "search", "--scope", "raw"}, true},
		{[]string{"--config", "/tmp/rf.yml", "memory", "get", "10001"}, true},
		{[]string{"--config=/tmp/rf.yml", "memory", "search"}, true},
		{[]string{"--api", "memory"}, false},
		{[]string{"--admin", "LIST USERS"}, false},
		{[]string{"ls", "datasets"}, false},
		{[]string{"search", "keyword"}, false},
		{[]string{"--help"}, false},
		{[]string{"LIST USERS;"}, false},
	}
	for _, tc := range cases {
		if got := IsMemoryCommand(tc.args); got != tc.want {
			t.Fatalf("IsMemoryCommand(%v) = %v, want %v", tc.args, got, tc.want)
		}
	}
}

func TestMemoryCLITrustedConfigPrecedenceAndNoCWDLeak(t *testing.T) {
	// Put a trap rf.yml in a temporary CWD and verify it is NEVER read.
	cwdDir := t.TempDir()
	trapPath := filepath.Join(cwdDir, "rf.yml")
	if err := os.WriteFile(trapPath, []byte("host: http://trap.invalid:9999\napi_key: trap-key\nmemory_id: trap-mem\n"), 0600); err != nil {
		t.Fatal(err)
	}
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(cwdDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	// Default config dir has no rf.yml -> missing credentials -> exit 2 (proves ./rf.yml was NOT read).
	emptyCfgDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := RunMemoryCLIWithEnv([]string{"memory", "search", "--scope", "raw"}, &stdout, &stderr, MemoryCLIEnv{
		LookupEnv:     func(string) (string, bool) { return "", false },
		UserConfigDir: func() (string, error) { return emptyCfgDir, nil },
	})
	if code != 2 || stdout.Len() != 0 || stderr.Len() == 0 {
		t.Fatalf("missing trusted config: code=%d stdout=%q stderr=%q; want code=2 empty stdout", code, stdout.String(), stderr.String())
	}

	// Missing explicit --config -> exit 2.
	stdout.Reset()
	stderr.Reset()
	code = RunMemoryCLIWithEnv([]string{"memory", "search", "--config", filepath.Join(emptyCfgDir, "missing.yml")}, &stdout, &stderr, MemoryCLIEnv{
		LookupEnv: func(k string) (string, bool) {
			return map[string]string{"RAGFLOW_API_KEY": "k", "RAGFLOW_MEMORY_ID": "m1"}[k], true
		},
		UserConfigDir: func() (string, error) { return emptyCfgDir, nil },
	})
	if code != 2 || stdout.Len() != 0 {
		t.Fatalf("missing --config: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}

	// Missing explicit RAGFLOW_CONFIG_FILE -> exit 2.
	stdout.Reset()
	stderr.Reset()
	code = RunMemoryCLIWithEnv([]string{"memory", "search"}, &stdout, &stderr, MemoryCLIEnv{
		LookupEnv: func(k string) (string, bool) {
			v, ok := map[string]string{
				"RAGFLOW_CONFIG_FILE": filepath.Join(emptyCfgDir, "missing-env.yml"),
				"RAGFLOW_API_KEY":     "k",
				"RAGFLOW_MEMORY_ID":   "m1",
			}[k]
			return v, ok
		},
		UserConfigDir: func() (string, error) { return emptyCfgDir, nil },
	})
	if code != 2 || stdout.Len() != 0 {
		t.Fatalf("missing RAGFLOW_CONFIG_FILE: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}

	// Default config missing is allowed when env vars supply host/api_key/memory_id.
	var gotPath, gotAuth string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"results":[]}}`))
	}))
	defer srv.Close()

	// Legacy host:port (strip http://) works seamlessly.
	hostPort := strings.TrimPrefix(srv.URL, "http://")
	stdout.Reset()
	stderr.Reset()
	code = RunMemoryCLIWithEnv([]string{"memory", "search", "--scope", "raw"}, &stdout, &stderr, MemoryCLIEnv{
		LookupEnv: func(k string) (string, bool) {
			v, ok := map[string]string{
				"RAGFLOW_HOST":      hostPort,
				"RAGFLOW_API_KEY":   "env-secret",
				"RAGFLOW_MEMORY_ID": "m-env",
			}[k]
			return v, ok
		},
		UserConfigDir: func() (string, error) { return emptyCfgDir, nil },
		HTTPClient:    srv.Client(),
	})
	if code != 0 || strings.TrimSpace(stdout.String()) != `{"results":[]}` {
		t.Fatalf("env-only search: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if gotPath != "/api/v1/memories/m-env/search" || gotAuth != "Bearer env-secret" {
		t.Fatalf("request path=%q auth=%q", gotPath, gotAuth)
	}

	// Precedence: --config > RAGFLOW_CONFIG_FILE > default UserConfigDir, and env > config > default.
	// Also test full URL with path prefix and fact_options with explicit 0.
	defaultFile := filepath.Join(emptyCfgDir, "ragflow", "rf.yml")
	if err := os.MkdirAll(filepath.Dir(defaultFile), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(defaultFile, []byte("host: http://default.invalid\napi_key: default-key\nmemory_id: m-default\n"), 0600); err != nil {
		t.Fatal(err)
	}
	envCfgFile := filepath.Join(emptyCfgDir, "env-rf.yml")
	if err := os.WriteFile(envCfgFile, []byte("host: http://envcfg.invalid\napi_key: envcfg-key\nmemory_id: m-envcfg\n"), 0600); err != nil {
		t.Fatal(err)
	}
	flagCfgFile := filepath.Join(emptyCfgDir, "flag-rf.yml")
	flagYAML := "host: " + srv.URL + "/prefix/\napi_key: flag-key\nmemory:\n  memory_id: m-flag\n  search:\n    limit: 7\n    preview_chars: 120\n    fact_options:\n      similarity_threshold: 0\n      keywords_similarity_weight: 0.8\n"
	if err := os.WriteFile(flagCfgFile, []byte(flagYAML), 0600); err != nil {
		t.Fatal(err)
	}

	// Non-empty facts query sends fact_options with explicit 0, and RAGFLOW_MEMORY_ID overrides config memory_id.
	stdout.Reset()
	stderr.Reset()
	code = RunMemoryCLIWithEnv([]string{"memory", "search", "why", "--config", flagCfgFile}, &stdout, &stderr, MemoryCLIEnv{
		LookupEnv: func(k string) (string, bool) {
			v, ok := map[string]string{
				"RAGFLOW_CONFIG_FILE": envCfgFile,
				"RAGFLOW_MEMORY_ID":   "m-override",
			}[k]
			return v, ok
		},
		UserConfigDir: func() (string, error) { return emptyCfgDir, nil },
		HTTPClient:    srv.Client(),
	})
	if code != 0 {
		t.Fatalf("flag config search failed: code=%d stderr=%q", code, stderr.String())
	}
	if gotPath != "/prefix/api/v1/memories/m-override/search" || gotAuth != "Bearer flag-key" {
		t.Fatalf("got path=%q auth=%q", gotPath, gotAuth)
	}
	if int(gotBody["limit"].(float64)) != 7 || int(gotBody["preview_chars"].(float64)) != 120 {
		t.Fatalf("config defaults not applied: %v", gotBody)
	}
	fo, ok := gotBody["fact_options"].(map[string]any)
	if !ok || fo["similarity_threshold"].(float64) != 0 || fo["keywords_similarity_weight"].(float64) != 0.8 {
		t.Fatalf("fact_options = %v, want explicit 0 and 0.8", gotBody["fact_options"])
	}

	// Raw query must NOT send fact_options from config.
	gotBody = nil
	stdout.Reset()
	stderr.Reset()
	code = RunMemoryCLIWithEnv([]string{"memory", "search", "SearchFacts", "--scope", "raw", "--config", flagCfgFile}, &stdout, &stderr, MemoryCLIEnv{
		LookupEnv:     func(string) (string, bool) { return "", false },
		UserConfigDir: func() (string, error) { return emptyCfgDir, nil },
		HTTPClient:    srv.Client(),
	})
	if code != 0 {
		t.Fatalf("raw search failed: code=%d stderr=%q", code, stderr.String())
	}
	if _, exists := gotBody["fact_options"]; exists {
		t.Fatalf("raw search sent fact_options: %v", gotBody)
	}
}

func TestMemoryCLIPlainOutputAndGet(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/memories/m1/search":
			b, _ := io.ReadAll(r.Body)
			if strings.Contains(string(b), `"empty"`) {
				_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"results":[]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"results":[` +
				`{"id":"10004","type":"raw","origin":"unknown","content":"raw preview","valid_at":"2026-12-15T10:05:00+08:00","invalid_at":null,"truncated":true},` +
				`{"id":"10012","type":"fact","content":"fact preview","valid_at":"2026-12-15T10:03:00+08:00","invalid_at":null,"source_ids":["10001"],"truncated":false},` +
				`{"id":"10021","type":"observation","content":"obs preview","valid_at":"2026-12-15T10:06:00+08:00","invalid_at":"2026-12-16T00:00:00+08:00","truncated":false,"sources":[{"fact_id":"10012","raw_id":"10001","invalid_at":null}]}` +
				`]}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/messages/m1:10001/content" && r.URL.Query().Get("view") == "agent":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"10001","type":"raw","origin":"hook","content":"User Input: hi\nAgent Response: bye","valid_at":"2026-12-15T10:03:00+08:00","invalid_at":null}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	env := MemoryCLIEnv{
		LookupEnv: func(k string) (string, bool) {
			v, ok := map[string]string{
				"RAGFLOW_HOST":      srv.URL,
				"RAGFLOW_API_KEY":   "test-key",
				"RAGFLOW_MEMORY_ID": "m1",
			}[k]
			return v, ok
		},
		UserConfigDir: func() (string, error) { return t.TempDir(), nil },
		HTTPClient:    srv.Client(),
	}

	// Plain search output: origin ONLY on raw, type on fact/observation, blank line between items, no evidence fields.
	var stdout, stderr bytes.Buffer
	code := RunMemoryCLIWithEnv([]string{"memory", "search", "--scope", "raw", "--output", "plain"}, &stdout, &stderr, env)
	if code != 0 {
		t.Fatalf("plain search failed: code=%d stderr=%q", code, stderr.String())
	}
	wantPlain := "id=10004 type=raw origin=unknown valid_at=2026-12-15T10:05:00+08:00 invalid_at=null truncated=true\n" +
		"raw preview\n\n" +
		"id=10012 type=fact valid_at=2026-12-15T10:03:00+08:00 invalid_at=null truncated=false\n" +
		"fact preview\n\n" +
		"id=10021 type=observation valid_at=2026-12-15T10:06:00+08:00 invalid_at=2026-12-16T00:00:00+08:00 truncated=false\n" +
		"obs preview\n"
	if stdout.String() != wantPlain {
		t.Fatalf("plain output =\n%q\nwant:\n%q", stdout.String(), wantPlain)
	}

	// Empty plain search produces empty stdout and exits 0.
	stdout.Reset()
	stderr.Reset()
	code = RunMemoryCLIWithEnv([]string{"memory", "search", "empty", "--scope", "raw", "--output", "plain"}, &stdout, &stderr, env)
	if code != 0 || stdout.Len() != 0 {
		t.Fatalf("empty plain search: code=%d stdout=%q", code, stdout.String())
	}

	// memory get JSON and plain.
	stdout.Reset()
	stderr.Reset()
	code = RunMemoryCLIWithEnv([]string{"memory", "get", "10001"}, &stdout, &stderr, env)
	if code != 0 || !strings.Contains(stdout.String(), `"origin":"hook"`) {
		t.Fatalf("get json: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = RunMemoryCLIWithEnv([]string{"memory", "get", "10001", "--output", "plain"}, &stdout, &stderr, env)
	if code != 0 || stdout.String() != "User Input: hi\nAgent Response: bye" {
		t.Fatalf("get plain: code=%d stdout=%q", code, stdout.String())
	}
}

func TestMemoryCLIErrorNormalizationAndExitCodes(t *testing.T) {
	// 1. Argument errors -> exit 2, empty stdout, English stderr.
	env := MemoryCLIEnv{
		LookupEnv: func(k string) (string, bool) {
			v, ok := map[string]string{"RAGFLOW_API_KEY": "k", "RAGFLOW_MEMORY_ID": "m1"}[k]
			return v, ok
		},
		UserConfigDir: func() (string, error) { return t.TempDir(), nil },
	}
	for _, args := range [][]string{
		{"memory"},
		{"memory", "unknown"},
		{"memory", "search", "--scope", "wiki"},
		{"memory", "search", "--limit", "101"},
		{"memory", "search", "--preview-chars", "0"},
		{"memory", "search", "--output", "table"},
		{"memory", "search", "--memory-id", "m2"},
		{"memory", "search", "--api-key", "secret"},
		{"memory", "get"},
		{"memory", "get", "   "},
		{"memory", "get", "1", "2"},
	} {
		var stdout, stderr bytes.Buffer
		code := RunMemoryCLIWithEnv(args, &stdout, &stderr, env)
		if code != 2 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Fatalf("args=%v: code=%d stdout=%q stderr=%q; want code=2 empty stdout", args, code, stdout.String(), stderr.String())
		}
		for _, r := range stderr.String() {
			if unicode.Is(unicode.Han, r) {
				t.Fatalf("stderr for %v contains CJK: %q", args, stderr.String())
			}
		}
	}

	// 2. Server business error (data.error precedence) & HTTP status normalization (including non-JSON HTML 403).
	cases := []struct {
		name      string
		status    int
		body      string
		wantCode  string
		wantRetry bool
	}{
		{
			name:      "data.error takes precedence on 200",
			status:    200,
			body:      `{"code":409,"message":"disabled","data":{"error":{"code":"PIPELINE_DISABLED","message":"Facts pipeline is disabled.","retryable":false}}}`,
			wantCode:  "PIPELINE_DISABLED",
			wantRetry: false,
		},
		{
			name:      "data.error takes precedence over HTTP 403",
			status:    403,
			body:      `{"code":403,"message":"denied","data":{"error":{"code":"SCOPE_UNAVAILABLE","message":"Missing scope.","retryable":false}}}`,
			wantCode:  "SCOPE_UNAVAILABLE",
			wantRetry: false,
		},
		{
			name:      "non-JSON HTML 403",
			status:    403,
			body:      `<html><body>403 Forbidden</body></html>`,
			wantCode:  "ACCESS_DENIED",
			wantRetry: false,
		},
		{
			name:      "HTTP 400",
			status:    400,
			body:      `bad request`,
			wantCode:  "INVALID_ARGUMENT",
			wantRetry: false,
		},
		{
			name:      "HTTP 404",
			status:    404,
			body:      `not found`,
			wantCode:  "NOT_FOUND",
			wantRetry: false,
		},
		{
			name:      "HTTP 408",
			status:    408,
			body:      `timeout`,
			wantCode:  "UNAVAILABLE",
			wantRetry: true,
		},
		{
			name:      "HTTP 413",
			status:    413,
			body:      `too large`,
			wantCode:  "PAYLOAD_TOO_LARGE",
			wantRetry: false,
		},
		{
			name:      "HTTP 422",
			status:    422,
			body:      `unprocessable`,
			wantCode:  "INVALID_ARGUMENT",
			wantRetry: false,
		},
		{
			name:      "HTTP 429",
			status:    429,
			body:      `rate limited`,
			wantCode:  "UNAVAILABLE",
			wantRetry: true,
		},
		{
			name:      "other 4xx (418)",
			status:    418,
			body:      `teapot`,
			wantCode:  "UNAVAILABLE",
			wantRetry: false,
		},
		{
			name:      "HTTP 503",
			status:    503,
			body:      `service unavailable`,
			wantCode:  "UNAVAILABLE",
			wantRetry: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			var stdout, stderr bytes.Buffer
			code := RunMemoryCLIWithEnv([]string{"memory", "get", "10001"}, &stdout, &stderr, MemoryCLIEnv{
				LookupEnv: func(k string) (string, bool) {
					v, ok := map[string]string{
						"RAGFLOW_HOST":      srv.URL,
						"RAGFLOW_API_KEY":   "test-key",
						"RAGFLOW_MEMORY_ID": "m1",
					}[k]
					return v, ok
				},
				UserConfigDir: func() (string, error) { return t.TempDir(), nil },
				HTTPClient:    srv.Client(),
			})
			if code != 1 || stderr.Len() == 0 {
				t.Fatalf("code=%d stderr=%q, want exit 1 with stderr diagnostic", code, stderr.String())
			}
			var got memoryCLIErrorEnvelope
			if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
				t.Fatalf("stdout not valid JSON error object: %v; stdout=%q", err, stdout.String())
			}
			if got.Error.Code != tc.wantCode || got.Error.Retryable != tc.wantRetry || strings.TrimSpace(got.Error.Message) == "" {
				t.Fatalf("got error=%+v, want code=%s retryable=%v", got.Error, tc.wantCode, tc.wantRetry)
			}
		})
	}

	// 3. Network failure -> exit 1, UNAVAILABLE retryable=true.
	closedSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	var stdout, stderr bytes.Buffer
	code := RunMemoryCLIWithEnv([]string{"memory", "search", "--scope", "raw"}, &stdout, &stderr, MemoryCLIEnv{
		LookupEnv: func(k string) (string, bool) {
			v, ok := map[string]string{
				"RAGFLOW_HOST":      closedURL,
				"RAGFLOW_API_KEY":   "test-key",
				"RAGFLOW_MEMORY_ID": "m1",
			}[k]
			return v, ok
		},
		UserConfigDir: func() (string, error) { return t.TempDir(), nil },
	})
	if code != 1 {
		t.Fatalf("network error code = %d, want 1", code)
	}
	var netErr memoryCLIErrorEnvelope
	if err := json.Unmarshal(stdout.Bytes(), &netErr); err != nil {
		t.Fatalf("network error stdout invalid JSON: %v; stdout=%q", err, stdout.String())
	}
	if netErr.Error.Code != "UNAVAILABLE" || !netErr.Error.Retryable {
		t.Fatalf("network error = %+v, want UNAVAILABLE retryable=true", netErr.Error)
	}
}
