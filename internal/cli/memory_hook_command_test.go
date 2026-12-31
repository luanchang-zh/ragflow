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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func writeTestBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func writeTestFile(t *testing.T, path, content string) string {
	t.Helper()
	writeTestBytes(t, path, []byte(content))
	return path
}

func mustReadString(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func newMemoryHookTestEnv(t *testing.T) (memoryHookEnv, string, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	for _, key := range []string{"CODEX_HOME", "WORKBUDDY_CONFIG_DIR", "DSH_HOME"} {
		t.Setenv(key, "")
	}
	cliPath := filepath.Join(home, "bin dir's", "ragflow-cli")
	writeTestFile(t, cliPath, "#!/bin/sh\n")
	env := defaultMemoryHookEnv()
	env.executable = func() (string, error) { return cliPath, nil }
	return env, home, cliPath
}

func hookTestConfig(host string) string {
	u, _ := url.Parse(host)
	return "host: " + u.Host + "\napi_key: secret-key\n"
}

func hookTestRF(t *testing.T, home, name, hostport string) string {
	return writeTestFile(t, filepath.Join(home, name, "rf.yml"), "host: "+hostport+"\napi_key: secret-key\n")
}

func mustHookOK(t *testing.T, env memoryHookEnv, args ...string) string {
	t.Helper()
	code, out, errOut := runHookTest(env, args, "")
	if code != 0 {
		t.Fatalf("hook args %v failed (%d): %s", args, code, errOut)
	}
	return out
}

func mustFailHook(t *testing.T, env memoryHookEnv, args ...string) string {
	t.Helper()
	code, _, errOut := runHookTest(env, args, "")
	if code == 0 {
		t.Fatalf("hook args %v unexpectedly succeeded", args)
	}
	return errOut
}

func snapshotFiles(t *testing.T, paths ...string) map[string]string {
	t.Helper()
	m := make(map[string]string, len(paths))
	for _, p := range paths {
		m[p] = mustReadString(t, p)
	}
	return m
}

func assertFilesUnchanged(t *testing.T, before map[string]string) {
	t.Helper()
	for p, want := range before {
		if got := mustReadString(t, p); got != want {
			t.Fatalf("file %s changed unexpectedly", p)
		}
	}
}

func runHookTest(env memoryHookEnv, args []string, stdin string) (int, string, string) {
	var out, errBuf bytes.Buffer
	code := runMemoryHookCommand(args, strings.NewReader(stdin), &out, &errBuf, env)
	return code, out.String(), errBuf.String()
}

type recordedPost struct{ auth, key, body string }

type hookTestServer struct {
	srv      *httptest.Server
	mu       sync.Mutex
	posts    []recordedPost
	requests int
	perm     int32
	override string
	delayNs  atomic.Int64
	msgCode  atomic.Int32
}

func newHookTestServer(t *testing.T, perm int32) *hookTestServer {
	t.Helper()
	s := &hookTestServer{perm: perm}
	s.msgCode.Store(202)
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.requests++
		s.mu.Unlock()
		switch {
		case r.URL.Path == "/api/v1/users/me":
			if r.Header.Get("Authorization") != "Bearer secret-key" {
				w.WriteHeader(401)
				w.Write([]byte(`{"code":401}`))
				return
			}
			w.Write([]byte(`{"code":0,"data":{"id":"user-123"}}`))
		case strings.HasPrefix(r.URL.Path, "/api/v1/memories/") && strings.HasSuffix(r.URL.Path, "/config"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/memories/"), "/config")
			if s.override != "" {
				id = s.override
			}
			fmt.Fprintf(w, `{"code":0,"data":{"id":%q,"operator_permission":%d}}`, id, s.perm)
		case r.URL.Path == "/api/v1/messages" && r.Method == http.MethodPost:
			b, _ := io.ReadAll(r.Body)
			s.mu.Lock()
			s.posts = append(s.posts, recordedPost{r.Header.Get("Authorization"), r.Header.Get("Idempotency-Key"), string(b)})
			s.mu.Unlock()
			if d := s.delayNs.Load(); d > 0 {
				time.Sleep(time.Duration(d))
			}
			if code := s.msgCode.Load(); code != 202 {
				w.WriteHeader(int(code))
				w.Write([]byte("private-body-secret-key"))
				return
			}
			w.WriteHeader(202)
			w.Write([]byte(`{"code":0,"data":{"tasks":[]}}`))
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *hookTestServer) hostport() string {
	u, _ := url.Parse(s.srv.URL)
	return u.Host
}

func (s *hookTestServer) postSnapshot() []recordedPost {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedPost(nil), s.posts...)
}

func (s *hookTestServer) requestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

func TestMemoryHookCommandDiscoveryAndValidation(t *testing.T) {
	for _, args := range [][]string{
		{"-f", "a.yml", "install-hook", "codex", "m"},
		{"--config=a.yml", "uninstall-hook", "dsh"},
		{"capture-memory", "codex"},
		{"install-hook"},
	} {
		if !IsMemoryHookCommand(args) {
			t.Fatalf("expected hook dispatch for %v", args)
		}
	}
	for _, args := range [][]string{{"ls", "memories"}, {"--help"}, {"--api", "install-hook"}, {"-t", "tok", "install-hook"}} {
		if IsMemoryHookCommand(args) {
			t.Fatalf("unexpected hook dispatch for %v", args)
		}
	}
	env, _, _ := newMemoryHookTestEnv(t)
	for _, args := range [][]string{
		{"install-hook"}, {"install-hook", "badhost", "m"}, {"install-hook", "codex"},
		{"install-hook", "codex", "m", "extra"}, {"install-hook", "codex", "m", "--bogus"},
		{"uninstall-hook"}, {"uninstall-hook", "codex", "extra"}, {"uninstall-hook", "unknown"},
		{"capture-memory", "codex", "extra"}, {"capture-memory"}, {"capture-memory", "--help"},
	} {
		if code, _, errOut := runHookTest(env, args, "{}"); code != 2 || errOut == "" {
			t.Fatalf("args %v -> code=%d stderr=%q", args, code, errOut)
		}
	}
}

func TestMemoryHookInstallPreflightFailuresPreservePrevious(t *testing.T) {
	env, home, _ := newMemoryHookTestEnv(t)
	srv := newHookTestServer(t, 8)
	cfgPath := hookTestRF(t, home, "good", srv.hostport())
	mustHookOK(t, env, "-f", cfgPath, "install-hook", "codex", "mem-target")
	hooksPath := filepath.Join(home, ".codex", "hooks.json")
	recordPath, _ := memoryHookRecordPath("codex", env)
	prevHooks, prevRec := mustReadString(t, hooksPath), mustReadString(t, recordPath)

	pwSrv := newHookTestServer(t, 8)
	pwCfg := writeTestFile(t, filepath.Join(home, "pw", "rf.yml"),
		"host: "+pwSrv.hostport()+"\nuser_name: a@b.c\npassword: pw\n")
	noKeyCfg := writeTestFile(t, filepath.Join(home, "nokey", "rf.yml"), "host: 127.0.0.1:1\n")
	badKeyCfg := writeTestFile(t, filepath.Join(home, "badkey", "rf.yml"),
		"host: "+srv.hostport()+"\napi_key: wrong-api-key\n")

	roSrv := newHookTestServer(t, 1)
	roCfg := hookTestRF(t, home, "ro", roSrv.hostport())
	wrongSrv := newHookTestServer(t, 8)
	wrongSrv.override = "different-memory-id"
	wrongCfg := hookTestRF(t, home, "wrong", wrongSrv.hostport())

	for name, cfg := range map[string]string{
		"password-only": pwCfg, "missing-key": noKeyCfg, "bad-key": badKeyCfg,
		"read-only": roCfg, "mismatched-id": wrongCfg,
	} {
		if code, _, errOut := runHookTest(env, []string{"-f", cfg, "install-hook", "codex", "mem-next"}, ""); code == 0 {
			t.Fatalf("%s install unexpectedly succeeded", name)
		} else if strings.Contains(errOut, "wrong-api-key") || strings.Contains(errOut, "private-body") {
			t.Fatalf("%s leaked secret in %q", name, errOut)
		}
	}
	if pwSrv.requestCount() != 0 {
		t.Fatalf("password-only install made HTTP requests (including login): %d", pwSrv.requestCount())
	}
	assertFilesUnchanged(t, map[string]string{hooksPath: prevHooks, recordPath: prevRec})
}

func TestMemoryHookExactHostCommandsLifecycleAndTrust(t *testing.T) {
	for _, host := range []string{"codex", "workbuddy"} {
		t.Run(host, func(t *testing.T) {
			env, home, cliPath := newMemoryHookTestEnv(t)
			srv := newHookTestServer(t, 8)
			cfg1 := hookTestRF(t, home, "cfg1", srv.hostport())
			cfgFile := filepath.Join(home, ".codex", "hooks.json")
			if host == "workbuddy" {
				cfgFile = filepath.Join(home, ".workbuddy", "settings.json")
			}
			foreignSameArgs := "/opt/other-program capture-memory " + host
			foreignSameBase := filepath.Join(home, "other", "ragflow-cli") + " capture-memory " + host
			userGroup := map[string]any{
				"matcher": "keep-group",
				"hooks": []any{
					map[string]any{"type": "command", "command": "user-stop-a"},
					map[string]any{"type": "command", "command": foreignSameArgs, "timeout": 5},
					map[string]any{"type": "command", "command": foreignSameBase},
				},
			}
			seed, _ := json.Marshal(map[string]any{
				"custom": "keep",
				"hooks": map[string]any{
					"Stop":         []any{userGroup},
					"SessionStart": []any{map[string]any{"hooks": []any{map[string]any{"type": "command", "command": "boot"}}}},
				},
			})
			writeTestBytes(t, cfgFile, seed)

			wantCmd := buildMemoryHookCommand(cliPath, host)
			code, out, errOut := runHookTest(env, []string{"install-hook", host, "mem-target", "-f", cfg1}, "")
			if code != 0 || (host == "codex" && !strings.Contains(out, "pending_trust")) {
				t.Fatalf("install: code=%d out=%q err=%q", code, out, errOut)
			}
			for _, sub := range [][]string{
				{"install-hook", host, "mem-target", "--config=" + cfg1},
				{"-f", cfg1, "install-hook", host, "mem-next"},
			} {
				mustHookOK(t, env, sub...)
			}

			var doc map[string]any
			json.Unmarshal([]byte(mustReadString(t, cfgFile)), &doc)
			stop := doc["hooks"].(map[string]any)["Stop"].([]any)
			if len(stop) != 2 {
				t.Fatalf("want user Stop group + one managed group, got %d", len(stop))
			}
			gotGroup0, _ := json.Marshal(stop[0])
			wantGroup0, _ := json.Marshal(userGroup)
			if !bytes.Equal(gotGroup0, wantGroup0) {
				t.Fatalf("foreign same-args/same-basename hooks were touched:\n%s\nwant\n%s", gotGroup0, wantGroup0)
			}
			inner := stop[1].(map[string]any)["hooks"].([]any)
			entry := inner[0].(map[string]any)
			wantTimeout := float64(15)
			if host == "workbuddy" {
				wantTimeout = 15000
			}
			if len(inner) != 1 || entry["command"] != wantCmd || entry["timeout"].(float64) != wantTimeout {
				t.Fatalf("bad managed entry: %+v", entry)
			}

			// Verify the quoted command runs with exact argv through a real shell.
			writeTestFile(t, cliPath, "#!/bin/sh\nprintf '%s|%s|%s' \"$1\" \"$2\" \"$3\"\n")
			if err := os.Chmod(cliPath, 0755); err != nil {
				t.Fatal(err)
			}
			shOut, shErr := exec.Command("sh", "-c", wantCmd).CombinedOutput()
			if shErr != nil || string(shOut) != "capture-memory|"+host+"|" {
				t.Fatalf("shell command argv mismatch: %v out=%q cmd=%q", shErr, shOut, wantCmd)
			}

			if host == "codex" {
				tomlPath := filepath.Join(home, ".codex", "config.toml")
				hkey := cfgFile + ":stop:1:0"
				writeTestFile(t, tomlPath, "[hooks.state.\""+hkey+"\"]\ntrusted_hash = \""+codexHookTrustHash(wantCmd, 15)+"\"\n")
				if _, out, _ := runHookTest(env, []string{"-f", cfg1, "install-hook", host, "mem-next"}, ""); !strings.Contains(out, "trust: trusted") {
					t.Fatalf("expected trusted status: %s", out)
				}
			}

			// Put a foreign hook inside our own group: uninstall removes only exact command.
			stop[1].(map[string]any)["hooks"] = append(inner, map[string]any{"type": "command", "command": "foreign-in-our-group"})
			withSibling, _ := json.Marshal(doc)
			writeTestBytes(t, cfgFile, withSibling)
			mustHookOK(t, env, "uninstall-hook", host)
			afterUn := mustReadString(t, cfgFile)
			var unDoc map[string]any
			json.Unmarshal([]byte(afterUn), &unDoc)
			unStop := unDoc["hooks"].(map[string]any)["Stop"].([]any)
			blob, _ := json.Marshal(unDoc)
			if len(unStop) != 2 || strings.Contains(string(blob), wantCmd) || !strings.Contains(string(blob), "foreign-in-our-group") ||
				!strings.Contains(string(blob), foreignSameArgs) {
				t.Fatalf("uninstall removed wrong entries: %s", blob)
			}

			// Repeated uninstall and record-less uninstall are no-ops even if command remains.
			if code, _, _ := runHookTest(env, []string{"uninstall-hook", host}, ""); code != 0 || mustReadString(t, cfgFile) != afterUn {
				t.Fatal("repeated uninstall modified config")
			}
			rp, _ := memoryHookRecordPath(host, env)
			os.Remove(rp)
			// Re-add exact command without a record; uninstall must not guess ownership.
			seedWithOurCmd, _ := json.Marshal(map[string]any{
				"hooks": map[string]any{"Stop": []any{map[string]any{"hooks": []any{map[string]any{"type": "command", "command": wantCmd}}}}},
			})
			writeTestBytes(t, cfgFile, seedWithOurCmd)
			if code, _, _ := runHookTest(env, []string{"uninstall-hook", host}, ""); code != 0 || mustReadString(t, cfgFile) != string(seedWithOurCmd) {
				t.Fatal("record-less uninstall removed unmanaged hook")
			}

			// Corrupt config must not be overwritten (with a record and without one).
			mustHookOK(t, env, "install-hook", host, "mem-target", "-f", cfg1)
			writeTestFile(t, cfgFile, "{not-json")
			mustFailHook(t, env, "install-hook", host, "m", "-f", cfg1)
			mustFailHook(t, env, "uninstall-hook", host)
			if mustReadString(t, cfgFile) != "{not-json" {
				t.Fatal("corrupt config overwritten")
			}
			rp2, _ := memoryHookRecordPath(host, env)
			os.Remove(rp2)
			if code, _, _ := runHookTest(env, []string{"uninstall-hook", host}, ""); code != 0 || mustReadString(t, cfgFile) != "{not-json" {
				t.Fatal("record-less uninstall touched corrupt config")
			}
		})
	}
}

func setupDSHHookTest(t *testing.T) (memoryHookEnv, string, string, string) {
	t.Helper()
	env, home, _ := newMemoryHookTestEnv(t)
	dshHome := filepath.Join(home, "dsh home")
	t.Setenv("DSH_HOME", dshHome)
	srv := newHookTestServer(t, 8)
	cfg := hookTestRF(t, home, "dsh-cfg", srv.hostport())
	patchPath := filepath.Join(dshHome, "cordis.patch.yml")
	writeTestFile(t, patchPath, "# user comment\n- id: existing-plugin\n  config:\n    cwd: !!js process.cwd()\n")
	return env, patchPath, filepath.Join(dshHome, "profiles", "node_modules", dshHookPluginName), cfg
}

func TestMemoryHookDSHNormalLifecycle(t *testing.T) {
	env, patchPath, pluginDir, cfg := setupDSHHookTest(t)
	for _, mem := range []string{"mem-target", "mem-target", "mem-next"} {
		mustHookOK(t, env, "-f", cfg, "install-hook", "dsh", mem)
	}
	patch := mustReadString(t, patchPath)
	if strings.Count(patch, dshHookPatchStart) != 1 || strings.Count(patch, "# user comment") != 1 ||
		!strings.Contains(patch, "!!js process.cwd()") || strings.Count(patch, "id: "+dshHookPluginName) != 1 {
		t.Fatalf("bad patch after reinstall: %s", patch)
	}
	if _, err := yamlSequenceRoot([]byte(patch)); err != nil {
		t.Fatal(err)
	}
	// Offline uninstall without rf.yml, then repeated uninstall.
	os.Remove(cfg)
	for i := 0; i < 2; i++ {
		mustHookOK(t, env, "uninstall-hook", "dsh")
	}
	afterFirst := mustReadString(t, patchPath)
	if strings.Contains(afterFirst, dshHookPatchStart) || !strings.Contains(afterFirst, "existing-plugin") {
		t.Fatalf("uninstall damaged external entries: %s", afterFirst)
	}
	for _, name := range dshPluginFileNames {
		if _, err := os.Stat(filepath.Join(pluginDir, name)); !os.IsNotExist(err) {
			t.Fatalf("staged file remains: %s", name)
		}
	}
}

func TestMemoryHookDSHForeignOwnershipProtection(t *testing.T) {
	t.Run("foreign directory and look-alike block untouched", func(t *testing.T) {
		env, patchPath, pluginDir, cfg := setupDSHHookTest(t)
		foreignPkg := `{"name":"ragflow-memory","type":"module","main":"index.js"}`
		foreignJS := "// belongs to another package, not RAGFlow"
		pkgPath := writeTestFile(t, filepath.Join(pluginDir, "package.json"), foreignPkg)
		jsPath := writeTestFile(t, filepath.Join(pluginDir, "index.js"), foreignJS)
		writeTestFile(t, patchPath, mustReadString(t, patchPath)+dshHookPatchStart+
			"\n- insert:\n    - id: ragflow-memory\n      name: 'foreign'\n"+dshHookPatchEnd+"\n")
		before := snapshotFiles(t, pkgPath, jsPath, patchPath)
		mustHookOK(t, env, "uninstall-hook", "dsh") // no record -> safe no-op
		mustFailHook(t, env, "install-hook", "dsh", "m", "-f", cfg)
		assertFilesUnchanged(t, before)
	})

	t.Run("symlink staged file never modifies target", func(t *testing.T) {
		env, _, pluginDir, cfg := setupDSHHookTest(t)
		home, _ := env.homeDir()
		outside := writeTestFile(t, filepath.Join(home, "outside.js"), "outside user content")
		writeTestFile(t, filepath.Join(pluginDir, "package.json"), "{}")
		if err := os.Symlink(outside, filepath.Join(pluginDir, "index.js")); err != nil {
			t.Fatal(err)
		}
		mustFailHook(t, env, "install-hook", "dsh", "m", "-f", cfg)
		mustHookOK(t, env, "uninstall-hook", "dsh")
		if mustReadString(t, outside) != "outside user content" {
			t.Fatal("symlink target modified")
		}
	})

	t.Run("tampered staged file blocks install and uninstall without any write", func(t *testing.T) {
		for _, target := range dshPluginFileNames {
			t.Run(target, func(t *testing.T) {
				env, patchPath, pluginDir, cfg := setupDSHHookTest(t)
				mustHookOK(t, env, "-f", cfg, "install-hook", "dsh", "m")
				rp, _ := memoryHookRecordPath("dsh", env)
				targetPath := writeTestFile(t, filepath.Join(pluginDir, target), "user-custom-modification")
				before := snapshotFiles(t, targetPath, patchPath, rp)
				mustFailHook(t, env, "uninstall-hook", "dsh")
				mustFailHook(t, env, "install-hook", "dsh", "mem-next", "-f", cfg)
				assertFilesUnchanged(t, before)
			})
		}
	})

	t.Run("record deleted leaves staged files and block untouched", func(t *testing.T) {
		env, patchPath, pluginDir, cfg := setupDSHHookTest(t)
		mustHookOK(t, env, "-f", cfg, "install-hook", "dsh", "m")
		rp, _ := memoryHookRecordPath("dsh", env)
		before := snapshotFiles(t, patchPath, filepath.Join(pluginDir, "package.json"))
		os.Remove(rp)
		mustHookOK(t, env, "uninstall-hook", "dsh")
		assertFilesUnchanged(t, before)
	})

	t.Run("patch block altered from record refuses uninstall", func(t *testing.T) {
		env, patchPath, pluginDir, cfg := setupDSHHookTest(t)
		mustHookOK(t, env, "-f", cfg, "install-hook", "dsh", "m")
		altered := strings.Replace(mustReadString(t, patchPath), "cliPath: ", "cliPath: '/foreign' # ", 1)
		writeTestFile(t, patchPath, altered)
		rp, _ := memoryHookRecordPath("dsh", env)
		before := snapshotFiles(t, patchPath, rp)
		mustFailHook(t, env, "uninstall-hook", "dsh")
		assertFilesUnchanged(t, before)
		if _, err := os.Stat(filepath.Join(pluginDir, "index.js")); err != nil {
			t.Fatal("staged files removed on patch conflict")
		}
	})

	t.Run("extra foreign file in owned directory survives uninstall", func(t *testing.T) {
		env, _, pluginDir, cfg := setupDSHHookTest(t)
		mustHookOK(t, env, "-f", cfg, "install-hook", "dsh", "m")
		extra := writeTestFile(t, filepath.Join(pluginDir, "user-notes.txt"), "keep me")
		mustHookOK(t, env, "uninstall-hook", "dsh")
		if mustReadString(t, extra) != "keep me" {
			t.Fatal("extra file deleted")
		}
		if _, err := os.Stat(filepath.Join(pluginDir, "index.js")); !os.IsNotExist(err) {
			t.Fatal("owned index.js not removed")
		}
	})

	t.Run("external conflict broken markers and bad YAML stay unchanged", func(t *testing.T) {
		env, patchPath, _, cfg := setupDSHHookTest(t)
		for _, bad := range []string{
			"- insert:\n    - id: ragflow-memory\n      name: 'external'\n",
			dshHookPatchStart + "\n- insert:\n",
			"- [unclosed\n",
		} {
			writeTestFile(t, patchPath, bad)
			mustFailHook(t, env, "install-hook", "dsh", "m", "-f", cfg)
			mustHookOK(t, env, "uninstall-hook", "dsh") // record-less uninstall never touches patch
			assertFilesUnchanged(t, map[string]string{patchPath: bad})
		}
	})
}

func TestMemoryHookCaptureIsolationBoundsAndStatusErrors(t *testing.T) {
	env, home, _ := newMemoryHookTestEnv(t)
	srv := newHookTestServer(t, 8)
	cfgDir := filepath.Join(home, "trusted cfg")
	cfgPath := writeTestFile(t, filepath.Join(cfgDir, "rf.yml"), hookTestConfig(srv.srv.URL))
	decoyDir := filepath.Join(home, "other cwd")
	hookTestRF(t, decoyDir, "decoy-dir", "127.0.0.1:1")
	mustHookOK(t, env, "-f", cfgPath, "install-hook", "dsh", "mem-target")
	oldWD, _ := os.Getwd()
	if err := os.Chdir(decoyDir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(oldWD)

	rawTurn := `{"session_id":"s1","turn_id":"t1","timestamp":"2026-12-31T10:00:00Z","prompt":"Q1","last_assistant_message":"A1","events":[]}`
	for _, in := range []string{rawTurn, rawTurn, strings.Replace(rawTurn, `"t1"`, `"t2"`, 1)} {
		if code, out, errOut := runHookTest(env, []string{"capture-memory", "dsh"}, in); code != 0 || out != "" || errOut != "" {
			t.Fatalf("capture: %d %q %q", code, out, errOut)
		}
	}
	posts := srv.postSnapshot()
	if len(posts) != 3 || posts[0] != posts[1] || posts[0].key == posts[2].key ||
		posts[0].auth != "Bearer secret-key" || !strings.Contains(posts[0].body, `"user_id":"user-123"`) ||
		!strings.Contains(posts[0].body, `"agent_id":"dsh"`) {
		t.Fatalf("bad replay posts: %+v", posts)
	}

	for _, badIn := range []string{"", "   ", "{bad json", `{"session_id":""}`} {
		code, out, _ := runHookTest(env, []string{"capture-memory", "dsh"}, badIn)
		if code != 0 || out != "" || len(srv.postSnapshot()) != 3 {
			t.Fatalf("bad input produced request or wrong exit: %q", badIn)
		}
	}

	// Open stdin never closed -> bounded exit on channel-backed reader.
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	envSlow := env
	envSlow.stdinTimeout = 80 * time.Millisecond
	done := make(chan int, 1)
	go func() {
		r := readerFunc(func([]byte) (int, error) { <-release; return 0, io.EOF })
		done <- runMemoryHookCommand([]string{"capture-memory", "dsh"}, r, io.Discard, io.Discard, envSlow)
	}()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("open stdin code %d", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("open stdin hung")
	}

	// Response timeout: one POST, no retry after late response finishes.
	srv.delayNs.Store(int64(400 * time.Millisecond))
	beforeTimeout := len(srv.postSnapshot())
	envHTTPTimeout := env
	envHTTPTimeout.httpTimeout = 80 * time.Millisecond
	runHookTest(envHTTPTimeout, []string{"capture-memory", "dsh"}, rawTurn)
	time.Sleep(450 * time.Millisecond)
	if len(srv.postSnapshot())-beforeTimeout != 1 {
		t.Fatal("timeout retried POST")
	}
	srv.delayNs.Store(0)

	// 401 and 409: one POST each, no retry, no body/key leak.
	for _, status := range []int{401, 409} {
		srv.msgCode.Store(int32(status))
		before := len(srv.postSnapshot())
		code, out, errOut := runHookTest(env, []string{"capture-memory", "dsh"}, rawTurn)
		time.Sleep(120 * time.Millisecond)
		if code != 0 || out != "" || len(srv.postSnapshot())-before != 1 ||
			!strings.Contains(errOut, fmt.Sprint(status)) || strings.Contains(errOut, "private-body") || strings.Contains(errOut, "secret-key") {
			t.Fatalf("status %d unsafe capture: code=%d posts=%d err=%q", status, code, len(srv.postSnapshot())-before, errOut)
		}
	}
	srv.msgCode.Store(202)

	// Config drift blocks delivery.
	writeTestFile(t, cfgPath, "host: 127.0.0.1:1\napi_key: rotated\n")
	beforeDrift := len(srv.postSnapshot())
	runHookTest(env, []string{"capture-memory", "dsh"}, rawTurn)
	if len(srv.postSnapshot()) != beforeDrift {
		t.Fatal("drifted config still delivered")
	}

	// Uninstall then residual invocation cannot deliver.
	runHookTest(env, []string{"uninstall-hook", "dsh"}, "")
	runHookTest(env, []string{"capture-memory", "dsh"}, rawTurn)
	if len(srv.postSnapshot()) != beforeDrift {
		t.Fatal("residual invocation after uninstall delivered")
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestMemoryHookCodexTranscriptCaptureAndTrustedRoot(t *testing.T) {
	env, home, _ := newMemoryHookTestEnv(t)
	srv := newHookTestServer(t, 8)
	cfg := writeTestFile(t, filepath.Join(home, "cfg", "rf.yml"), hookTestConfig(srv.srv.URL))
	mustHookOK(t, env, "-f", cfg, "install-hook", "codex", "mem-target")
	codexHome := filepath.Join(home, ".codex")
	t.Setenv("CODEX_HOME", codexHome)
	transcript := filepath.Join(codexHome, "sessions", "2026", "12", "31", "rollout-test.jsonl")
	lines := strings.Join([]string{
		`{"type":"session_meta","payload":{"id":"sess-1"}}`,
		`{"type":"event_msg","timestamp":"2026-12-31T02:00:00Z","payload":{"type":"task_started","turn_id":"turn-1"}}`,
		`{"type":"event_msg","payload":{"type":"user_message","message":"real codex question"}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","last_agent_message":"real codex answer"}}`,
	}, "\n") + "\n"
	writeTestFile(t, transcript, lines)
	input, _ := json.Marshal(map[string]any{
		"session_id": "sess-1", "turn_id": "turn-1", "transcript_path": transcript, "hook_event_name": "Stop",
	})
	badInput, _ := json.Marshal(map[string]any{
		"session_id": "sess-1", "turn_id": "turn-1", "transcript_path": filepath.Join(home, "missing.jsonl"), "hook_event_name": "Stop",
	})
	runHookTest(env, []string{"capture-memory", "codex"}, string(badInput))
	code, out, _ := runHookTest(env, []string{"capture-memory", "codex"}, string(input))
	posts := srv.postSnapshot()
	if code != 0 || out != "" || len(posts) != 1 || !strings.Contains(posts[0].body, "real codex question") ||
		!strings.Contains(posts[0].body, `"agent_id":"codex"`) {
		t.Fatalf("codex capture failed or untrusted path posted: code=%d posts=%d", code, len(posts))
	}
}
