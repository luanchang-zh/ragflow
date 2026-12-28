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
	"fmt"
	"io"
	"strings"

	memorypkg "ragflow/internal/memory"
)

// IsMemoryHookCommand reports whether args invoke one of the top-level Hook
// management commands. The capture entry is intentionally hidden from help but
// still dispatched before the generic CLI initializes a server connection.
func IsMemoryHookCommand(args []string) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "--config" || arg == "-o" || arg == "--output" {
			i++
			continue
		}
		if strings.HasPrefix(arg, "--config=") || strings.HasPrefix(arg, "--output=") {
			continue
		}
		if strings.HasPrefix(arg, "-") {
			return false
		}
		return arg == "install-hook" || arg == "uninstall-hook" || arg == "capture-memory"
	}
	return false
}

// RunMemoryCLI executes one of the top-level Agent Memory Hook commands and
// returns the process exit code: 0 success, 1 server/network error,
// 2 argument or local config error.
func RunMemoryCLI(args []string, stdout, stderr io.Writer) int {
	return RunMemoryCLIWithEnv(args, stdout, stderr, defaultMemoryCLIEnv())
}

// RunMemoryCLIWithEnv executes with injectable environment hooks for tests.
func RunMemoryCLIWithEnv(args []string, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	defaults := defaultMemoryCLIEnv()
	if env.LookupEnv == nil {
		env.LookupEnv = defaults.LookupEnv
	}
	if env.UserConfigDir == nil {
		env.UserConfigDir = defaults.UserConfigDir
	}
	if env.HomeDir == nil {
		env.HomeDir = defaults.HomeDir
	}
	if env.Getwd == nil {
		env.Getwd = defaults.Getwd
	}
	if env.HTTPClient == nil {
		env.HTTPClient = defaults.HTTPClient
	}
	if env.Now == nil {
		env.Now = defaults.Now
	}
	if env.Stdin == nil {
		env.Stdin = defaults.Stdin
	}
	if env.Executable == nil {
		env.Executable = defaults.Executable
	}

	var (
		explicitConfigPath string
		hasExplicitConfig  bool
		outputFormat       = "text"
		outputSet          bool
		wantHelp           bool
		positionals        []string
	)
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
		case "--help", "-help", "-h":
			wantHelp = true
		case "--config":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --config requires a file path.")
				return 2
			}
			explicitConfigPath = v
			hasExplicitConfig = true
		case "-o", "--output":
			v, ok := nextVal()
			if !ok || (v != "json" && v != "text" && v != "plain") {
				fmt.Fprintln(stderr, "Error: --output must be json or text.")
				return 2
			}
			outputFormat = v
			outputSet = true
		default:
			if strings.HasPrefix(args[i], "-") {
				fmt.Fprintf(stderr, "Error: unknown flag %q.\n", name)
				return 2
			}
			positionals = append(positionals, args[i])
		}
	}
	if len(positionals) == 0 {
		fmt.Fprintln(stderr, "Error: missing command (expected: install-hook or uninstall-hook).")
		return 2
	}
	command := positionals[0]
	subArgs := positionals[1:]
	if command == "capture-memory" {
		if wantHelp || outputSet || len(subArgs) != 1 {
			fmt.Fprintln(stderr, "Error: invalid capture-memory invocation.")
			return 2
		}
		host, err := memorypkg.NormalizeHost(subArgs[0])
		if err != nil {
			fmt.Fprintln(stderr, "Error: "+err.Message)
			return 2
		}
		return runMemoryCaptureCLI(host, explicitConfigPath, hasExplicitConfig, stdout, stderr, env)
	}
	if wantHelp {
		printMemoryAgentCLIUsage(stdout)
		return 0
	}
	if command != "install-hook" && command != "uninstall-hook" {
		fmt.Fprintf(stderr, "Error: unknown command %q.\n", command)
		return 2
	}
	if len(subArgs) == 0 {
		fmt.Fprintf(stderr, "Error: %s requires <host>", command)
		if command == "install-hook" {
			fmt.Fprint(stderr, " <memory_id>")
		}
		fmt.Fprintln(stderr, ".")
		return 2
	}
	host, hostErr := memorypkg.NormalizeHost(subArgs[0])
	if hostErr != nil {
		fmt.Fprintln(stderr, "Error: "+hostErr.Message)
		return 2
	}
	switch command {
	case "install-hook":
		if len(subArgs) < 2 || strings.TrimSpace(subArgs[1]) == "" {
			fmt.Fprintln(stderr, "Error: install-hook requires <host> <memory_id>.")
			return 2
		}
		if len(subArgs) > 2 {
			fmt.Fprintf(stderr, "Error: unexpected argument %q.\n", subArgs[2])
			return 2
		}
		return runMemoryInstallHookCLI(host, strings.TrimSpace(subArgs[1]), explicitConfigPath, hasExplicitConfig, outputFormat, stdout, stderr, env)
	case "uninstall-hook":
		if len(subArgs) > 1 {
			fmt.Fprintf(stderr, "Error: unexpected argument %q.\n", subArgs[1])
			return 2
		}
		return runMemoryUninstallHookCLI(host, explicitConfigPath, hasExplicitConfig, outputFormat, stdout, stderr, env)
	}
	return 2
}

func printMemoryAgentCLIUsage(w io.Writer) {
	fmt.Fprintln(w, `Usage:
  ragflow-cli install-hook <host> <memory_id> [--config PATH] [--output text|json]
  ragflow-cli uninstall-hook <host> [--config PATH] [--output text|json]

Hosts: codex, dsh, workbuddy.

The Hook records local agent turns into the private Spool and never performs
network I/O. Memory reads use the generic filesystem commands:
  ragflow-cli ls memories
  ragflow-cli search "<query>" memories/<memory_id>[/facts|/sessions/messages]
  ragflow-cli cat memories/<memory_id>/facts/<record_id>
  ragflow-cli cat memories/<memory_id>/sessions/messages/<record_id>

Trusted configuration:
  1. --config <path>
  2. RAGFLOW_AGENT_MEMORY_CONFIG
  3. <UserConfigDir>/ragflow/agent-memory/config.json`)
}
