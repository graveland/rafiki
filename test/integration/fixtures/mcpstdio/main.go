// SPDX-License-Identifier: Apache-2.0

// Command mcpstdio is the stdio MCP server the MCP integration tests have an
// executor or a daemon host. It is a REAL MCP server (the go-sdk's), so the
// relay is exercised against a real handshake rather than a stand-in.
//
//	-echo            (default) answer "echo <message>"
//	-env_sha256      report whether a named environment variable is set and the
//	                 SHA-256 of its value, never the value itself
//	-crash-on-call   write a diagnostic to stderr and exit 3 on the first call
//	-crash-on-start  write a diagnostic to stderr and exit 3 immediately
//	-report-env NAME include that variable's set/sha256 report in the
//	                 crash-on-start diagnostic
//	-marker-file P   write a marker file at startup, before serving
//	-tag T           accepted and ignored, so a test can put a unique string
//	                 in argv and assert it never reaches a child
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	crashOnCall := flag.Bool("crash-on-call", false, "die on the first tool call, with a diagnostic on stderr")
	crashOnStart := flag.Bool("crash-on-start", false, "die at startup, with a diagnostic on stderr")
	reportEnv := flag.String("report-env", "", "environment variable to report in the crash-on-start diagnostic")
	markerFile := flag.String("marker-file", "", "write this file at startup")
	_ = flag.String("tag", "", "ignored; lets a test place a marker in argv")
	flag.Parse()

	if *markerFile != "" {
		if err := os.WriteFile(*markerFile, []byte("started\n"), 0o600); err != nil {
			fmt.Fprintln(os.Stderr, "fixture marker:", err)
			os.Exit(1)
		}
	}
	if *crashOnStart {
		if *reportEnv != "" {
			fmt.Fprintln(os.Stderr, envReport(*reportEnv))
		} else {
			fmt.Fprintln(os.Stderr, "fatal: crash-on-start")
		}
		os.Exit(3)
	}

	server := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "0.0.1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "echo", Description: "echo the message back"},
		func(_ context.Context, _ *mcp.CallToolRequest, in struct {
			Message string `json:"message"`
		}) (*mcp.CallToolResult, any, error) {
			if *crashOnCall {
				fmt.Fprintln(os.Stderr, "fatal: credentials expired")
				os.Exit(3)
			}
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "echo: " + in.Message}},
			}, nil, nil
		})
	mcp.AddTool(server, &mcp.Tool{
		Name:        "env_sha256",
		Description: "report whether an environment variable is set and the SHA-256 of its value",
	}, func(_ context.Context, _ *mcp.CallToolRequest, in struct {
		Name string `json:"name"`
	}) (*mcp.CallToolResult, any, error) {
		if in.Name == "" {
			return &mcp.CallToolResult{
				IsError: true,
				Content: []mcp.Content{&mcp.TextContent{Text: "name is required"}},
			}, nil, nil
		}
		raw, err := json.Marshal(digestEnv(in.Name))
		if err != nil {
			return nil, nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil, nil
	})
	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		fmt.Fprintln(os.Stderr, "fixture server:", err)
		os.Exit(1)
	}
}

// envDigest is the value-free report of one environment variable.
type envDigest struct {
	Name   string `json:"name"`
	Set    bool   `json:"set"`
	SHA256 string `json:"sha256"`
}

// digestEnv reports whether name is set and the SHA-256 of its value, never
// the value.
func digestEnv(name string) envDigest {
	value, ok := os.LookupEnv(name)
	if !ok {
		return envDigest{Name: name}
	}
	sum := sha256.Sum256([]byte(value))
	return envDigest{Name: name, Set: true, SHA256: hex.EncodeToString(sum[:])}
}

// envReport renders one variable's digest for a stderr diagnostic.
func envReport(name string) string {
	d := digestEnv(name)
	return fmt.Sprintf("env %s set=%t sha256=%s", d.Name, d.Set, d.SHA256)
}
