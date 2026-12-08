// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func writeDaemonTOML(t *testing.T, configHome, body string) {
	t.Helper()
	c := assert.NewAborting(t)
	dir := filepath.Join(configHome, "rafiki")
	c.NoError(os.MkdirAll(dir, 0o700), "create config directory")
	c.NoError(os.WriteFile(filepath.Join(dir, "rafikid.toml"), []byte(body), 0o600), "write daemon config")
}

func TestDaemonConfigInjectsTOML(t *testing.T) {
	if os.Getenv("RAFIKI_TEST_DSN") == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	t.Setenv("RAFIKI_MAX_DEPTH", "") // restore any ambient value on cleanup
	assert.NewAborting(t).NoError(os.Unsetenv("RAFIKI_MAX_DEPTH"), "unset depth to allow injection")
	for _, name := range []string{"TOML", "environment wins"} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			config := t.TempDir()
			writeDaemonTOML(t, config, "[agents]\nmax_depth = 1\n")
			env := []string{"XDG_CONFIG_HOME=" + config, "RAFIKI_ENV_FILE="}
			if name != "TOML" {
				env = append(env, "RAFIKI_MAX_DEPTH=2")
			}
			d := bootDaemonDB(t, nextDaemonID(), env...)
			// This harness leaves the work directory behind for restart tests.
			t.Cleanup(d.stopDaemon)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			client := d.control(t)
			spawn := func(parent string) (string, error) {
				r, err := client.Spawn(ctx, connect.NewRequest(&pb.SpawnRequest{
					ParentChildId: parent, Cwd: d.homeDir, NoSession: true,
					Kind: "fundi", Model: "anthropic/sonnet-latest", MaxDepth: new(int32(2)),
				}))
				if err != nil {
					return "", err
				}
				return r.Msg.GetChildId(), nil
			}
			root, err := spawn("")
			c.NoError(err, "spawn depth 0")
			parent, err := spawn(root)
			c.NoError(err, "spawn depth 1")
			child, err := spawn(parent)
			if name == "TOML" {
				// The absolute ceiling first clamps the depth-1 parent's
				// grant to zero, so admission refuses on that grant.
				c.Error(err, "refuse depth 2")
				c.StrContains(err.Error(), "was granted depth 0 and may not spawn", "max-depth refusal")
			} else {
				c.NoError(err, "environment ceiling admits depth 2")
				c.NotEq("", child, "spawn returned a child id")
			}
		})
	}
}
