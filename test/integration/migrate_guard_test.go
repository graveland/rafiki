// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"os"
	"os/exec"
	"testing"

	"github.com/multigres/testkit/assert"
)

// A booted daemon must report the application_name `rafikid migrate` looks
// for, so a migration of the database it uses is refused.
func TestMigrateRefusesTheDatabaseARunningDaemonUses(t *testing.T) {
	c := assert.NewAborting(t)
	_ = bootDaemonDB(t, "migrate-guard-test")

	cmd := exec.Command(daemonBinary(), "migrate", "--db", os.Getenv("RAFIKI_TEST_DSN"))
	cmd.Env = append(os.Environ(), "XDG_CONFIG_HOME="+t.TempDir(), "RAFIKI_CONFIG=", "RAFIKI_ENV_FILE=")
	out, err := cmd.CombinedOutput()

	c.Error(err, "migrate ran under a running daemon: %s", out)
	c.StrContains(string(out), "a rafikid daemon is connected to this database",
		"refusal does not name the connected daemon: %s", out)
}
