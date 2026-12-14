// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// daemonApplicationName is the application_name the daemon's pool reports to
// PostgreSQL. `rafikid migrate` looks for it in pg_stat_activity to find a
// daemon using the database it would change, wherever that daemon runs.
const daemonApplicationName = "rafikid"

// migrateForceHint ends every refusal: the guard stops an accidental migration,
// not an operator who knows the running daemon tolerates the new schema.
const migrateForceHint = "Stop it first (rafiki service stop), or re-run with --force to migrate under a running daemon"

// refuseMigrateUnderLocalDaemon refuses to migrate this host's embedded
// database while this host's daemon answers on its control socket. A daemon
// keeps writing with the schema it was built for, so a migration under it
// breaks its writes until it is restarted. It runs before the DSN is resolved,
// so a refusal starts no server and takes no use claim. Daemons that do not
// report daemonApplicationName are caught only by this check.
func refuseMigrateUnderLocalDaemon(configured string) error {
	if !isEmbedded(configured) {
		return nil
	}
	if listening, socket := daemonListening(); listening {
		return fmt.Errorf("rafikid migrate: rafikid is running on this host (%s accepts connections) and uses the "+
			"embedded database this would migrate. %s", socket, migrateForceHint)
	}
	return nil
}

// refuseMigrateUnderConnectedDaemon refuses when any daemon holds a connection
// to the target database, which covers external databases and daemons on
// other hosts.
func refuseMigrateUnderConnectedDaemon(ctx context.Context, pool *pgxpool.Pool) error {
	var pid int32
	var addr string
	err := pool.QueryRow(ctx, `
SELECT pid, coalesce(host(client_addr), 'a local socket')
FROM pg_stat_activity
WHERE datname = current_database()
  AND application_name = $1
  AND pid <> pg_backend_pid()
ORDER BY pid
LIMIT 1`, daemonApplicationName).Scan(&pid, &addr)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("rafikid migrate: checking for a running daemon: %w", err)
	}
	return fmt.Errorf("rafikid migrate: a rafikid daemon is connected to this database (backend pid %d, from %s). %s",
		pid, addr, migrateForceHint)
}
