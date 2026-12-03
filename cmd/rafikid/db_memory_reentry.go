// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"
	"go.graveland.dev/rafiki/pkg/store"
)

func newDbMemoryReentryCmd() *cobra.Command {
	var digest string
	cmd := &cobra.Command{
		Use:   "memory-reentry (capture|check) FILE",
		Short: "Capture or verify protected memory while all writers and renderers are stopped",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			var baseline store.MemoryReentrySnapshot
			if args[0] == "check" {
				var err error
				baseline, err = store.ReadMemoryReentryBaseline(args[1], digest)
				if err != nil {
					return err
				}
			} else if args[0] != "capture" || cmd.Flags().Changed("sha256") {
				return errors.New("use capture FILE or check FILE --sha256 TRUSTED_DIGEST")
			}
			// Never fall back to the test DSN or the embedded default.
			dsn := os.Getenv("RAFIKI_DB")
			if cmd.Flags().Changed("db") {
				var err error
				dsn, err = cmd.Flags().GetString("db")
				if err != nil {
					return err
				}
			}
			// Do not let resolveDSN start or modify the embedded database. A running
			// embedded server can be addressed explicitly via its socket DSN instead.
			if dsn == "" || isEmbedded(dsn) {
				return errors.New("memory-reentry requires a DSN for an already-running PostgreSQL server")
			}
			ctx := cmd.Context()
			dsn, err := resolveDSN(ctx, dsn)
			if err != nil {
				return errors.New("memory-reentry could not resolve the database DSN")
			}
			pool, err := pgxpool.New(ctx, dsn)
			if err != nil {
				return errors.New("memory-reentry could not open the configured database")
			}
			defer pool.Close()
			fresh, err := store.CaptureMemoryReentry(ctx, pool)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if args[0] == "capture" {
				sha, err := store.WriteMemoryReentryBaseline(args[1], fresh)
				if err != nil {
					return err
				}
				_, err = fmt.Fprintln(out, sha)
				return err
			}
			changes, err := store.CompareMemoryReentry(baseline, fresh)
			if err != nil {
				return err
			}
			for _, c := range changes {
				if _, err := fmt.Fprintf(out, "%s owner=%s row=%s\n", c.Kind, c.Owner, c.ID); err != nil {
					return err
				}
			}
			if len(changes) != 0 {
				return errors.New("protected rows differ; keep rendering disabled until every difference has explicit owner review")
			}
			_, err = fmt.Fprintln(out, "Protected rows match the recorded baseline. Rendering was not enabled.")
			return err
		},
	}
	cmd.Flags().StringVar(&digest, "sha256", "", "trusted SHA-256 from the pre-rollback capture record (required for check)")
	return cmd
}
