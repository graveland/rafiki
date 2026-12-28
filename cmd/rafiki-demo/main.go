// SPDX-License-Identifier: Apache-2.0

// rafiki-demo is the part of a public demonstration server that is not rafikid: a
// scripted model provider, and the upkeep of the sample agents. See README.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/demo"
	"go.graveland.dev/rafiki/pkg/release"
	"go.graveland.dev/rafiki/pkg/relsign"
	"go.graveland.dev/rafiki/pkg/version"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := root().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "rafiki-demo:", err)
		os.Exit(1)
	}
}

func root() *cobra.Command {
	cmd := &cobra.Command{
		Use: "rafiki-demo", Short: "Scripted model provider and sample agents for a demonstration server",
		Version: version.Version, SilenceUsage: true, SilenceErrors: true,
	}
	cmd.AddCommand(provider(), files(), download(),
		upkeep("reset", "Remove what visitors left and make the sample agents again", 5*time.Minute, func(ctx context.Context, s *demo.Server) error {
			if err := s.Reset(ctx); err != nil {
				return err
			}
			return s.Seed(ctx)
		}),
		upkeep("check", "Play every scene and fail if something did not happen", 3*time.Minute, func(ctx context.Context, s *demo.Server) error {
			return s.Check(ctx)
		}))
	return cmd
}

func provider() *cobra.Command {
	var listen, executor string
	var pace time.Duration
	cmd := &cobra.Command{
		Use: "provider", Short: "Serve the scripted model (Anthropic Messages API)", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			srv := &http.Server{Addr: listen, Handler: &demo.Provider{Pace: pace, Executor: executor}, ReadHeaderTimeout: 10 * time.Second}
			go func() {
				<-cmd.Context().Done()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = srv.Shutdown(ctx)
			}()
			if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:18036", "address to listen on")
	cmd.Flags().StringVar(&executor, "executor", "demo", "name of the executor with the sample project")
	cmd.Flags().DurationVar(&pace, "pace", 35*time.Millisecond, "time between two words of an answer")
	return cmd
}

func files() *cobra.Command {
	return &cobra.Command{
		Use: "files <directory>", Short: "Write the sample project that the agents look at", Args: cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error { return demo.WriteSample(args[0]) },
	}
}

func download() *cobra.Command {
	var tag string
	cmd := &cobra.Command{
		Use: "download <directory>", Short: "Put the programs of a release into <directory>/<tag> and print the tag",
		Long: "Put rafiki, rafikid and rafiki-demo of a release into <directory>/<tag> and print the tag.\n" +
			"A release whose signature is wrong is refused. One that is there already is not downloaded again.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, client := cmd.Context(), release.NewClient("")
			if tag == "" {
				latest, err := client.LatestTag(ctx)
				if err != nil {
					return err
				}
				tag = latest
			}
			if _, err := relsign.ParseTag(tag); err != nil {
				return err
			}
			dir := filepath.Join(args[0], tag)
			if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
				if err := fetch(ctx, client, tag, dir); err != nil {
					return err
				}
			} else if err != nil {
				return err
			}
			fmt.Println(tag)
			return nil
		},
	}
	cmd.Flags().StringVar(&tag, "version", "", "tag of the release (default: the latest)")
	return cmd
}

// fetch makes dir with the programs of a release. dir appears only when it is complete.
func fetch(ctx context.Context, client *release.Client, tag, dir string) error {
	tmp, err := os.MkdirTemp(filepath.Dir(dir), ".download-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	for _, name := range []string{"rafiki", "rafikid", "rafiki-demo"} {
		_, err := client.StageBinary(ctx, relsign.TrustedKeys, tag, runtime.GOOS, runtime.GOARCH, name, filepath.Join(tmp, name))
		if err != nil {
			return fmt.Errorf("download %s of %s: %w", name, tag, err)
		}
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		return err
	}
	return os.Rename(tmp, dir)
}

func upkeep(use, short string, limit time.Duration, do func(context.Context, *demo.Server) error) *cobra.Command {
	var url, tokenFile, dir string
	cmd := &cobra.Command{
		Use: use, Short: short, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			token, err := os.ReadFile(tokenFile)
			if err != nil {
				return fmt.Errorf("read the visitor's token: %w", err)
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), limit)
			defer cancel()
			return do(ctx, demo.Connect(url, strings.TrimSpace(string(token)), dir))
		},
	}
	cmd.Flags().StringVar(&url, "url", "http://127.0.0.1:8035", "address of the server")
	cmd.Flags().StringVar(&tokenFile, "token-file", "", "file with the visitor's token")
	cmd.Flags().StringVar(&dir, "dir", "", "directory of the sample project on the executor")
	_ = cmd.MarkFlagRequired("token-file")
	_ = cmd.MarkFlagRequired("dir")
	return cmd
}
