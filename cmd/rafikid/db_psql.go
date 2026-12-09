// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/paths"
)

// newDbPsqlCmd opens psql on whatever database rafikid is configured for,
// including the embedded one. The embedded server's socket is a data directory
// path, not a hostname, so an operator cannot simply point a client at it; this
// command resolves it, and for the embedded server runs the psql its own tree
// ships (pgClientPath).
func newDbPsqlCmd() *cobra.Command {
	cmd := &cobra.Command{
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			db, _ := cmd.Flags().GetString("db")
			if runtime.GOOS != "linux" || isEmbedded(db) {
				return dbSignalContext(cmd, args)
			}
			return nil // Foreground psql handles terminal interrupts itself.
		},
		Use:   "psql [-- psql args...]",
		Short: "Open psql on rafikid's database (RAFIKI_DB, including the embedded one)",
		Long: `Opens psql against rafikid's database, resolving RAFIKI_DB=embedded first so
the private server is running before the client connects.

The connection is passed to psql through PG* settings, never on its
command line: psql's argv is visible in the process table to every user on the
machine, and a DSN may hold a password. Inherited PG* variables are dropped, so
what psql connects to is exactly what --db (or RAFIKI_DB) named.

The session defaults to search_path=public,conversations, even when the database
role has no default. Explicit DSN options can override it.

Everything after "--" is handed to psql unchanged.`,
		Args:          cobra.ArbitraryArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			// --db is the db group's persistent flag; psql reads it from the
			// inherited set rather than declaring a second flag of that name.
			db, err := cmd.Flags().GetString("db")
			if err != nil {
				return err
			}
			if db == "" {
				return errors.New("--db (or RAFIKI_DB) is required")
			}
			// A client a target needs from PATH is looked up BEFORE the DSN is
			// resolved: a user with no psql installed should learn that at once.
			// The embedded server's own tree ships psql, so it has nothing to
			// look up yet (precheckPgClient).
			if err := precheckPgClient(db, "psql", psqlMissing); err != nil {
				return err
			}
			dsn, release, err := resolvePGToolDSN(cmd.Context(), db)
			if err != nil {
				return err
			}
			defer release()
			inv, err := psqlInvocation(db, dsn, args, os.Environ())
			if err != nil {
				return err
			}
			// The use claim is close-on-exec. It covers provisioning but does
			// not carry over to the exec-replaced client.
			if inv.sslPassword == "" {
				fmt.Fprintln(os.Stderr, inv.target)
				return execProcess(inv.path, inv.argv, inv.env)
			}
			return runPsqlWithTLSPassword(cmd.Context(), inv)
		},
	}

	return cmd
}

// execProcess is syscall.Exec behind a variable. The passthrough REPLACES this
// process with psql — the only way it can hand the terminal to a client without
// going through a shell — and replacing the process is the one thing a test
// cannot observe. So the single test that has to see the argv psql receives
// records it here instead.
var execProcess = syscall.Exec

// pgToolInv is one fully resolved libpq client exec: the program, its argv, the
// environment carrying the connection, and the line telling the operator where
// that connection goes. psql and pg_dump share it because the rule that matters
// — the DSN rides PG*, never argv — is the same for both.
type pgToolInv struct {
	path        string   // absolute program path from exec.LookPath
	argv        []string // the program's name followed by args, unchanged; NEVER any DSN part
	env         []string // environ minus every PG* variable, plus the connection's PG* variables
	target      string   // one line naming where the program will connect
	sslPassword string   // only materialized for the duration of the client run
}

// psqlMissing is the whole remedy an operator needs, in the error itself, for a
// database whose psql has to come from PATH: it is a separate package from the
// server on every platform rafiki runs on.
const psqlMissing = "psql not found on PATH; install the PostgreSQL client " + pgClientInstallHint

// pgClientInstallHint is the install remedy every libpq client these commands
// need shares, so psql, pg_dump and pg_restore never drift apart.
const pgClientInstallHint = "(macOS: brew install libpq && brew link --force libpq; " +
	"Debian/Ubuntu: apt install postgresql-client)"

// pgEnv maps one libpq connection keyword to the environment variable psql
// reads for it. A keyword absent from this table cannot be expressed in the
// environment, and is refused rather than silently dropped.
var pgEnv = map[string]string{
	"host":                 "PGHOST",
	"hostaddr":             "PGHOSTADDR",
	"port":                 "PGPORT",
	"dbname":               "PGDATABASE",
	"user":                 "PGUSER",
	"password":             "PGPASSWORD",
	"sslmode":              "PGSSLMODE",
	"sslrootcert":          "PGSSLROOTCERT",
	"sslcert":              "PGSSLCERT",
	"sslkey":               "PGSSLKEY",
	"sslnegotiation":       "PGSSLNEGOTIATION",
	"connect_timeout":      "PGCONNECT_TIMEOUT",
	"application_name":     "PGAPPNAME",
	"options":              "PGOPTIONS",
	"target_session_attrs": "PGTARGETSESSIONATTRS",
	"channel_binding":      "PGCHANNELBINDING",
	"gssencmode":           "PGGSSENCMODE",
}

// lookPgClient finds a libpq client program, or reports the install remedy.
func lookPgClient(name, missing string) (string, error) {
	path, err := exec.LookPath(name)
	if err != nil {
		return "", errors.New(missing)
	}
	return path, nil
}

// embeddedClientPath is the embedded server's own copy of a libpq client, or ""
// when configured is not the embedded server or its tree is not extracted yet.
// The tree ships psql, pg_dump and pg_restore built with the server, so they are
// exactly its major version and need nothing installed.
func embeddedClientPath(configured, name string) string {
	if !isEmbedded(configured) {
		return ""
	}
	path := filepath.Join(embeddedServer().BinDir, "bin", name)
	if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
		return path
	}
	return ""
}

// pgClientPath is the program a run of name against configured executes: the
// embedded tree's when configured is the embedded server and the tree has it,
// PATH's otherwise. Call it AFTER resolveDSN, which is what extracts the tree.
func pgClientPath(configured, name, missing string) (string, error) {
	if path := embeddedClientPath(configured, name); path != "" {
		return path, nil
	}
	return lookPgClient(name, missing)
}

// precheckPgClient is the cheap look-up that runs BEFORE the DSN is resolved, so
// a client a target needs from PATH is reported in a millisecond rather than
// after a download. An embedded target needs nothing from PATH — resolving it
// extracts a tree that carries every client — so nothing can be missing yet and
// it is never refused here.
func precheckPgClient(configured, name, missing string) error {
	if isEmbedded(configured) {
		return nil
	}
	_, err := lookPgClient(name, missing)
	return err
}

// psqlInvocation resolves psql and the environment it should run in. configured
// is the DSN as the operator wrote it (it selects the wording of target); dsn is
// what resolveDSN returned. The connection reaches psql only through env.
func psqlInvocation(configured, dsn string, args, environ []string) (pgToolInv, error) {
	path, err := pgClientPath(configured, "psql", psqlMissing)
	if err != nil {
		return pgToolInv{}, err
	}
	inv, err := pgToolInvocation("rafikid db psql", path, "psql", configured, dsn, args, environ)
	if err != nil {
		return pgToolInv{}, err
	}
	// This is a psql convenience only: never change pg_dump/pg_restore sessions.
	// Prepend the default so explicit DSN options (including another search_path)
	// still win, without parsing or dropping unrelated/escaped server options.
	options := "-c search_path=" + rafikiSearchPath
	for i, kv := range inv.env {
		if existing, ok := strings.CutPrefix(kv, "PGOPTIONS="); ok {
			inv.env[i] = "PGOPTIONS=" + options + " " + existing
			return inv, nil
		}
	}
	inv.env = append(inv.env, "PGOPTIONS="+options)
	return inv, nil
}

// pgToolBaseEnv excludes both daemon DSN sources and every ambient libpq
// setting. Only an actual client invocation adds back its selected settings.
func pgToolBaseEnv(environ []string) []string {
	env := make([]string, 0, len(environ))
	for _, entry := range environ {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "PG") || paths.IsDaemonDBEnvKey(key) || key == "RAFIKI_TEST_DSN" {
			continue
		}
		env = append(env, entry)
	}
	return env
}

var errPGToolHostAddrMismatch = errors.New("hostaddr requires host and hostaddr to name the same single IP address; use host=<ip> hostaddr=<ip>, or omit hostaddr to connect by host name")

// validatePGToolHostAddr checks the client target without resolving DNS: pgx
// dials host, while libpq dials hostaddr when it is set.
func validatePGToolHostAddr(kw map[string]string) error {
	if kw["hostaddr"] == "" {
		return nil
	}
	if kw["host"] == "" {
		return errors.New("hostaddr without host is not supported; set host as well (host=<ip> hostaddr=<ip> with the same IP address)")
	}
	host, err := netip.ParseAddr(kw["host"])
	addr, addrErr := netip.ParseAddr(kw["hostaddr"])
	if err != nil || addrErr != nil || host.Zone() != "" || host != addr {
		return errPGToolHostAddrMismatch
	}
	return nil
}

// pgToolProbeConfig parses the same resolved DSN that supplies the client's
// environment, including its selected credentials. pgx has no parse option to
// skip PG* defaults. Only the one-shot backup and restore commands use this
// helper; it restores the process environment before connecting or starting a
// client. Daemon connections use their own parser and precedence.
func pgToolProbeConfig(dsn string) (*pgx.ConnConfig, error) {
	kw, err := parseConninfo(dsn)
	if err != nil {
		return nil, err
	}
	if err := validatePGToolHostAddr(kw); err != nil {
		return nil, err
	}
	for _, entry := range os.Environ() {
		key, value, _ := strings.Cut(entry, "=")
		if !strings.HasPrefix(key, "PG") {
			continue
		}
		if err := os.Unsetenv(key); err != nil {
			return nil, fmt.Errorf("clearing PostgreSQL environment: %w", err)
		}
		defer func() { _ = os.Setenv(key, value) }()
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, databaseConfigError(err)
	}
	if kw["hostaddr"] != "" {
		// The parsers can disagree on repeated URL parameters. Check the
		// actual pgx targets, including any TLS fallback.
		port := kw["port"]
		if port == "" {
			port = "5432"
		}
		clientPort, err := strconv.ParseUint(port, 10, 16)
		if err != nil || cfg.Port != uint16(clientPort) {
			return nil, errors.New("hostaddr requires the same port for the connection check and client; specify one port")
		}
		if cfg.Host != kw["host"] {
			return nil, errPGToolHostAddrMismatch
		}
		for _, fallback := range cfg.Fallbacks {
			if fallback.Host != cfg.Host || fallback.Port != cfg.Port {
				return nil, errPGToolHostAddrMismatch
			}
		}
	}
	// pgx treats hostaddr as a server startup parameter, not a dial option.
	delete(cfg.RuntimeParams, "hostaddr")
	return cfg, nil
}

// pgToolInvocation builds the argv, environment and target line for one libpq
// client (psql, pg_dump, ...). prefix is how the command names itself in
// messages; name is argv[0] and the word a refusal tells the operator to run
// instead. The DSN reaches the program through env ONLY — argv carries the
// arguments the caller wrote and nothing they did not.
func pgToolInvocation(prefix, path, name, configured, dsn string, args, environ []string) (pgToolInv, error) {
	return pgToolInvocationWithProbe(prefix, path, name, configured, dsn, nil, args, environ)
}

// pgToolInvocationWithProbe lets logical backup and restore reuse the probe's
// endpoint defaults and password in the client's private environment when
// the DSN does not select a host or address.
func pgToolInvocationWithProbe(prefix, path, name, configured, dsn string, probe *pgx.ConnConfig, args, environ []string) (pgToolInv, error) {
	kw, err := parseConninfo(dsn)
	if err != nil {
		return pgToolInv{}, fmt.Errorf("%s: %w", prefix, err)
	}
	if probe != nil && kw["host"] == "" && kw["hostaddr"] == "" {
		kw["host"] = probe.Host
		kw["port"] = strconv.Itoa(int(probe.Port))
		// Supplying the default socket explicitly can change libpq's .pgpass
		// match. Reuse the probe password only for this implicit endpoint.
		if kw["password"] == "" && probe.Password != "" {
			kw["password"] = probe.Password
		}
	}

	// Every inherited PG* variable is dropped first: an exported PGHOST from the
	// operator's shell would otherwise be what the client dials, and the DSN's own
	// values are appended after, so each mapped keyword wins.
	env := pgToolBaseEnv(environ)
	keys := make([]string, 0, len(kw))
	for k := range kw {
		keys = append(keys, k)
	}
	sort.Strings(keys) // stable env order, so a test can compare it
	for i, k := range keys {
		// pgx pool settings are not libpq parameters and mean nothing to a libpq
		// client; a DSN carrying them is still usable, so they are skipped, not
		// refused.
		if strings.HasPrefix(k, "pool_") || k == "sslpassword" {
			continue
		}
		envName, ok := pgEnv[k]
		if !ok {
			// A name libpq knows is worth printing: "service" or "passfile" tells
			// the operator exactly what this command cannot do. A name it does NOT
			// know is never printed — a password that an unquoted space or a `?`
			// split leaves its tail sitting where a key would be, and the tail can
			// even arrive through a URL's query string (postgres://u:1234?abc@h/db).
			if libpqKeywords[k] {
				return pgToolInv{}, fmt.Errorf("%s: cannot pass DSN parameter %q; run %s directly", prefix, k, name)
			}
			return pgToolInv{}, fmt.Errorf("%s: cannot pass the DSN parameter at position %d of %d; run %s directly",
				prefix, i+1, len(keys), name)
		}
		env = append(env, envName+"="+kw[k])
	}

	if err := checkPGToolTLSPassword(kw["sslpassword"]); err != nil {
		return pgToolInv{}, fmt.Errorf("%s: %w", prefix, err)
	}

	argv := make([]string, 0, len(args)+1)
	argv = append(argv, name)
	argv = append(argv, args...)

	return pgToolInv{path: path, argv: argv, env: env, target: pgToolTarget(prefix, configured, kw), sslPassword: kw["sslpassword"]}, nil
}

var errPGTLSRequiresLinux = errors.New("passing a PostgreSQL TLS key passphrase to a libpq client requires Linux; use an unencrypted client key without sslpassword or PGSSLPASSWORD, or run this rafikid command on Linux")

// Reject only a passphrase carried by the resolved DSN. Leave other parser
// and invocation errors at their normal positions in backup and restore.
func precheckPGToolTLS(prefix, dsn string) error {
	if runtime.GOOS == "linux" {
		return nil
	}
	if kw, err := parseConninfo(dsn); err == nil && kw["sslpassword"] != "" {
		return fmt.Errorf("%s: %w", prefix, errPGTLSRequiresLinux)
	}
	return nil
}

func checkPGToolTLSPassword(pw string) error {
	if pw == "" {
		return nil
	}
	if runtime.GOOS != "linux" {
		return errPGTLSRequiresLinux
	}
	// libpq reads a 1024-byte line buffer and strips trailing ASCII whitespace.
	if strings.ContainsAny(pw, "\x00\r\n") || strings.TrimRight(pw, " \t\v\f") != pw || len("sslpassword=")+len(pw)+1 >= 1023 {
		return errors.New("TLS key passphrase cannot be represented in a libpq service file")
	}
	return nil
}

// attachPGToolEnv passes an anonymous service descriptor only to this client.
// libpq reopens the procfs path for each connection, starting at offset zero.
func (inv pgToolInv) attachPGToolEnv(cmd *exec.Cmd) (func(), error) {
	cmd.Env = inv.env
	if inv.sslPassword == "" {
		return func() {}, nil
	}
	if err := checkPGToolTLSPassword(inv.sslPassword); err != nil {
		return nil, err
	}
	f, err := openPGTLSService(inv.sslPassword)
	if err != nil {
		return nil, err
	}
	fd := strconv.Itoa(3 + len(cmd.ExtraFiles))
	cmd.ExtraFiles = append(cmd.ExtraFiles, f)
	cmd.Env = append(cmd.Env[:len(cmd.Env):len(cmd.Env)], "PGSERVICE=rafiki", "PGSERVICEFILE=/proc/self/fd/"+fd)
	return func() { _ = f.Close() }, nil
}

// ExtraFiles hands the anonymous descriptor to psql without making it
// inheritable in the parent. Both processes stay in the foreground group:
// the terminal sends Ctrl-C directly to psql so it can cancel its query.
func runPsqlWithTLSPassword(ctx context.Context, inv pgToolInv) error {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	cmd := exec.CommandContext(ctx, inv.path, inv.argv[1:]...)
	cleanup, err := inv.attachPGToolEnv(cmd)
	if err != nil {
		return err
	}
	defer cleanup()
	fmt.Fprintln(os.Stderr, inv.target)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	cleanup() // Only psql needs the descriptor from here.
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	for {
		select {
		case err := <-done:
			return err
		case sig := <-signals:
			if sig != os.Interrupt {
				_ = cmd.Process.Signal(sig)
			}
		}
	}
}

// pgToolTarget is the one line printed before exec, so the operator knows which
// database the client is about to reach. The password is never part of it.
func pgToolTarget(prefix, configured string, kw map[string]string) string {
	if configured == embeddedDSN {
		return prefix + ": embedded database at " + kw["host"]
	}
	out := prefix + ":"
	for _, k := range []string{"host", "port", "dbname", "user"} {
		if v, ok := kw[k]; ok {
			out += " " + k + "=" + v
		}
	}
	return out
}

// libpqKeywords is libpq's own parameter vocabulary: every name a connection
// string may carry, whether or not pgEnv can express it in the environment. It
// is what lets an error say "service is unsupported" instead of "some parameter
// is unsupported".
//
// What it buys is BOUNDED, not secret: the only DSN text this command can ever
// echo is one of these names or a byte offset. It is not a secrecy guarantee —
// a password whose fragment happens to BE a libpq parameter name
// (`password=my service=1`) is still printed. Tokens outside the vocabulary are
// never printed, which is why the vocabulary is kept small: growing it grows
// what can be echoed.
var libpqKeywords = map[string]bool{
	"application_name":          true,
	"channel_binding":           true,
	"client_encoding":           true,
	"connect_timeout":           true,
	"dbname":                    true,
	"fallback_application_name": true,
	"gssdelegation":             true,
	"gssencmode":                true,
	"gsslib":                    true,
	"host":                      true,
	"hostaddr":                  true,
	"keepalives":                true,
	"keepalives_count":          true,
	"keepalives_idle":           true,
	"keepalives_interval":       true,
	"krbsrvname":                true,
	"load_balance_hosts":        true,
	"options":                   true,
	"passfile":                  true,
	"password":                  true,
	"port":                      true,
	"replication":               true,
	"require_auth":              true,
	"requirepeer":               true,
	"service":                   true,
	"sslcert":                   true,
	"sslcompression":            true,
	"sslcrl":                    true,
	"sslcrldir":                 true,
	"sslkey":                    true,
	"sslmode":                   true,
	"sslnegotiation":            true,
	"sslpassword":               true,
	"sslrootcert":               true,
	"ssl_max_protocol_version":  true,
	"ssl_min_protocol_version":  true,
	"target_session_attrs":      true,
	"tcp_user_timeout":          true,
	"user":                      true,
}

// conninfoKeyPhrase names a DSN parameter inside a sentence: a libpq keyword by
// name, an unrecognised token by POSITION only. The position is the token's byte
// offset, and it exists because the token may be the tail of a password that an
// unquoted space or a stray quote cut in two. See libpqKeywords for exactly what
// the vocabulary does and does not promise.
func conninfoKeyPhrase(key string, off int) string {
	if libpqKeywords[key] {
		return fmt.Sprintf("the keyword %q", key)
	}
	return fmt.Sprintf("the parameter at offset %d", off)
}

// parseConninfo turns a DSN into libpq keyword/value pairs. Both shapes libpq
// accepts are handled: a postgres:// URL, and the keyword/value string pgx's
// own "embedded" server hands back.
func parseConninfo(dsn string) (map[string]string, error) {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		return parseConninfoURL(dsn)
	}
	return parseConninfoKeywords(dsn)
}

// parseConninfoURL splits a postgres:// URL into keywords. Errors never carry
// the URL: it may hold a password.
func parseConninfoURL(dsn string) (map[string]string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		// url.Parse's own error embeds the whole URL, so it is deliberately not
		// wrapped: the password would go straight to stderr.
		return nil, errors.New("cannot parse the DSN as a postgres URL (the DSN is not echoed: it may hold a password)")
	}
	if strings.Contains(u.Host, ",") {
		return nil, errors.New("multi-host DSNs are not supported")
	}

	kw := make(map[string]string, 8)
	if u.User != nil {
		if user := u.User.Username(); user != "" {
			kw["user"] = user
		}
		if password, ok := u.User.Password(); ok {
			kw["password"] = password
		}
	}
	if host := u.Hostname(); host != "" {
		kw["host"] = host
	}
	if port := u.Port(); port != "" {
		kw["port"] = port
	}
	if dbname := strings.TrimPrefix(u.Path, "/"); dbname != "" {
		kw["dbname"] = dbname
	}
	for k, vs := range u.Query() {
		if len(vs) > 0 {
			kw[k] = vs[len(vs)-1]
		}
	}
	return kw, nil
}

// parseConninfoKeywords parses libpq's keyword/value syntax: whitespace
// separated key=value pairs, a value optionally single-quoted with \' and \\
// escapes.
//
// NO error here repeats the DSN's text. A token that failed to parse can be the
// continuation of a password (`password=my s3cret` makes `s3cret` a bare token,
// and `password='abc'def` leaves `def` after the closing quote), so naming the
// offending fragment would publish part of a secret. The errors locate it by
// byte offset and, when the preceding token is a real libpq parameter name, by
// that name. The vocabulary bounds what can be echoed to a fixed set of
// parameter names, which is what keeps a password out of the message — it is
// not a claim that a name is secret, since a password can contain the word
// "service" itself.
func parseConninfoKeywords(s string) (map[string]string, error) {
	kw := make(map[string]string, 8)
	i := 0
	lastKey := ""
	for {
		for i < len(s) && isConninfoSpace(s[i]) {
			i++
		}
		if i >= len(s) {
			return kw, nil
		}
		start := i
		for i < len(s) && s[i] != '=' && !isConninfoSpace(s[i]) {
			i++
		}
		if i >= len(s) || s[i] != '=' {
			return nil, conninfoTokenError("a key=value pair", start, lastKey)
		}
		key := s[start:i]
		if !validConninfoKey(key) {
			return nil, conninfoTokenError("a keyword", start, lastKey)
		}
		i++ // '='
		val, next, err := parseConninfoValue(s, i, key, start)
		if err != nil {
			return nil, err
		}
		i = next
		kw[key] = val
		lastKey = key
	}
}

// conninfoTokenError reports an unparsable token WITHOUT its text: the offset
// locates it, and — only when the keyword it follows is a real libpq parameter —
// the keyword says what it follows. `validConninfoKey` is a SHAPE check, so the
// preceding token can be a password fragment (`password=my s3cret=1 x` makes
// `s3cret` the preceding "keyword"); gating on libpqKeywords is what keeps that
// text out of the message, and a fragment that happens to be a libpq name is the
// one thing this cannot rule out.
func conninfoTokenError(want string, off int, lastKey string) error {
	msg := fmt.Sprintf("cannot parse DSN: expected %s at offset %d", want, off)
	if libpqKeywords[lastKey] {
		msg += fmt.Sprintf(" (after the keyword %q)", lastKey)
	}
	return errors.New(msg)
}

// parseConninfoValue reads one value starting at i, returning it and the index
// just past it. A value may be quoted; the quote is the only thing that lets it
// hold whitespace, and \' and \\ are its escapes. keyOff is where the key token
// started, which is all an unrecognised key may be located by.
func parseConninfoValue(s string, i int, key string, keyOff int) (string, int, error) {
	var b strings.Builder
	if i < len(s) && s[i] == '\'' {
		i++
		for {
			if i >= len(s) {
				return "", 0, fmt.Errorf("cannot parse DSN: unterminated quoted value for %s",
					conninfoKeyPhrase(key, keyOff))
			}
			switch s[i] {
			case '\\':
				if i+1 >= len(s) {
					return "", 0, fmt.Errorf("cannot parse DSN: unterminated quoted value for %s",
						conninfoKeyPhrase(key, keyOff))
				}
				b.WriteByte(s[i+1])
				i += 2
			case '\'':
				i++
				if i < len(s) && !isConninfoSpace(s[i]) {
					// Neither the character nor an unrecognised key is named: after
					// `password='abc'` the character is the first byte of the
					// password's continuation.
					return "", 0, fmt.Errorf("cannot parse DSN: unexpected character after the quoted value of %s",
						conninfoKeyPhrase(key, keyOff))
				}
				return b.String(), i, nil
			default:
				b.WriteByte(s[i])
				i++
			}
		}
	}
	for i < len(s) && !isConninfoSpace(s[i]) {
		if s[i] == '\\' && i+1 < len(s) {
			b.WriteByte(s[i+1])
			i += 2
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String(), i, nil
}

// validConninfoKey reports whether key is shaped like a libpq parameter name.
func validConninfoKey(key string) bool {
	if key == "" {
		return false
	}
	for i, r := range key {
		switch {
		case r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z'):
		case r >= '0' && r <= '9':
			if i == 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// isConninfoSpace is libpq's separator set.
func isConninfoSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}
