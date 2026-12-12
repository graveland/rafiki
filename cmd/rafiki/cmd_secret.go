// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"golang.org/x/term"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/table"
)

// The secret verbs are the client for the daemon's write-only secret surface:
// a definition can be listed, created, edited and deleted, and a sealed value
// can be PUT, but no verb here reads a value back, because no RPC returns one.
// Values leave the daemon only toward an executor at exec time.
//
// Every verb resolves its endpoint through newConnectEndpoint, like every other
// Connect-backed command, so a profile decides which daemon a definition lands
// on.

// secretSetLiterals are the words a secret set understands beside a definition
// name: all (every definition, including ones created later) and none (the
// empty set). They are offered by completion, never validated here.
var secretSetLiterals = []string{secrets.LiteralPattern, "none"}

// secretDefsClient is the slice of the Connect client these verbs use. Narrow
// on purpose: it is what makes the flag handling and the stdin path testable
// against a fake, with no daemon and no dial.
type secretDefsClient interface {
	ListSecretDefinitions(context.Context, *connect.Request[rafikiv1.ListSecretDefinitionsRequest]) (*connect.Response[rafikiv1.ListSecretDefinitionsResponse], error)
	PutSecretDefinition(context.Context, *connect.Request[rafikiv1.PutSecretDefinitionRequest]) (*connect.Response[rafikiv1.PutSecretDefinitionResponse], error)
	DeleteSecretDefinition(context.Context, *connect.Request[rafikiv1.DeleteSecretDefinitionRequest]) (*connect.Response[rafikiv1.DeleteSecretDefinitionResponse], error)
	PutSecretValue(context.Context, *connect.Request[rafikiv1.PutSecretValueRequest]) (*connect.Response[rafikiv1.PutSecretValueResponse], error)
}

func newSecretCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "secret",
		Short: "Manage named agent secrets: definitions, fields and sealed values",
		Long: `Manage the secret definitions an agent may use. A definition names where a
value comes from and which environment variable it is exposed as; it never
carries the value itself, and no rafiki verb reads a value back.

  rafiki secret ls
  rafiki secret put github --field token=GH_TOKEN --description "PAT for brentg/* repos"
  rafiki secret put staging-db --source vault --path database/creds/staging-readonly \
      --field username=PGUSER --field password=PGPASSWORD --no-scrub username
  printf %s "$TOKEN" | rafiki secret set github token
  rafiki secret rm github

A field maps the SOURCE's key to an environment variable name: key=ENV. An
omitted fields list on a vault definition exposes every key the response
returns under SECRET_<NAME>_<KEY>. --no-scrub marks a field whose value is not
secret (a username, a host): it is left out of the scrub set and is exempt from
the minimum-length rule.

These verbs need a USER credential: a child's own credential cannot read or
write its owner's definitions. A local profile with no token can list and edit
nothing either; use a profile whose token belongs to you.

The value is never an argument. 'rafiki secret set' reads it from stdin, so it
does not land in shell history or in 'ps' output, and on a terminal it prompts
without echo.

A definition is a name an agent passes to a tool, so names and descriptions
reach the model (through secret_list and through error messages): they are not
secret.`,
		RunE: func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	cmd.AddCommand(newSecretListCmd(), newSecretPutCmd(), newSecretSetCmd(), newSecretRmCmd(), newSecretImportCmd())
	return cmd
}

func newSecretListCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List your secret definitions (names, sources, fields; never values)",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			resp, err := ep.control().ListSecretDefinitions(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
			if err != nil {
				return err
			}
			mode, useColor, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			return emitSecretList(cmd.OutOrStdout(), resp.Msg.GetRows(), mode, useColor)
		},
	}
	return cmd
}

// emitSecretList writes list's output in the resolved mode: the canonical
// protojson of each row for -j/-J, a table otherwise.
//
// VALUES SET names the field KEYS that hold a sealed value. It is the only
// fact about values this plane has: no handler returns one, so there is
// nothing here to leak.
func emitSecretList(w io.Writer, rows []*rafikiv1.SecretDefinition, mode outputMode, useColor bool) error {
	if mode == outputJSON || mode == outputJSONL {
		return emitProtoRows(w, rows, mode)
	}
	tb := table.New(w, table.Options{Color: useColor})
	tb.Header(dimHeader(useColor, "NAME", "SOURCE", "FIELDS", "VALUES SET", "DESCRIPTION")...)
	for _, r := range rows {
		tb.Row(r.GetName(), r.GetSource(), secretFieldsCell(r), secretValuesCell(r), defaultDash(r.GetDescription()))
	}
	return tb.Render()
}

// secretFieldsCell renders a definition's field mapping as key=ENV, with a
// no-scrub field marked: such a field is deliberately NOT treated as secret,
// which is the one thing about the mapping an operator must be able to see.
func secretFieldsCell(def *rafikiv1.SecretDefinition) string {
	fields := def.GetFields()
	if len(fields) == 0 {
		if def.GetAllFields() {
			return "(all fields)"
		}
		return "-"
	}
	parts := make([]string, 0, len(fields)+1)
	for _, f := range fields {
		cell := f.GetKey() + "=" + f.GetEnv()
		if f.GetNoScrub() {
			cell += "(!scrub)"
		}
		parts = append(parts, cell)
	}
	// A vault definition can declare a mapping AND expose every other key the
	// response returns; the table says both rather than hiding one behind the
	// other.
	if def.GetAllFields() {
		parts = append(parts, "(all fields)")
	}
	return strings.Join(parts, ", ")
}

// secretValuesCell lists the field keys that carry a sealed value, sorted so
// the table is stable across calls.
func secretValuesCell(def *rafikiv1.SecretDefinition) string {
	keys := append([]string(nil), def.GetHasValue()...)
	if len(keys) == 0 {
		return "-"
	}
	sort.Strings(keys)
	return strings.Join(keys, ", ")
}

// secretImportClient is the slice of the Connect client the import verb uses.
// Narrow on purpose, like secretDefsClient: the table and the JSON pass-through
// stay testable against a fake, with no daemon and no dial.
type secretImportClient interface {
	ImportSecretDefinitions(context.Context, *connect.Request[rafikiv1.ImportSecretDefinitionsRequest]) (*connect.Response[rafikiv1.ImportSecretDefinitionsResponse], error)
}

func newSecretImportCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "import",
		Short: "Create definitions from an external secret source",
		RunE:  func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	cmd.AddCommand(newSecretImportVaultCmd())
	return cmd
}

func newSecretImportVaultCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "vault [prefix]",
		Short: "Create (or with --update, refresh) vault definitions from Vault KV v2 entries",
		Long: `Create one vault definition for every key one level under a Vault KV v2
path, so a Vault tree an operator already has becomes agent-visible secrets
without typing each one.

  rafiki secret import vault secret/data/team/creds
  rafiki secret import vault                  # your own and the shared roots
  rafiki secret import vault --update         # also re-sync every vault definition
                                              # (run it after rotating a value)

prefix is the path a KV v2 READ takes: <mount>/data/<path>. The listing uses the
mount's metadata endpoint, so the daemon needs list and read on the path. With
no prefix the daemon searches <mount>/data/<you>/ and <mount>/data/shared/
(its vault.kv_mount, default "rafiki"); a root that does not exist is skipped
quietly.

A definition is named after the key. Its description comes from the entry's
custom_metadata.description, and its fields from custom_metadata.rafiki, a JSON
string naming which keys to expose and under which environment variable:

  {"fields":{"username":"OMADA_USER","password":"OMADA_PASSWORD"},"no_scrub":["username"]}

no_scrub lists keys whose value is not secret; every other key is scrubbed. An
entry with no "rafiki" metadata exposes all its fields (every string key becomes
SECRET_<NAME>_<KEY>). Metadata that does not parse or validate skips that one
entry with the reason; it never falls back to exposing everything. A key that
names a folder is skipped because the import is one level deep; a key that is
not a valid definition name is skipped with the reason.

Without --update a name you already have is reported as existing and left
untouched, so a re-run is safe. With --update an existing definition is
rewritten from its entry's metadata, but only for what the metadata states: a
definition whose entry has no description keeps its description, and one with no
"rafiki" value keeps its field mapping. An unchanged definition is reported as
existing and not rewritten. With --update and no prefix, every other vault
definition you have is re-read from its own path too; one whose entry is gone or
unreadable is reported as missing and never deleted.

This needs a user credential, like the other secret verbs, and the daemon must
have Vault configured.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			update, err := cmd.Flags().GetBool("update")
			if err != nil {
				return err
			}
			prefix := ""
			if len(args) == 1 {
				prefix = args[0]
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			resp, err := importSecretDefinitions(cmdCtx(cmd), ep.control(), prefix, update)
			if err != nil {
				return err
			}
			mode, useColor, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			return emitSecretImport(cmd.OutOrStdout(), resp, mode, useColor)
		},
	}
	cmd.Flags().Bool("update", false,
		"rewrite existing definitions from their entry's metadata (with no prefix, every vault definition you have)")
	return cmd
}

// importSecretDefinitions sends one import. Split from the cobra wiring so a
// test drives the request without an endpoint, the same shape secretSet uses.
func importSecretDefinitions(
	ctx context.Context, c secretImportClient, prefix string, update bool,
) (*rafikiv1.ImportSecretDefinitionsResponse, error) {
	resp, err := c.ImportSecretDefinitions(ctx,
		connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{Prefix: prefix, Update: update}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// emitSecretImport writes an import's outcome: the canonical protojson of the
// response for -j/-J, a STATUS/NAME/REASON table otherwise. Every listed key
// appears exactly once, so the table is a complete account of the run.
func emitSecretImport(w io.Writer, res *rafikiv1.ImportSecretDefinitionsResponse, mode outputMode, useColor bool) error {
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(w, res, mode)
	}
	tb := table.New(w, table.Options{Color: useColor})
	tb.Header(dimHeader(useColor, "STATUS", "NAME", "REASON")...)
	for _, name := range res.GetCreated() {
		tb.Row("created", name, "-")
	}
	for _, name := range res.GetUpdated() {
		tb.Row("updated", name, "-")
	}
	for _, name := range res.GetExisting() {
		tb.Row("existing", name, "-")
	}
	for _, skipped := range res.GetSkipped() {
		tb.Row("skipped", skipped.GetKey(), skipped.GetReason())
	}
	for _, missing := range res.GetMissing() {
		tb.Row("missing", missing.GetKey(), missing.GetReason())
	}
	return tb.Render()
}

func newSecretPutCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "put <name>",
		Short: "Create or update a secret definition",
		Long: `Create or update a secret definition. A put MERGES over the stored
definition: flags you omit keep their stored value, so editing a description
does not wipe the field mapping and adding a field does not reset a vault path.
An explicit --field list replaces the whole mapping.

The value itself is set separately, with 'rafiki secret set': a rafiki
definition's values are sealed in the daemon and no verb reads one back.

Names and descriptions are shown to agents (secret_list and error messages);
they are not secret.`,
		Args: cobra.ExactArgs(1),
		RunE: runSecretPut,
	}
	cmd.Flags().StringArray("field", nil,
		"source key to env mapping, key=ENV (repeatable or comma-separated); a field list replaces the stored mapping")
	cmd.Flags().StringArray("no-scrub", nil,
		"field key whose value is not secret, such as a username (repeatable or comma-separated)")
	cmd.Flags().String("description", "", "what this secret is for (shown to agents; not secret)")
	cmd.Flags().String("source", "",
		"where values come from: rafiki (sealed in the daemon) or vault (default: keep the stored source, else rafiki)")
	cmd.Flags().String("path", "", "vault only: the Vault path values are read from")
	cmd.Flags().Int64("kv-version", 0, "vault only: pin a KV v2 version (0 = latest)")
	cmd.Flags().Bool("all-fields", false,
		"vault only: expose every key the response returns, as SECRET_<NAME>_<KEY>")
	cmd.ValidArgsFunction = completeSecretNames
	return cmd
}

func runSecretPut(cmd *cobra.Command, args []string) error {
	opts, err := secretPutOptionsFromFlags(cmd, args[0])
	if err != nil {
		return err
	}
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return err
	}
	return secretPut(cmd, ep.control(), opts)
}

// secretPut merges over the stored definition and sends it. Split from the
// endpoint resolution so the merge, the note's ordering and the request are
// testable against a fake client.
func secretPut(cmd *cobra.Command, c secretDefsClient, opts secretPutOptions) error {
	existing, err := findSecretDefinition(cmdCtx(cmd), c, opts.name)
	if err != nil {
		return err
	}
	def, err := secretPutDefinition(existing, opts)
	if err != nil {
		return err
	}
	if opts.descriptionSet {
		// Printed BEFORE the request goes out: the caller is entering text an
		// agent will read, and finding that out afterwards is too late.
		fmt.Fprintln(cmd.ErrOrStderr(),
			"note: names and descriptions are shown to agents (secret_list and error messages); they are not secret.")
	}
	resp, err := c.PutSecretDefinition(cmdCtx(cmd),
		connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{Definition: def}))
	if err != nil {
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "saved secret %q as version %d\n", opts.name, resp.Msg.GetDefinition().GetVersion())
	return nil
}

// findSecretDefinition returns the stored definition with this name, or nil
// when there is none. There is no get RPC on this plane (a definition is small
// and an owner has few of them), so the list is the lookup.
func findSecretDefinition(ctx context.Context, c secretDefsClient, name string) (*rafikiv1.SecretDefinition, error) {
	resp, err := c.ListSecretDefinitions(ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
	if err != nil {
		return nil, err
	}
	for _, row := range resp.Msg.GetRows() {
		if row.GetName() == name {
			return row, nil
		}
	}
	return nil, nil
}

// secretPutOptions is one `secret put` as the caller wrote it. Each *Set field
// is "the flag was given", not "the value is non-zero": on a put, an omitted
// flag keeps the stored value, and an explicit --path "" clears one.
type secretPutOptions struct {
	name           string
	fields         []secrets.Field
	fieldsSet      bool
	noScrub        []string
	description    string
	descriptionSet bool
	source         string
	sourceSet      bool
	path           string
	pathSet        bool
	kvVersion      int64
	kvVersionSet   bool
	allFields      bool
	allFieldsSet   bool
}

func secretPutOptionsFromFlags(cmd *cobra.Command, name string) (secretPutOptions, error) {
	o := secretPutOptions{name: name}
	fieldSpecs, _ := cmd.Flags().GetStringArray("field")
	noScrub, _ := cmd.Flags().GetStringArray("no-scrub")
	fields, err := parseSecretFields(fieldSpecs)
	if err != nil {
		return o, err
	}
	o.fields, o.fieldsSet = fields, cmd.Flags().Changed("field")
	o.noScrub = splitList(noScrub)
	if cmd.Flags().Changed("no-scrub") && len(o.noScrub) == 0 {
		return o, errors.New("--no-scrub needs a field key")
	}

	o.description, _ = cmd.Flags().GetString("description")
	o.descriptionSet = cmd.Flags().Changed("description")
	o.source, _ = cmd.Flags().GetString("source")
	o.sourceSet = cmd.Flags().Changed("source")
	if o.sourceSet && o.source != string(secrets.SourceRafiki) && o.source != string(secrets.SourceVault) {
		return o, fmt.Errorf("--source must be %q or %q (got %q)",
			secrets.SourceRafiki, secrets.SourceVault, o.source)
	}
	o.path, _ = cmd.Flags().GetString("path")
	o.pathSet = cmd.Flags().Changed("path")
	o.kvVersion, _ = cmd.Flags().GetInt64("kv-version")
	o.kvVersionSet = cmd.Flags().Changed("kv-version")
	o.allFields, _ = cmd.Flags().GetBool("all-fields")
	o.allFieldsSet = cmd.Flags().Changed("all-fields")
	return o, nil
}

// splitList flattens repeated and comma-separated flag values into one list.
func splitList(values []string) []string {
	var out []string
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
		}
	}
	return out
}

// parseSecretFields reads --field's key=ENV specs into the domain mapping. It
// validates the env name here so a typo fails before the dial, with the same
// rule the daemon applies.
func parseSecretFields(specs []string) ([]secrets.Field, error) {
	var out []secrets.Field
	seen := make(map[string]bool, len(specs))
	for _, spec := range splitList(specs) {
		key, env, ok := strings.Cut(spec, "=")
		key, env = strings.TrimSpace(key), strings.TrimSpace(env)
		if !ok || key == "" || env == "" {
			return nil, fmt.Errorf("--field %q: want key=ENV (the source's key, then the environment variable name)", spec)
		}
		if seen[key] {
			return nil, fmt.Errorf("--field: key %q is listed twice", key)
		}
		seen[key] = true
		if err := secrets.ValidEnvName(env); err != nil {
			return nil, fmt.Errorf("--field %q: %w", spec, err)
		}
		out = append(out, secrets.Field{Key: key, Env: env, Scrub: true})
	}
	return out, nil
}

// secretPutDefinition merges the flags over the stored definition and
// validates the result with the same rules the daemon applies.
//
// Merging rather than replacing is what makes a one-field edit possible: the
// wire message carries the WHOLE definition, so sending only what the caller
// typed would clear everything else. Switching the source to rafiki drops the
// vault-only fields for the same reason a caller should not have to remember
// that a path is meaningless there.
func secretPutDefinition(existing *rafikiv1.SecretDefinition, o secretPutOptions) (*rafikiv1.SecretDefinition, error) {
	def := &rafikiv1.SecretDefinition{Name: o.name}
	if existing != nil {
		def.Description = existing.GetDescription()
		def.Source = existing.GetSource()
		def.Path = existing.GetPath()
		def.KvVersion = existing.GetKvVersion()
		def.AllFields = existing.GetAllFields()
		def.Fields = append([]*rafikiv1.SecretField(nil), existing.GetFields()...)
	}
	if def.GetSource() == "" {
		def.Source = string(secrets.SourceRafiki)
	}

	if o.descriptionSet {
		def.Description = o.description
	}
	if o.sourceSet {
		def.Source = o.source
		if o.source == string(secrets.SourceRafiki) {
			if !o.pathSet {
				def.Path = ""
			}
			if !o.kvVersionSet {
				def.KvVersion = 0
			}
			if !o.allFieldsSet {
				def.AllFields = false
			}
		}
	}
	if o.pathSet {
		def.Path = o.path
	}
	if o.kvVersionSet {
		def.KvVersion = o.kvVersion
	}
	if o.allFieldsSet {
		def.AllFields = o.allFields
	}

	fields := def.GetFields()
	if o.fieldsSet {
		fields = fieldsFromDomain(o.fields)
	}
	fields, err := applyNoScrub(fields, o.noScrub)
	if err != nil {
		return nil, err
	}
	def.Fields = fields

	cleaned, err := secrets.CleanDescription(def.GetDescription())
	if err != nil {
		return nil, err
	}
	def.Description = cleaned

	domain := secrets.Definition{
		Name:        def.GetName(),
		Description: cleaned,
		Source:      secrets.SourceKind(def.GetSource()),
		Path:        def.GetPath(),
		KVVersion:   def.GetKvVersion(),
		AllFields:   def.GetAllFields(),
	}
	for _, f := range fields {
		domain.Fields = append(domain.Fields, secrets.Field{Key: f.GetKey(), Env: f.GetEnv(), Scrub: !f.GetNoScrub()})
	}
	if err := domain.Validate(); err != nil {
		return nil, err
	}
	return def, nil
}

// applyNoScrub marks the named keys as non-secret. A key the mapping does not
// declare is refused rather than ignored: it is a typo that would otherwise
// leave the value being scrubbed as though it were secret.
func applyNoScrub(fields []*rafikiv1.SecretField, keys []string) ([]*rafikiv1.SecretField, error) {
	if len(keys) == 0 {
		return fields, nil
	}
	known := make(map[string]bool, len(fields))
	for _, f := range fields {
		known[f.GetKey()] = true
	}
	for _, key := range keys {
		if !known[key] {
			return nil, fmt.Errorf("--no-scrub %q: the definition has no field %q", key, key)
		}
	}
	out := make([]*rafikiv1.SecretField, 0, len(fields))
	for _, f := range fields {
		marked := f.GetNoScrub()
		for _, key := range keys {
			if f.GetKey() == key {
				marked = true
			}
		}
		out = append(out, &rafikiv1.SecretField{Key: f.GetKey(), Env: f.GetEnv(), NoScrub: marked})
	}
	return out, nil
}

// fieldsFromDomain converts the flag-parsed mapping onto the wire.
func fieldsFromDomain(fields []secrets.Field) []*rafikiv1.SecretField {
	out := make([]*rafikiv1.SecretField, 0, len(fields))
	for _, f := range fields {
		out = append(out, &rafikiv1.SecretField{Key: f.Key, Env: f.Env, NoScrub: !f.Scrub})
	}
	return out
}

func newSecretSetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "set <name> <field>",
		Short: "Seal one field's value, read from stdin (never from an argument)",
		Long: `Seal one field's value. The value is read from STDIN and is deliberately not
accepted as a flag or argument, so it never lands in shell history or in the
process list. On a terminal you are prompted without echo.

  printf %s "$GH_TOKEN" | rafiki secret set github token

One trailing newline is stripped (an echo or heredoc adds one); use printf %s
to pass a value with none. A rafiki definition is required: a vault
definition's values come from Vault, so it takes no sealed value.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			version, err := secretSet(cmd, ep.control(), args[0], args[1])
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "set %s on %q (version %d)\n", args[1], args[0], version)
			return nil
		},
	}
	cmd.ValidArgsFunction = completeSecretSetArgs
	return cmd
}

// secretSet reads the value and sends it. Split from the cobra wiring so a
// test can drive the real read path against a fake client: the value must come
// from the reader, and nothing about it may reach the argv.
func secretSet(cmd *cobra.Command, c secretDefsClient, name, field string) (int64, error) {
	value, err := readSecretValue(cmd.InOrStdin(), isStdinTTY(), cmd.ErrOrStderr())
	if err != nil {
		return 0, err
	}
	resp, err := c.PutSecretValue(cmdCtx(cmd), connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name:  name,
		Field: field,
		Value: value,
	}))
	if err != nil {
		return 0, err
	}
	return resp.Msg.GetVersion(), nil
}

// readSecretValue reads one value from stdin: all of it on a pipe, one line
// with no echo on a terminal.
//
// The value is read rather than taken as a flag because an argument is visible
// in the shell history and in `ps` to every user on the machine. One trailing
// newline is stripped on the pipe path, because `echo` and heredocs add one and
// a trailing newline in an environment variable is almost always an accident.
func readSecretValue(r io.Reader, tty bool, prompt io.Writer) ([]byte, error) {
	var value []byte
	if tty {
		if f, ok := r.(*os.File); ok {
			fmt.Fprint(prompt, "secret value (not echoed): ")
			read, err := term.ReadPassword(int(f.Fd()))
			fmt.Fprintln(prompt)
			if err != nil {
				return nil, err
			}
			value = read
		}
	}
	if value == nil {
		read, err := io.ReadAll(r)
		if err != nil {
			return nil, err
		}
		value = bytes.TrimSuffix(read, []byte("\n"))
		value = bytes.TrimSuffix(value, []byte("\r"))
	}
	if len(value) == 0 {
		return nil, errors.New("no value on stdin: pipe one in, e.g. printf %s \"$TOKEN\" | rafiki secret set <name> <field>")
	}
	return value, nil
}

func newSecretRmCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "rm <name>",
		Aliases: []string{"remove", "delete"},
		Short:   "Delete a secret definition and every sealed value under it",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			_, err = ep.control().DeleteSecretDefinition(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{Name: args[0]}))
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "deleted secret %q\n", args[0])
			return nil
		},
	}
	cmd.ValidArgsFunction = completeSecretNames
	return cmd
}

// completeSecretNames completes a definition name. It never exits, never
// prints, and cannot block past completionDeadline: every failure degrades to
// "no candidates" by design.
func completeSecretNames(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	return secretNameCompletions(cmd, toComplete), cobra.ShellCompDirectiveNoFileComp
}

// completeSecretSetArgs completes `secret set <name> <field>`: names first,
// then the chosen definition's field keys.
func completeSecretSetArgs(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	switch len(args) {
	case 0:
		return secretNameCompletions(cmd, toComplete), cobra.ShellCompDirectiveNoFileComp
	case 1:
		ep, err := newConnectEndpoint(cmd)
		if err != nil {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		ctx, cancel := context.WithTimeout(cmdCtx(cmd), completionDeadline)
		defer cancel()
		resp, err := ep.control().ListSecretDefinitions(ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
		if err != nil {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		var keys []string
		for _, row := range resp.Msg.GetRows() {
			if row.GetName() != args[0] {
				continue
			}
			for _, f := range row.GetFields() {
				if strings.HasPrefix(f.GetKey(), toComplete) {
					keys = append(keys, f.GetKey())
				}
			}
		}
		return keys, cobra.ShellCompDirectiveNoFileComp
	default:
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
}

// secretNameCompletions lists the caller's definition names with the given
// prefix, degrading to nothing on any failure.
func secretNameCompletions(cmd *cobra.Command, toComplete string) []string {
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(cmdCtx(cmd), completionDeadline)
	defer cancel()
	resp, err := ep.control().ListSecretDefinitions(ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(resp.Msg.GetRows()))
	for _, row := range resp.Msg.GetRows() {
		if strings.HasPrefix(row.GetName(), toComplete) {
			out = append(out, row.GetName())
		}
	}
	return out
}

// profileSecretSet reads a profile's `secrets` key with the shared parser. It
// exists so the create path and the profile manifest cannot read the key
// differently.
func profileSecretSet(p profile.Resolved) ([]string, error) {
	set, err := profile.ParseSecretSet(p.Secrets)
	if err != nil {
		return nil, fmt.Errorf("profile %q secrets: %w", p.Name, err)
	}
	return set, nil
}
