# rafiki-demo

Runs a rafiki server that anybody may try, without a language model. App Store
reviewers sign in to one, and it is a way to look at the apps without an API key.

The server is an ordinary `rafikid`. This program is the rest:

| Command | |
|---|---|
| `rafiki-demo provider` | a model provider that answers from a script, on 127.0.0.1:18036 |
| `rafiki-demo files <dir>` | writes the small project that the agents look at |
| `rafiki-demo download <dir>` | puts the three programs of the latest release into `<dir>/<tag>`, after checking the signature |
| `rafiki-demo reset` | removes what visitors left and makes the sample agents again |
| `rafiki-demo check` | plays every scene as a visitor and fails if something did not happen |

A word in a message picks the scene: files, question, result, notify, remember,
explain or fail. Anything else gets the list. The tool calls in the answers are real,
so questions, results, proposals and notifications are too. The scenes are in
`pkg/demo/scene.go`, and `TestDemoServer` plays them against the daemon of the same
tree: when the arguments of a tool change, it fails.

## Setting one up

`providers.toml` of the daemon:

```toml
default_provider = "demo"

[providers.demo]
kind = "anthropic"
base_url = "http://127.0.0.1:18036"

[providers.demo.models.scripted]
id = "scripted"
context_window = 100000
```

Make one user without the admin bit, whose token all visitors get, and enroll one
executor as that user with the name `demo` (`rafiki-demo provider --executor` changes
it):

```
rafiki executor serve --connect-socket <runtime dir>/rafiki/executor.sock \
  --root /srv/demo --mcp-declared-only --no-lsp
```

Then `rafiki-demo reset --token-file <file> --dir /srv/demo`, once a night, and
`rafiki-demo check` with the same flags after each upgrade of the server.

## What a visitor can do to it

The scripted commands never depend on what a visitor writes. But the token allows
every call of a user, and the API can run a shell command on an executor
(`Send` with steps). Treat the executor as open to whoever has the token:

- Run it as a user of its own that can read nothing but the project, without a network
  (`PrivateNetwork=yes` works, because it reaches the daemon over the unix socket), and
  with limits for memory, processes and CPU.
- Start it with `--mcp-declared-only` and without `--launch` and `--proxy`.
- Keep the daemon from making connections of its own: a user can define an MCP server
  with any address. The push relay is the one exception worth making.
- Put no provider key and nothing else of value on the machine's daemon.
