# rafiki Helm chart

Deploys `rafikid`: one replica (`Recreate`), a `migrate` initContainer that owns
the schema, and the control, metrics and optional broadcast Services.

```sh
helm install rafiki ./chart -n rafiki --create-namespace -f my-values.yaml
```

The chart creates no Namespace. A templated one would be deleted, PVC included,
by `helm uninstall`. The embedded database's PVC carries
`helm.sh/resource-policy: keep` for the same reason.

## Required values

| Value | |
|---|---|
| `image.tag` | defaults to the chart's `appVersion`, which is empty until the first tagged image exists. `image.repository` defaults to `ghcr.io/graveland/rafiki`, the Dockerfile's `release` target published per release tag (not the `rafiki-sandbox` image, which has no `rafikid`) |
| `daemonId` | stable and unique per running daemon (`RAFIKI_DAEMON_ID`) |
| `tls.existingSecret` or `tls.certManager.enabled` | TLS is mandatory on the control listener |
| `secrets.existingSecret` or `externalSecrets.enabled` | the daemon's environment |

## Database

- **`postgres.mode=external`** (default): the `RAFIKI_DB` key of the environment
  Secret is a DSN, so any libpq parameter can ride in it. With
  `externalSecrets.enabled`, `externalSecrets.db.dsnTemplate` builds it from a
  username and password in the store. The server needs PostgreSQL 18+, the
  `vector` and `pg_textsearch` extensions (`pg_textsearch` in
  `shared_preload_libraries`) and a superuser for the first migration, since
  both extensions are untrusted. See [deployment](../docs/guide/deployment.md#postgresql).
- **`postgres.mode=embedded`**: `rafikid` runs its own PostgreSQL 18 (with both
  extensions) on a PVC mounted at `/var/lib/rafiki`, which holds the data dir,
  state and cache. The first start downloads the server tree from
  `github.com/graveland/rafiki` releases (sha256-pinned); it is kept on the
  volume, so that happens once. For an air-gapped cluster, pre-stage the tree
  into `<cache>/embedpg/<version>-linux-<arch>` on the volume. Nothing outside
  the pod can connect to it. Back up with `kubectl exec ... -- rafikid db backup`
  (see [install](../docs/guide/install.md#the-embedded-database)).

## Optional pieces

`externalSecrets` (External Secrets Operator), `tls.certManager`, `gateway`
(Gateway API: a TLS-passthrough route for control, an HTTPS route for
broadcast), `serviceMonitor`, `dashboards`, `oidc`, `mcp`, `rafikidToml`.
`providersToml` replaces the daemon's built-in provider defaults, so spell out
every provider in use. `ci/*-values.yaml` are the render-test inputs:

```sh
make check-chart   # from the repo root
```
