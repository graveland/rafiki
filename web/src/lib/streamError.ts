import { Code, ConnectError } from '@connectrpc/connect'

/**
 * A stream error a client must not retry: the session is gone (a gate refusal)
 * or the upstream wants a credential (Unauthenticated). authState owns the
 * response, so the stream stops instead of hammering a wall. The gate header is
 * checked first: a refused session is not a daemon Unauthenticated.
 */
export function isTerminalStreamError(error: unknown): boolean {
  if (!(error instanceof ConnectError)) {
    return false
  }
  if (error.metadata.get('rafiki-web-gate') === 'refused') {
    return true
  }
  return error.code === Code.Unauthenticated
}
