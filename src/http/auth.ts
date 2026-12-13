import { createHash, timingSafeEqual } from "node:crypto"
import { PipeError } from "../core/errors.js"
import { fail } from "../runtime/errors.js"

/** Every request must carry `Authorization: Bearer <token>`. Compared in constant time. */
export interface BearerAuth {
  readonly type: "bearer"
  readonly token: string
}

/**
 * Decide for each request yourself: resolve `true` to let it through.
 *
 * Do not consume `request`'s body stream directly, as route handlers read it afterward; call
 * `request.clone()` first if verification must inspect the body.
 */
export interface VerifyAuth {
  readonly verify: (request: Request) => boolean | Promise<boolean>
}

export type PipeAuth = BearerAuth | VerifyAuth

export interface PipeApiAuthOptions {
  readonly auth?: PipeAuth
  /**
   * Serve without authentication. Meant for a local proxy that authenticates in front of the API, or
   * for development. Without this, or `auth`, constructing the API fails.
   */
  readonly allowUnauthenticated?: boolean
}

/** Check a request, rejecting it with a `401` when it is not allowed through. */
export type Authenticator = (request: Request) => Promise<void>

function unauthorized(): never {
  // Worded for every auth scheme, since a `verify` may not look at bearer tokens at all.
  throw fail("unauthorized", "This request carries no valid credentials.", 401)
}

/** Fixed-width stand-in for a secret, so equal-length buffers can be compared in constant time. */
const digest = (value: string): Buffer => createHash("sha256").update(value, "utf8").digest()

/** Bearer comparison that does not reveal the token, or its length, through how long it takes. */
function bearerMatches(header: string | null, token: string): boolean {
  if (header === null) return false
  const [scheme, presented, ...rest] = header.trim().split(/\s+/)
  if (scheme?.toLowerCase() !== "bearer" || presented === undefined || rest.length > 0) return false
  return timingSafeEqual(digest(presented), digest(token))
}

/**
 * Build the authenticator for an API. Fail-closed: with neither `auth` nor an explicit
 * `allowUnauthenticated`, nothing is constructed and the caller is told why.
 */
export function resolveAuth(options: PipeApiAuthOptions): Authenticator {
  const { auth, allowUnauthenticated = false } = options
  if (allowUnauthenticated) {
    if (auth) throw new PipeError("Set either auth or allowUnauthenticated, not both.", { code: "invalid_config" })
    return async () => {}
  }
  if (!auth) {
    throw new PipeError(
      'PipeApi needs auth ({ type: "bearer", token } or { verify(request) }), or an explicit allowUnauthenticated: true.',
      { code: "invalid_config" }
    )
  }
  if (typeof auth === "object" && "verify" in auth) {
    const { verify } = auth
    return async request => {
      let allowed: boolean
      try {
        allowed = await verify(request)
      } catch {
        // A verifier that fails denies the request: it is in no position to vouch for it.
        allowed = false
      }
      if (!allowed) unauthorized()
    }
  }
  if (!auth.token) throw new PipeError("Bearer auth needs a non-empty token.", { code: "invalid_config" })
  return async request => {
    if (!bearerMatches(request.headers.get("authorization"), auth.token)) unauthorized()
  }
}
