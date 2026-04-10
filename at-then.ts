type JetstreamOperation = "create" | "update" | "delete"

type JetstreamCommit<TRecord> = {
  readonly rev: string
  readonly operation: JetstreamOperation
  readonly collection: string
  readonly rkey: string
  readonly cid?: string
  readonly record?: TRecord
}

export type JetstreamCommitEvent<TRecord = unknown> = {
  readonly did: string
  readonly time_us: number
  readonly kind: "commit"
  readonly commit: JetstreamCommit<TRecord>
}

export type AtThenFilter = {
  readonly wantedCollections?: ReadonlyArray<string>
  readonly wantedDids?: ReadonlyArray<string>
  readonly cursor?: number
  readonly compress?: boolean
}

export type AtThenTimeout = {
  readonly ms: number
  readonly reason?: unknown
}

export type AtThenOptions<TRecord = unknown> = {
  readonly endpoint?: string | URL
  readonly filter?: AtThenFilter
  readonly match?: (
    event: Readonly<JetstreamCommitEvent<TRecord>>
  ) => boolean | Promise<boolean>
  readonly signal?: AbortSignal
  readonly timeout?: number | AtThenTimeout
}

export class AtThenTimeoutError extends Error {
  readonly ms: number

  constructor(ms: number) {
    super(`timed out after ${ms}ms waiting for a matching record`)
    this.name = "AtThenTimeoutError"
    this.ms = ms
  }
}

type TimeoutConfig = {
  readonly ms: number
  readonly reason: unknown
}

type WebSocketLike = {
  addEventListener: (
    type: "open" | "message" | "close" | "error",
    listener: (event: unknown) => void
  ) => void
  removeEventListener: (
    type: "open" | "message" | "close" | "error",
    listener: (event: unknown) => void
  ) => void
  close: (code?: number, reason?: string) => void
}

type WebSocketCtor = new (url: string) => WebSocketLike

/**
 * Wait for one matching Jetstream commit event, then close the stream.
 */
export async function atThen<TRecord = unknown>(
  options: Readonly<AtThenOptions<TRecord>> = {}
): Promise<JetstreamCommitEvent<TRecord>> {
  const endpoint = buildSubscribeUrl(options.endpoint, options.filter)
  const match = options.match ?? (() => true)

  const cancellation = new AbortController()
  const releaseExternalAbort = wireExternalAbort(options.signal, cancellation)
  const timeoutConfig = parseTimeout(options.timeout)
  const releaseTimeout = wireTimeout(timeoutConfig, cancellation)

  if (cancellation.signal.aborted) {
    releaseTimeout()
    releaseExternalAbort()
    throw normalizeRejectionReason(cancellation.signal.reason)
  }

  const WebSocketImpl = getWebSocketCtor()

  return await new Promise<JetstreamCommitEvent<TRecord>>((resolve, reject) => {
    const socket = new WebSocketImpl(endpoint.toString())
    const queue: Array<JetstreamCommitEvent<TRecord>> = []
    let settled = false
    let processing = false

    function settleResolve(event: JetstreamCommitEvent<TRecord>): void {
      if (settled) return
      settled = true
      cleanup()
      resolve(event)
    }

    function settleReject(reason: unknown): void {
      if (settled) return
      settled = true
      cleanup()
      reject(normalizeRejectionReason(reason))
    }

    function closeSocket(): void {
      socket.close(1000, "at-then complete")
    }

    function cleanup(): void {
      releaseTimeout()
      releaseExternalAbort()
      cancellation.signal.removeEventListener("abort", onAbort)
      socket.removeEventListener("message", onMessage)
      socket.removeEventListener("close", onClose)
      socket.removeEventListener("error", onError)
      closeSocket()
    }

    async function processQueue(): Promise<void> {
      if (processing || settled) return
      processing = true

      try {
        while (queue.length > 0 && !settled) {
          const event = queue.shift()
          if (event === undefined) break

          let matched: boolean
          try {
            matched = await match(event)
          } catch (error) {
            settleReject(error)
            return
          }

          if (matched) {
            settleResolve(event)
            return
          }
        }
      } finally {
        processing = false
        if (!settled && queue.length > 0) {
          void processQueue()
        }
      }
    }

    function onAbort(): void {
      settleReject(cancellation.signal.reason)
    }

    function onClose(event: unknown): void {
      if (settled) return
      if (cancellation.signal.aborted) {
        settleReject(cancellation.signal.reason)
        return
      }

      const closeEvent = asObject(event)
      const code = typeof closeEvent.code === "number" ? closeEvent.code : null
      const reason = typeof closeEvent.reason === "string" ? closeEvent.reason : ""
      const detail = code === null
        ? "jetstream socket closed before a match was found"
        : `jetstream socket closed before a match was found (code ${code}${reason ? `, reason: ${reason}` : ""})`

      settleReject(new Error(detail))
    }

    function onError(event: unknown): void {
      if (settled) return
      const errorEvent = asObject(event)
      settleReject(errorEvent.error ?? new Error("jetstream socket error"))
    }

    function onMessage(event: unknown): void {
      if (settled) return

      const messageEvent = asObject(event)
      const data = messageEvent.data

      void decodeMessageData(data)
        .then((parsed) => {
          if (settled || parsed === null) return
          const candidate = toCommitEvent<TRecord>(parsed)
          if (candidate === null) return
          queue.push(candidate)
          void processQueue()
        })
        .catch((error) => {
          settleReject(error)
        })
    }

    socket.addEventListener("message", onMessage)
    socket.addEventListener("close", onClose)
    socket.addEventListener("error", onError)

    if (cancellation.signal.aborted) {
      settleReject(cancellation.signal.reason)
      return
    }

    cancellation.signal.addEventListener("abort", onAbort, { once: true })
  })
}

function parseTimeout(timeout: number | AtThenTimeout | undefined): TimeoutConfig | null {
  if (timeout === undefined || timeout === null) return null

  if (typeof timeout === "number") {
    assertValidTimeoutMs(timeout)
    return {
      ms: timeout,
      reason: new AtThenTimeoutError(timeout),
    }
  }

  assertValidTimeoutMs(timeout.ms)
  return {
    ms: timeout.ms,
    reason: timeout.reason ?? new AtThenTimeoutError(timeout.ms),
  }
}

function assertValidTimeoutMs(ms: number): void {
  if (!Number.isFinite(ms) || ms < 0) {
    throw new TypeError(`timeout must be a non-negative finite number, got: ${String(ms)}`)
  }
}

function wireTimeout(
  timeoutConfig: TimeoutConfig | null,
  cancellation: AbortController
): () => void {
  if (timeoutConfig === null) return () => {}

  const handle = setTimeout(() => {
    cancellation.abort(timeoutConfig.reason)
  }, timeoutConfig.ms)

  return () => {
    clearTimeout(handle)
  }
}

function wireExternalAbort(
  signal: AbortSignal | undefined,
  cancellation: AbortController
): () => void {
  if (signal === undefined) return () => {}

  if (signal.aborted) {
    cancellation.abort(signal.reason)
    return () => {}
  }

  const onAbort = (): void => {
    cancellation.abort(signal.reason)
  }

  signal.addEventListener("abort", onAbort, { once: true })
  return () => {
    signal.removeEventListener("abort", onAbort)
  }
}

function buildSubscribeUrl(
  endpoint: string | URL | undefined,
  filter: AtThenFilter | undefined
): URL {
  const url = normalizeEndpoint(endpoint)

  if (url.pathname === "/" || url.pathname === "") {
    url.pathname = "/subscribe"
  }

  appendRepeatedParam(url, "wantedCollections", filter?.wantedCollections)
  appendRepeatedParam(url, "wantedDids", filter?.wantedDids)

  if (filter?.cursor !== undefined) {
    if (!Number.isFinite(filter.cursor) || filter.cursor < 0) {
      throw new TypeError(`cursor must be a non-negative finite number, got: ${String(filter.cursor)}`)
    }
    url.searchParams.set("cursor", String(Math.floor(filter.cursor)))
  }

  if (filter?.compress === true) {
    url.searchParams.set("compress", "true")
  }

  return url
}

function normalizeEndpoint(endpoint: string | URL | undefined): URL {
  if (endpoint === undefined) {
    return new URL("wss://jetstream2.us-east.bsky.network/subscribe")
  }

  if (endpoint instanceof URL) {
    return new URL(endpoint.toString())
  }

  return new URL(endpoint)
}

function appendRepeatedParam(
  url: URL,
  key: string,
  values: ReadonlyArray<string> | undefined
): void {
  if (values === undefined) return

  for (const value of values) {
    if (typeof value !== "string" || value.length === 0) continue
    url.searchParams.append(key, value)
  }
}

function toCommitEvent<TRecord>(value: unknown): JetstreamCommitEvent<TRecord> | null {
  const root = asObject(value)
  if (root.kind !== "commit") return null
  if (typeof root.did !== "string") return null
  if (typeof root.time_us !== "number") return null

  const commitRoot = asObject(root.commit)
  if (typeof commitRoot.rev !== "string") return null
  if (typeof commitRoot.collection !== "string") return null
  if (typeof commitRoot.rkey !== "string") return null
  if (!isOperation(commitRoot.operation)) return null
  if (!("record" in commitRoot) || commitRoot.record === undefined) return null

  const result: JetstreamCommitEvent<TRecord> = {
    did: root.did,
    time_us: root.time_us,
    kind: "commit",
    commit: {
      rev: commitRoot.rev,
      operation: commitRoot.operation,
      collection: commitRoot.collection,
      rkey: commitRoot.rkey,
      cid: typeof commitRoot.cid === "string" ? commitRoot.cid : undefined,
      record: commitRoot.record as TRecord,
    },
  }

  return result
}

function isOperation(value: unknown): value is JetstreamOperation {
  return value === "create" || value === "update" || value === "delete"
}

function asObject(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null) {
    return {}
  }
  return value as Record<string, unknown>
}

async function decodeMessageData(data: unknown): Promise<unknown | null> {
  if (typeof data === "string") {
    return JSON.parse(data) as unknown
  }

  if (data instanceof ArrayBuffer) {
    const text = new TextDecoder().decode(new Uint8Array(data))
    return JSON.parse(text) as unknown
  }

  if (isUint8Array(data)) {
    const text = new TextDecoder().decode(data)
    return JSON.parse(text) as unknown
  }

  if (isBlob(data)) {
    const text = await data.text()
    return JSON.parse(text) as unknown
  }

  return null
}

function isUint8Array(value: unknown): value is Uint8Array {
  return value instanceof Uint8Array
}

function isBlob(value: unknown): value is Blob {
  return typeof Blob !== "undefined" && value instanceof Blob
}

function getWebSocketCtor(): WebSocketCtor {
  const maybeCtor = (globalThis as { WebSocket?: unknown }).WebSocket
  if (typeof maybeCtor !== "function") {
    throw new Error("global WebSocket is unavailable; provide a runtime with WebSocket support")
  }
  return maybeCtor as WebSocketCtor
}

function normalizeRejectionReason(reason: unknown): unknown {
  if (reason !== undefined) return reason
  return new Error("operation aborted")
}
