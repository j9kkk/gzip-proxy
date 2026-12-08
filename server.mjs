#!/usr/bin/env node
// Zero-dependency local request-body compression proxy for custom
// Anthropic / AsterGate / Codex gateways.
//
// Protocol-aware encoding (matches AsterGate ingress):
//   - POST .../v1/messages, .../v1/messages/count_tokens, .../v1/responses,
//     .../chat/completions and Gemini .../models/<m>:generateContent|streamGenerateContent:
//       auto: dcz (when a dictionary is kept) -> zstd (L3) -> gzip (L3) -> identity.
//             When upstream answers 400/415 and the error reads as an unsupported
//             encoding, resend once with the next encoding and remember the
//             rejection per upstream origin, so later requests start lower.
//       gzip / zstd: that encoding only, falling back to identity the same way.
//   - RFC 9842 `dcz` incremental dictionary compression (opt-in via handshake):
//       on compressible requests in [16 KiB, 48 MiB], advertise `X-Dict-Offer: 1`;
//       only after upstream replies `X-Dict-Kept: :<base64(sha256(body))>:` store
//       the plaintext body in a per-origin bounded LRU (8 entries / 64 MiB / 30m TTL)
//       and send `Content-Encoding: dcz` on matching follow-up turns. On `400` +
//       `X-Dict-Miss: 1`, evict that dictionary and transparently resend full body.
//   - All other routes: zero-buffer streaming passthrough.
import http from 'node:http'
import https from 'node:https'
import zlib from 'node:zlib'
import crypto from 'node:crypto'
import { promisify } from 'node:util'

const gzipAsync = promisify(zlib.gzip)
const zstdAsync = typeof zlib.zstdCompress === 'function' ? promisify(zlib.zstdCompress) : null

const DCZ_MAGIC = Buffer.from([0x5e, 0x2a, 0x4d, 0x18, 0x20, 0x00, 0x00, 0x00])
const DICT_MIN_BYTES = 16 * 1024
const DICT_MAX_BYTES = 48 * 1024 * 1024
const DICT_POOL_MAX_ENTRIES = 8
const DICT_POOL_MAX_BYTES = 64 * 1024 * 1024
const DICT_TTL_MS = 30 * 60 * 1000
const ERR_INSPECT_MAX_BYTES = 64 * 1024

function parseArgs(argv) {
  const out = {}
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === '--upstream' && argv[i + 1]) out.upstream = argv[++i]
    else if (a === '--host' && argv[i + 1]) out.host = argv[++i]
    else if (a === '--port' && argv[i + 1]) out.port = argv[++i]
    else if (a === '--min-bytes' && argv[i + 1]) out.minBytes = argv[++i]
    else if (a === '--gzip-level' && argv[i + 1]) out.gzipLevel = argv[++i]
    else if (a === '--level' && argv[i + 1]) out.gzipLevel = argv[++i]
    else if (a === '--zstd-level' && argv[i + 1]) out.zstdLevel = argv[++i]
    else if (a === '--encoding' && argv[i + 1]) out.encoding = argv[++i]
    else if (a === '--dict' && argv[i + 1]) out.dict = argv[++i]
    else if (a === '--log-interval' && argv[i + 1]) out.logInterval = argv[++i]
    else if (a === '--help' || a === '-h') out.help = true
  }
  return out
}

const cli = parseArgs(process.argv.slice(2))
if (cli.help) {
  console.log(
    [
      'Usage: astergate-gzip-proxy.mjs --upstream <https://gateway> [options]',
      '',
      'Options (or env vars):',
      '  --upstream <url>        Upstream gateway URL (env: GZIP_PROXY_UPSTREAM)',
      '  --host <addr>           Listen host, default 127.0.0.1 (env: GZIP_PROXY_HOST)',
      '  --port <num>            Listen port, default 18091, 0=ephemeral (env: GZIP_PROXY_PORT)',
      '  --encoding <mode>       auto | gzip | zstd | off (default: auto; env: GZIP_PROXY_ENCODING)',
      '                          auto: zstd -> gzip -> identity on 400/415 unsupported encoding,',
      '                          remembered per upstream origin; gzip/zstd fall back to identity',
      '  --dict <mode>           auto | on | off (default: auto; env: GZIP_PROXY_DICT)',
      '                          RFC 9842 dcz incremental dictionary compression (handshake via X-Dict-Kept)',
      '  --min-bytes <num>       Min bytes to compress, default 4096 (env: GZIP_PROXY_MIN_BYTES)',
      '  --gzip-level <1-9>      gzip compression level, default 3 (env: GZIP_PROXY_LEVEL)',
      '  --zstd-level <1-19>     zstd compression level, default 3 (env: GZIP_PROXY_ZSTD_LEVEL)',
      '  --log-interval <ms>     Periodic summary log interval in ms, 0=off (env: GZIP_PROXY_LOG_INTERVAL_MS)',
    ].join('\n'),
  )
  process.exit(0)
}

const rawUpstream = (cli.upstream || process.env.GZIP_PROXY_UPSTREAM || '').trim()
if (!rawUpstream) {
  console.error('Missing upstream URL: pass --upstream <url> or set GZIP_PROXY_UPSTREAM')
  process.exit(2)
}

const UPSTREAM = URL.parse(rawUpstream)
if (!UPSTREAM || !['http:', 'https:'].includes(UPSTREAM.protocol) || UPSTREAM.username || UPSTREAM.password || UPSTREAM.search || UPSTREAM.hash) {
  console.error('Invalid upstream: expected an HTTP(S) base URL without credentials, query, or fragment')
  process.exit(2)
}
const UPSTREAM_PREFIX = UPSTREAM.pathname.replace(/\/+$/, '')
const LISTEN_HOST = cli.host || process.env.GZIP_PROXY_HOST || '127.0.0.1'
const LISTEN_PORT = Number(cli.port ?? process.env.GZIP_PROXY_PORT ?? 18091)
const ENCODING_MODE = (cli.encoding || process.env.GZIP_PROXY_ENCODING || 'auto').trim().toLowerCase()
const RAW_DICT_MODE = (cli.dict || process.env.GZIP_PROXY_DICT || 'auto').trim().toLowerCase()
const DICT_MODE = RAW_DICT_MODE === 'off' || RAW_DICT_MODE === 'false' || RAW_DICT_MODE === '0' ? 'off' : RAW_DICT_MODE === 'on' ? 'on' : 'auto'
const DICT_ENABLED = DICT_MODE !== 'off' && zstdAsync !== null && (ENCODING_MODE === 'auto' || ENCODING_MODE === 'zstd')
const MIN_BYTES = Math.max(0, Number(cli.minBytes ?? process.env.GZIP_PROXY_MIN_BYTES ?? 4096))
const GZIP_LEVEL = Math.min(9, Math.max(1, Number(cli.gzipLevel ?? process.env.GZIP_PROXY_LEVEL ?? 3)))
const ZSTD_LEVEL = Math.min(19, Math.max(1, Number(cli.zstdLevel ?? process.env.GZIP_PROXY_ZSTD_LEVEL ?? 3)))
const MAX_BODY = Math.max(1024 * 1024, Number(process.env.GZIP_PROXY_MAX_BODY ?? 128 * 1024 * 1024))
const LOG_INTERVAL_MS = Math.max(0, Number(cli.logInterval ?? process.env.GZIP_PROXY_LOG_INTERVAL_MS ?? 0))

const HOP = new Set([
  'connection',
  'keep-alive',
  'proxy-connection',
  'transfer-encoding',
  'upgrade',
  'te',
  'trailer',
  'host',
  'content-length',
])

const agent =
  UPSTREAM.protocol === 'https:'
    ? new https.Agent({ keepAlive: true, maxSockets: 64, proxyEnv: process.env })
    : new http.Agent({ keepAlive: true, maxSockets: 64, proxyEnv: process.env })
const transport = UPSTREAM.protocol === 'https:' ? https : http

// Per-origin memory of encodings upstream rejected as unsupported.
const zstdUnsupportedOrigins = new Set()
const gzipUnsupportedOrigins = new Set()
const dczUnsupportedOrigins = new Set()

const stats = {
  requests: 0,
  compressed: 0,
  passthrough: 0,
  bytesIn: 0,
  bytesOut: 0,
  byEncoding: {
    gzip: { compressed: 0, bytesIn: 0, bytesOut: 0 },
    zstd: { compressed: 0, bytesIn: 0, bytesOut: 0 },
    dcz: { compressed: 0, bytesIn: 0, bytesOut: 0 },
  },
  dictKept: 0,
  dictMisses: 0,
  zstdFallbacks: 0,
  gzipFallbacks: 0,
  dczFallbacks: 0,
  identityFallbacks: 0,
  startedAt: new Date().toISOString(),
}

function sha256Info(buf) {
  const digest = crypto.createHash('sha256').update(buf).digest()
  const b64 = digest.toString('base64')
  return { digest, b64, sf: `:${b64}:` }
}

function parseSfBytes(val) {
  const raw = Array.isArray(val) ? val[0] : val
  if (typeof raw !== 'string') return null
  const m = /^\s*:([A-Za-z0-9+/=]+):\s*$/.exec(raw)
  return m ? m[1] : null
}

function strideForLength(len) {
  if (len <= 256 * 1024) return 1024
  if (len <= 2 * 1024 * 1024) return 4096
  if (len <= 16 * 1024 * 1024) return 16384
  return 65536
}

function extractAnchors(buf, stride) {
  const anchors = new Set()
  const len = buf.length
  const searchCap = Math.min(512, stride >> 1)
  for (let pos = 0; pos + 64 <= len; pos += stride) {
    let a = pos
    const limit = Math.min(len - 64, pos + searchCap)
    if (limit > pos) {
      const idxObj = buf.indexOf('{"', pos)
      if (idxObj !== -1 && idxObj <= limit) {
        a = idxObj
      } else {
        const idxNl = buf.indexOf('\\n', pos)
        if (idxNl !== -1 && idxNl <= limit) a = idxNl
      }
    }
    anchors.add(buf.toString('latin1', a, a + 64))
  }
  return anchors
}

function commonPrefixLen(a, b) {
  const minLen = Math.min(a.length, b.length)
  let pos = 0
  while (pos + 4096 <= minLen && a.subarray(pos, pos + 4096).equals(b.subarray(pos, pos + 4096))) {
    pos += 4096
  }
  while (pos + 256 <= minLen && a.subarray(pos, pos + 256).equals(b.subarray(pos, pos + 256))) {
    pos += 256
  }
  return pos
}

function createDictPool() {
  const pools = new Map() // origin -> { entries: Map<b64, entry>, totalBytes: number }

  function pruneOrigin(origin, now = Date.now()) {
    const pool = pools.get(origin)
    if (!pool) return null
    for (const [id, entry] of pool.entries) {
      if (now - entry.storedAt > DICT_TTL_MS) {
        pool.entries.delete(id)
        pool.totalBytes -= entry.size
      }
    }
    if (pool.entries.size === 0) {
      pools.delete(origin)
      return null
    }
    return pool
  }

  function put(origin, body, digest, b64) {
    if (body.length < DICT_MIN_BYTES || body.length > DICT_MAX_BYTES) return
    const now = Date.now()
    let pool = pruneOrigin(origin, now)
    if (!pool) {
      pool = { entries: new Map(), totalBytes: 0 }
      pools.set(origin, pool)
    }
    const existing = pool.entries.get(b64)
    if (existing) {
      pool.entries.delete(b64)
      existing.storedAt = now
      existing.lastUsedAt = now
      pool.entries.set(b64, existing)
      return
    }
    const stride = strideForLength(body.length)
    const entry = {
      id: b64,
      digest,
      body,
      stride,
      anchors: extractAnchors(body, stride),
      size: body.length,
      storedAt: now,
      lastUsedAt: now,
    }
    pool.entries.set(b64, entry)
    pool.totalBytes += entry.size
    while (pool.entries.size > DICT_POOL_MAX_ENTRIES || pool.totalBytes > DICT_POOL_MAX_BYTES) {
      const oldestKey = pool.entries.keys().next().value
      const oldest = pool.entries.get(oldestKey)
      pool.entries.delete(oldestKey)
      pool.totalBytes -= oldest.size
    }
  }

  function pickBest(origin, raw) {
    const now = Date.now()
    const pool = pruneOrigin(origin, now)
    if (!pool || pool.entries.size === 0) return null
    const rawAnchorsByStride = new Map()
    let best = null
    let bestScore = 0
    for (const entry of pool.entries.values()) {
      const prefix = commonPrefixLen(raw, entry.body)
      let rawAnchors = rawAnchorsByStride.get(entry.stride)
      if (!rawAnchors) {
        rawAnchors = extractAnchors(raw, entry.stride)
        rawAnchorsByStride.set(entry.stride, rawAnchors)
      }
      let hits = 0
      for (const a of rawAnchors) {
        if (entry.anchors.has(a)) hits++
      }
      if (prefix < 4096 && hits < 3) continue
      const score = Math.max(prefix, hits * entry.stride)
      if (score > bestScore || (score === bestScore && best && entry.storedAt >= best.storedAt)) {
        bestScore = score
        best = entry
      }
    }
    if (best) {
      best.lastUsedAt = now
      pool.entries.delete(best.id)
      pool.entries.set(best.id, best)
    }
    return best
  }

  function del(origin, b64) {
    const pool = pools.get(origin)
    if (!pool) return
    const entry = pool.entries.get(b64)
    if (!entry) return
    pool.entries.delete(b64)
    pool.totalBytes -= entry.size
    if (pool.entries.size === 0) pools.delete(origin)
  }

  function clearOrigin(origin) {
    pools.delete(origin)
  }

  function summary() {
    const now = Date.now()
    let entries = 0
    let bytes = 0
    for (const origin of Array.from(pools.keys())) {
      const pool = pruneOrigin(origin, now)
      if (pool) {
        entries += pool.entries.size
        bytes += pool.totalBytes
      }
    }
    return { entries, bytes }
  }

  return { put, pickBest, delete: del, clearOrigin, summary }
}

const dictPool = createDictPool()
setInterval(() => {
  dictPool.summary()
}, 5 * 60 * 1000).unref()

function cleanHeaders(headers) {
  const out = {}
  for (const [k, v] of Object.entries(headers)) {
    if (v !== undefined && !HOP.has(k.toLowerCase())) out[k] = v
  }
  return out
}

function parseRequestTarget(target) {
  if (!target.startsWith('/') || target.startsWith('//') || target.includes('\\') || target.includes('#')) return null
  return URL.parse(UPSTREAM.origin + target)
}

function targetUrl(parsed) {
  const dest = new URL(UPSTREAM.origin)
  dest.pathname = `${UPSTREAM_PREFIX}${parsed.pathname}`
  dest.search = parsed.search
  return dest
}

// Routes whose request bodies AsterGate decodes (gzip / zstd / dcz):
// Claude Messages + count_tokens, OpenAI Responses and Chat Completions,
// and native Gemini generateContent / streamGenerateContent RPCs.
function isCompressibleRoute(p) {
  if (p.endsWith('/v1/messages') || p.endsWith('/v1/messages/count_tokens')) return true
  if (p.endsWith('/responses') || p.endsWith('/chat/completions')) return true
  if (/\/v1(beta)?\/models\/[^/]+:(generateContent|streamGenerateContent)$/.test(p)) return true
  return false
}

function selectEncodingPlan(req, urlObj) {
  if (ENCODING_MODE === 'off') return null
  if (req.method !== 'POST') return null
  if (Object.keys(req.headers).some(k => k.toLowerCase() === 'content-encoding')) return null

  const p = urlObj.pathname
  if (!isCompressibleRoute(urlObj.pathname)) return null

  const origin = urlObj.origin
  let chain
  if (ENCODING_MODE === 'gzip') chain = ['gzip']
  else if (ENCODING_MODE === 'zstd') chain = zstdAsync ? ['zstd'] : null
  else chain = zstdAsync ? ['zstd', 'gzip'] : ['gzip']
  if (!chain) return null
  chain = chain.filter(enc => !encodingRejected(origin, enc))
  const canDict = DICT_ENABLED && chain[0] === 'zstd' && !dczUnsupportedOrigins.has(origin)
  return { chain, canDict }
}

function encodingRejected(origin, enc) {
  if (enc === 'zstd') return zstdUnsupportedOrigins.has(origin)
  if (enc === 'gzip') return gzipUnsupportedOrigins.has(origin)
  return false
}

function rememberRejected(origin, enc) {
  if (enc === 'zstd') {
    zstdUnsupportedOrigins.add(origin)
    stats.zstdFallbacks++
  } else if (enc === 'gzip') {
    gzipUnsupportedOrigins.add(origin)
    stats.gzipFallbacks++
  } else if (enc === 'dcz') {
    dczUnsupportedOrigins.add(origin)
    dictPool.clearOrigin(origin)
    stats.dczFallbacks++
  }
}

async function compressBuffer(raw, encoding) {
  if (encoding === 'gzip') {
    return gzipAsync(raw, { level: GZIP_LEVEL })
  }
  if (encoding === 'zstd' && zstdAsync) {
    return zstdAsync(raw, {
      params: { [zlib.constants.ZSTD_c_compressionLevel]: ZSTD_LEVEL },
    })
  }
  return null
}

async function compressDcz(raw, dictEntry) {
  if (!zstdAsync) return null
  const windowLog = Math.min(27, Math.max(23, Math.ceil(Math.log2(Math.max(1, dictEntry.body.length * 1.25)))))
  const hashLog = Math.min(24, Math.max(17, Math.ceil(Math.log2(Math.max(1, dictEntry.body.length)))))
  const payload = await zstdAsync(raw, {
    dictionary: dictEntry.body,
    params: {
      [zlib.constants.ZSTD_c_compressionLevel]: ZSTD_LEVEL,
      [zlib.constants.ZSTD_c_windowLog]: windowLog,
      [zlib.constants.ZSTD_c_hashLog]: hashLog,
      [zlib.constants.ZSTD_c_checksumFlag]: 1,
    },
  })
  return Buffer.concat([DCZ_MAGIC, dictEntry.digest, payload])
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let size = 0
    let tooLarge = false
    req.on('data', chunk => {
      if (tooLarge) return
      size += chunk.length
      if (size > MAX_BODY) {
        // Leave the socket open so the 413 can still be written; the caller
        // destroys the request once the response is flushed.
        tooLarge = true
        chunks.length = 0
        const err = new Error('body too large')
        err.code = 'BODY_TOO_LARGE'
        reject(err)
        return
      }
      chunks.push(chunk)
    })
    req.on('end', () => resolve(Buffer.concat(chunks)))
    req.on('error', reject)
    // A client that disconnects mid-body never emits 'end'; settle instead of leaking.
    req.on('close', () => {
      if (!req.complete) reject(new Error('client closed before body was complete'))
    })
  })
}

function readBoundedResponse(upRes, maxBytes = ERR_INSPECT_MAX_BYTES) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let size = 0
    let done = false
    const onData = chunk => {
      chunks.push(chunk)
      size += chunk.length
      if (size > maxBytes) {
        done = true
        upRes.pause()
        upRes.off('data', onData)
        upRes.off('end', onEnd)
        upRes.off('error', onErr)
        resolve({ overflow: true, chunks })
      }
    }
    const onEnd = () => {
      if (done) return
      done = true
      resolve({ overflow: false, buf: Buffer.concat(chunks) })
    }
    const onErr = err => {
      if (done) return
      done = true
      reject(err)
    }
    upRes.on('data', onData)
    upRes.on('end', onEnd)
    upRes.on('error', onErr)
  })
}

function decodeErrorText(buf, headers) {
  let plain = buf
  const ce = String(headers['content-encoding'] || '').toLowerCase()
  if (ce === 'gzip') {
    try {
      plain = zlib.gunzipSync(buf)
    } catch {
      plain = buf
    }
  } else if (ce === 'zstd' && typeof zlib.zstdDecompressSync === 'function') {
    try {
      plain = zlib.zstdDecompressSync(buf)
    } catch {
      plain = buf
    }
  }
  return plain.toString('utf8')
}

// Classifies a 400/415 as an encoding rejection.
//   'explicit'  - the response names the Content-Encoding (or advertises
//                 Accept-Encoding per RFC 7694): safe to latch per origin.
//   'ambiguous' - a 415 with an empty or generic body (nginx and similar
//                 gateways): retry this one request as identity, never latch.
//   null        - an ordinary API error: pass it back untouched.
// A bare encoding name (e.g. "zstd" inside a validation message) or a media
// type complaint alone is never explicit evidence.
function classifyRejection(status, text, sentEnc, headers = {}) {
  if (status !== 400 && status !== 415) return null
  const s = (text || '').toLowerCase()
  const negative = /\b(unsupported|unknown|unrecognized|not\s+supported|not\s+implemented|cannot\s+decode)\b/.test(s)
  const encodingWord = /\bcontent[-_ ]?encoding\b|\b(encoding|compression|compressed)\b/.test(s)
  if (/\bcontent[-_ ]?encoding\b/.test(s)) return 'explicit'
  if (negative && encodingWord) return 'explicit'
  if (status !== 415) return null
  if (headers['accept-encoding'] !== undefined) return 'explicit'
  const name = sentEnc ? new RegExp(`\\b${sentEnc}\\b`).test(s) : false
  if (negative && name) return 'explicit'
  return 'ambiguous'
}

function sendOnce(dest, method, headers, wire, clientRes) {
  return new Promise((resolve, reject) => {
    let settled = false
    const onClientClose = () => {
      if (!clientRes.writableFinished) upReq.destroy()
    }
    const upReq = transport.request(dest, { method, agent, headers }, upRes => {
      if (settled) return
      settled = true
      clientRes.off('close', onClientClose)
      resolve(upRes)
    })
    clientRes.on('close', onClientClose)
    upReq.on('error', err => {
      clientRes.off('close', onClientClose)
      if (!settled) {
        settled = true
        reject(err)
      }
    })
    upReq.end(wire)
  })
}

function pipeBack(res, upRes, buffered) {
  res.writeHead(upRes.statusCode || 502, cleanHeaders(upRes.headers))
  if (buffered) {
    if (!buffered.overflow) {
      return res.end(buffered.buf)
    }
    for (const c of buffered.chunks) res.write(c)
    upRes.pipe(res)
    upRes.resume()
    res.on('close', () => {
      if (!res.writableFinished) upRes.destroy()
    })
    return
  }
  upRes.pipe(res)
  res.on('close', () => {
    if (!res.writableFinished) upRes.destroy()
  })
}

function recordStats(enc, rawLen, wireLen) {
  if (!enc) {
    stats.passthrough++
    return
  }
  stats.compressed++
  stats.bytesIn += rawLen
  stats.bytesOut += wireLen
  const bucket = stats.byEncoding[enc]
  if (bucket) {
    bucket.compressed++
    bucket.bytesIn += rawLen
    bucket.bytesOut += wireLen
  }
}

function maybeKeepDict(origin, upRes, raw, bodyHash) {
  if (!bodyHash) return
  const keptB64 = parseSfBytes(upRes.headers['x-dict-kept'])
  if (keptB64 && keptB64 === bodyHash.b64) {
    dictPool.put(origin, raw, bodyHash.digest, bodyHash.b64)
    stats.dictKept++
  }
}

function buildWireHeaders(baseHeaders, enc, wireLen, opts = {}) {
  const h = { ...baseHeaders }
  for (const k of Object.keys(h)) {
    const lk = k.toLowerCase()
    if (
      lk === 'content-encoding' ||
      lk === 'available-dictionary' ||
      lk === 'x-dict-body-digest' ||
      lk === 'x-dict-offer' ||
      lk === 'content-length'
    ) {
      delete h[k]
    }
  }
  if (enc) h['content-encoding'] = enc
  if (enc === 'dcz' && opts.dictId && opts.bodySf) {
    h['available-dictionary'] = `:${opts.dictId}:`
    h['x-dict-body-digest'] = opts.bodySf
  }
  if (opts.offerDict) {
    h['x-dict-offer'] = '1'
  }
  h['content-length'] = String(wireLen)
  return h
}

// True when the response is a 400/415 that reads as "this Content-Encoding is
// not supported". Returns the buffered body so a non-encoding error can still
// be piped back to the client unchanged.
async function inspectRejection(upRes, sentEnc) {
  if (upRes.statusCode !== 400 && upRes.statusCode !== 415) return { rejected: false, buffered: null }
  const buffered = await readBoundedResponse(upRes)
  if (buffered.overflow) return { rejected: false, buffered }
  const verdict = classifyRejection(upRes.statusCode, decodeErrorText(buffered.buf, upRes.headers), sentEnc, upRes.headers)
  return { rejected: verdict !== null, ambiguous: verdict === 'ambiguous', buffered }
}

async function encodeFor(raw, enc, cache) {
  if (cache.has(enc)) return cache.get(enc)
  let out = null
  try {
    const comp = await compressBuffer(raw, enc)
    if (comp && comp.length < raw.length) out = comp
  } catch {
    out = null
  }
  cache.set(enc, out)
  return out
}

// Sends one request body down the encoding chain. Each encoding is tried at
// most once per request, so a request makes at most chain.length + 2 upstream
// attempts (dcz, its X-Dict-Miss resend, then one per remaining encoding).
async function forwardCompressed(req, res, dest, baseHeaders, plan, raw) {
  const origin = dest.origin
  if (raw.length < MIN_BYTES || plan.chain.length === 0) {
    const upRes = await sendOnce(dest, req.method, buildWireHeaders(baseHeaders, null, raw.length), raw, res)
    recordStats(null, raw.length, raw.length)
    pipeBack(res, upRes)
    return
  }

  const cache = new Map()
  let offerDict = plan.canDict && raw.length >= DICT_MIN_BYTES && raw.length <= DICT_MAX_BYTES
  const bodyHash = offerDict ? sha256Info(raw) : null
  let fellBack = false
  // Set by an ambiguous 415: retry once as identity and latch nothing.
  let skipToIdentity = false

  if (offerDict) {
    const picked = dictPool.pickBest(origin, raw)
    let dczFrame = null
    if (picked) {
      try {
        const frame = await compressDcz(raw, picked)
        if (frame && frame.length < raw.length) {
          if (frame.length < raw.length * 0.15) dczFrame = frame
          else {
            const z = await encodeFor(raw, 'zstd', cache)
            if (!z || frame.length < z.length) dczFrame = frame
          }
        }
      } catch {
        dczFrame = null
      }
    }
    if (dczFrame) {
      const h = buildWireHeaders(baseHeaders, 'dcz', dczFrame.length, { dictId: picked.id, bodySf: bodyHash.sf, offerDict: true })
      const upRes = await sendOnce(dest, req.method, h, dczFrame, res)
      if (upRes.statusCode === 400 && String(upRes.headers['x-dict-miss'] || '').trim() === '1') {
        upRes.resume()
        dictPool.delete(origin, picked.id)
        stats.dictMisses++
        if (res.destroyed) return
      } else {
        const { rejected, ambiguous, buffered } = await inspectRejection(upRes, 'dcz')
        if (!rejected) {
          recordStats('dcz', raw.length, dczFrame.length)
          maybeKeepDict(origin, upRes, raw, bodyHash)
          if (!res.destroyed) pipeBack(res, upRes, buffered)
          return
        }
        if (ambiguous) skipToIdentity = true
        else rememberRejected(origin, 'dcz')
        offerDict = false
        fellBack = true
        if (res.destroyed) return
      }
    }
  }

  for (const enc of skipToIdentity ? [] : plan.chain) {
    if (encodingRejected(origin, enc)) continue
    const wire = await encodeFor(raw, enc, cache)
    if (!wire) break // not smaller than plaintext: send identity, nothing to reject
    const h = buildWireHeaders(baseHeaders, enc, wire.length, { offerDict })
    const upRes = await sendOnce(dest, req.method, h, wire, res)
    const { rejected, ambiguous, buffered } = await inspectRejection(upRes, enc)
    if (!rejected) {
      recordStats(enc, raw.length, wire.length)
      if (offerDict) maybeKeepDict(origin, upRes, raw, bodyHash)
      if (!res.destroyed) pipeBack(res, upRes, buffered)
      return
    }
    if (ambiguous) {
      fellBack = true
      if (res.destroyed) return
      break
    }
    rememberRejected(origin, enc)
    // A dictionary is only worth offering alongside zstd.
    offerDict = false
    fellBack = true
    if (res.destroyed) return
  }

  if (fellBack) stats.identityFallbacks++
  const upRes = await sendOnce(dest, req.method, buildWireHeaders(baseHeaders, null, raw.length), raw, res)
  recordStats(null, raw.length, raw.length)
  pipeBack(res, upRes)
}

const server = http.createServer(async (req, res) => {
  const parsed = parseRequestTarget(req.url || '/')
  if (!parsed) return res.writeHead(400).end('Invalid request target\n')

  if (req.method === 'GET' && parsed.pathname === '/_gzip/health') {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' })
    return res.end('ok\n')
  }

  if (req.method === 'GET' && parsed.pathname === '/_gzip/stats') {
    const addr = server.address()
    const dczBucket = stats.byEncoding.dcz
    const dczSavedBytes = Math.max(0, dczBucket.bytesIn - dczBucket.bytesOut)
    const dczSavedPct = dczBucket.bytesIn > 0 ? Number(((dczSavedBytes / dczBucket.bytesIn) * 100).toFixed(2)) : 0
    const pool = dictPool.summary()
    const payload = {
      ok: true,
      mode: 'gzip-proxy',
      encodingMode: ENCODING_MODE,
      dictMode: DICT_MODE,
      dictEnabled: DICT_ENABLED,
      zstdSupported: zstdAsync !== null,
      latchedGzip: zstdUnsupportedOrigins.has(UPSTREAM.origin) && !gzipUnsupportedOrigins.has(UPSTREAM.origin),
      latchedIdentity: gzipUnsupportedOrigins.has(UPSTREAM.origin) || (ENCODING_MODE === 'zstd' && zstdUnsupportedOrigins.has(UPSTREAM.origin)),
      dczRejected: dczUnsupportedOrigins.has(UPSTREAM.origin),
      gzipLevel: GZIP_LEVEL,
      zstdLevel: ZSTD_LEVEL,
      upstream: UPSTREAM.origin + UPSTREAM_PREFIX,
      port: typeof addr === 'object' && addr ? addr.port : LISTEN_PORT,
      requests: stats.requests,
      compressed: stats.compressed,
      passthrough: stats.passthrough,
      bytesIn: stats.bytesIn,
      bytesOut: stats.bytesOut,
      savedBytes: Math.max(0, stats.bytesIn - stats.bytesOut),
      byEncoding: stats.byEncoding,
      dcz: {
        compressed: dczBucket.compressed,
        bytesIn: dczBucket.bytesIn,
        bytesOut: dczBucket.bytesOut,
        savedBytes: dczSavedBytes,
        savedPct: dczSavedPct,
        kept: stats.dictKept,
        misses: stats.dictMisses,
        cacheEntries: pool.entries,
        cacheBytes: pool.bytes,
      },
      zstdFallbacks: stats.zstdFallbacks,
      gzipFallbacks: stats.gzipFallbacks,
      dczFallbacks: stats.dczFallbacks,
      identityFallbacks: stats.identityFallbacks,
      startedAt: stats.startedAt,
    }
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' })
    return res.end(JSON.stringify(payload))
  }

  stats.requests++
  const dest = targetUrl(parsed)
  const baseHeaders = cleanHeaders(req.headers)
  baseHeaders.host = dest.host

  const plan = selectEncodingPlan(req, dest)
  if (plan) {
    let raw
    try {
      raw = await readBody(req)
    } catch (err) {
      if (res.destroyed || err.code !== 'BODY_TOO_LARGE') return
      if (!res.headersSent) res.writeHead(413, { 'content-type': 'application/json', connection: 'close' })
      return res.end(
        JSON.stringify({
          type: 'error',
          error: { type: 'invalid_request_error', message: 'gzip-proxy: request body too large' },
        }),
        () => req.destroy(),
      )
    }

    try {
      await forwardCompressed(req, res, dest, baseHeaders, plan, raw)
    } catch (err) {
      if (res.destroyed) return
      if (!res.headersSent) res.writeHead(502, { 'content-type': 'application/json' })
      res.end(
        JSON.stringify({
          type: 'error',
          error: { type: 'api_error', message: `gzip-proxy upstream error: ${err.code || err.message}` },
        }),
      )
    }
    return
  }

  // Non-compressed routes: zero-buffer streaming passthrough.
  stats.passthrough++
  if (req.headers['content-length'] !== undefined) {
    baseHeaders['content-length'] = req.headers['content-length']
  }
  const upReq = transport.request(dest, { method: req.method, agent, headers: baseHeaders }, upRes => {
    res.writeHead(upRes.statusCode || 502, cleanHeaders(upRes.headers))
    upRes.pipe(res)
    res.on('close', () => {
      if (!res.writableFinished) upRes.destroy()
    })
  })
  upReq.on('error', err => {
    if (!res.headersSent) res.writeHead(502, { 'content-type': 'application/json' })
    res.end(
      JSON.stringify({
        type: 'error',
        error: { type: 'api_error', message: `gzip-proxy upstream error: ${err.code || err.message}` },
      }),
    )
  })
  res.on('close', () => {
    if (!res.writableFinished) upReq.destroy()
  })
  req.pipe(upReq)
})

if (LOG_INTERVAL_MS > 0) {
  setInterval(() => {
    if (stats.compressed === 0) return
    const inMB = (stats.bytesIn / 1048576).toFixed(2)
    const outMB = (stats.bytesOut / 1048576).toFixed(2)
    const pct = stats.bytesIn > 0 ? ((1 - stats.bytesOut / stats.bytesIn) * 100).toFixed(1) : '0.0'
    const dcz = stats.byEncoding.dcz
    const dczPct = dcz.bytesIn > 0 ? ((1 - dcz.bytesOut / dcz.bytesIn) * 100).toFixed(1) : '0.0'
    console.error(
      `[gzip-proxy] ${stats.compressed} compressed (dcz=${dcz.compressed}${dcz.compressed ? ` -${dczPct}%` : ''}, zstd=${stats.byEncoding.zstd.compressed}, gzip=${stats.byEncoding.gzip.compressed}, miss=${stats.dictMisses}): ${inMB}MB -> ${outMB}MB (-${pct}%)`,
    )
  }, LOG_INTERVAL_MS).unref()
}

const shutdown = () => {
  server.close(() => process.exit(0))
  setTimeout(() => process.exit(0), 500).unref()
}
process.on('SIGTERM', shutdown)
process.on('SIGINT', shutdown)

server.listen(LISTEN_PORT, LISTEN_HOST, () => {
  const addr = server.address()
  const port = typeof addr === 'object' && addr ? addr.port : LISTEN_PORT
  process.stdout.write(`READY ${port}\n`)
})