import test from 'node:test'
import assert from 'node:assert/strict'
import http from 'node:http'
import zlib from 'node:zlib'
import crypto from 'node:crypto'
import path from 'node:path'
import { spawn } from 'node:child_process'
import { fileURLToPath } from 'node:url'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const PROXY_BIN = path.resolve(__dirname, '../server.mjs')

const DCZ_MAGIC = Buffer.from([0x5e, 0x2a, 0x4d, 0x18, 0x20, 0x00, 0x00, 0x00])

function sha256B64(buf) {
  return crypto.createHash('sha256').update(buf).digest('base64')
}

function parseSf(val) {
  const m = /^\s*:([A-Za-z0-9+/=]+):\s*$/.exec(String(val || ''))
  return m ? m[1] : null
}

function makeConversation(turnCount, extraMsg = '') {
  const messages = []
  for (let i = 0; i < turnCount; i++) {
    messages.push({
      role: i % 2 === 0 ? 'user' : 'assistant',
      content:
        `Turn #${i}: reviewing gateway ingress framing, dictionary LRU eviction, and streaming SSE backpressure. ` +
        `func handler_${i}(ctx context.Context) error { return dispatch(ctx, ${i * 13}) }\n` +
        'payload-block-'.repeat(12) +
        `end-${i}`,
    })
  }
  if (extraMsg) {
    messages.push({ role: 'user', content: extraMsg })
  }
  return Buffer.from(
    JSON.stringify({
      model: 'claude-sonnet-4-5',
      max_tokens: 1024,
      system: 'You are an expert engineer working on HTTP compression proxies.',
      messages,
    }),
  )
}

test('preserves the configured upstream prefix and streams SSE before upstream ends', { timeout: 5000 }, async t => {
  let received
  let release = () => {}
  const upstream = http.createServer((req, res) => {
    received = { url: req.url, auth: req.headers.authorization, encoding: req.headers['content-encoding'] }
    req.resume()
    req.on('end', () => {
      res.writeHead(200, { 'content-type': 'text/event-stream' })
      res.write('data: first\n\n')
      release = () => res.end('data: last\n\n')
    })
  })
  await new Promise(resolve => upstream.listen(0, '127.0.0.1', resolve))
  t.after(() => { upstream.closeAllConnections(); upstream.close() })
  const proxy = await startProxy(`http://127.0.0.1:${upstream.address().port}/gateway`)
  t.after(proxy.stop)
  const res = await fetch(`${proxy.url}/v1/messages?beta=true`, {
    method: 'POST', headers: { authorization: 'Bearer fixture' }, body: 'payload '.repeat(1000),
    signal: AbortSignal.timeout(3000),
  })
  assert.equal(res.headers.get('content-type'), 'text/event-stream')
  const reader = res.body.getReader()
  assert.equal(Buffer.from((await reader.read()).value).toString(), 'data: first\n\n')
  assert.deepEqual(received, { url: '/gateway/v1/messages?beta=true', auth: 'Bearer fixture', encoding: 'zstd' })
  release()
  assert.equal(Buffer.from((await reader.read()).value).toString(), 'data: last\n\n')
  assert.equal((await reader.read()).done, true)
})

for (const encoding of ['auto', 'off']) {
  test(`reports an interrupted upstream SSE stream to the client (${encoding})`, { timeout: 5000 }, async t => {
    let disconnect
    const upstream = http.createServer((req, res) => {
      req.resume()
      req.on('end', () => {
        res.writeHead(200, { 'content-type': 'text/event-stream' })
        res.write('data: first\n\n')
        disconnect = () => res.destroy()
      })
    })
    await new Promise(resolve => upstream.listen(0, '127.0.0.1', resolve))
    t.after(() => { upstream.closeAllConnections(); upstream.close() })
    const proxy = await startProxy(`http://127.0.0.1:${upstream.address().port}`, ['--encoding', encoding])
    t.after(proxy.stop)
    const res = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST', body: 'payload '.repeat(1000), signal: AbortSignal.timeout(1500),
    })
    const reader = res.body.getReader()
    assert.equal(Buffer.from((await reader.read()).value).toString(), 'data: first\n\n')
    disconnect()
    await assert.rejects(reader.read(), { name: 'TypeError' }, 'connection should fail rather than wait for client timeout')
    const health = await fetch(`${proxy.url}/_gzip/health`, { signal: AbortSignal.timeout(1000) })
    assert.equal(health.status, 200)
  })
}

test('uses the configured outbound HTTP proxy', { timeout: 5000 }, async t => {
  const egress = http.createServer((req, res) => {
    req.resume()
    res.end(`via proxy: ${req.url}`)
  })
  await new Promise(resolve => egress.listen(0, '127.0.0.1', resolve))
  t.after(() => { egress.closeAllConnections(); egress.close() })
  const proxy = await startProxy('http://gateway.example.invalid', [], {
    HTTP_PROXY: `http://127.0.0.1:${egress.address().port}`,
  })
  t.after(proxy.stop)
  const res = await fetch(`${proxy.url}/v1/models`, { signal: AbortSignal.timeout(3000) })
  assert.equal(await res.text(), 'via proxy: http://gateway.example.invalid/v1/models')
})

async function startMockUpstream(opts = {}) {
  const seen = []
  const dicts = new Map() // b64 -> Buffer
  let mode = {
    supportZstd: opts.supportZstd ?? true,
    rejectStatus: opts.rejectStatus ?? 415,
    rejectBody: opts.rejectBody ?? JSON.stringify({ error: 'unsupported content-encoding: zstd' }),
    supportDcz: opts.supportDcz ?? false,
    force400Message: opts.force400Message ?? null,
    forceDictMissOnce: false,
    supportGzip: opts.supportGzip ?? true,
    gzipRejectBody: opts.gzipRejectBody ?? JSON.stringify({ error: 'unsupported content-encoding: gzip' }),
    rejectDcz: false,
  }

  const server = http.createServer((req, res) => {
    const chunks = []
    req.on('data', c => chunks.push(c))
    req.on('end', () => {
      const wire = Buffer.concat(chunks)
      const enc = String(req.headers['content-encoding'] || '').toLowerCase()
      const record = {
        method: req.method,
        url: req.url,
        enc: enc || 'identity',
        wireLen: wire.length,
        offer: req.headers['x-dict-offer'] || null,
        availDict: req.headers['available-dictionary'] || null,
        bodyDigest: req.headers['x-dict-body-digest'] || null,
      }
      seen.push(record)

      if (mode.force400Message) {
        res.writeHead(400, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({ type: 'error', error: { type: 'invalid_request_error', message: mode.force400Message } }))
      }

      if (enc === 'zstd' && !mode.supportZstd) {
        res.writeHead(mode.rejectStatus, { 'content-type': 'application/json' })
        return res.end(mode.rejectBody)
      }

      if (enc === 'gzip' && !mode.supportGzip) {
        res.writeHead(415, { 'content-type': 'application/json' })
        return res.end(mode.gzipRejectBody)
      }

      if (enc === 'dcz' && mode.rejectDcz) {
        res.writeHead(400, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({ error: 'content-encoding dcz is not supported' }))
      }

      let decoded = wire
      try {
        if (enc === 'gzip') {
          decoded = zlib.gunzipSync(wire)
        } else if (enc === 'zstd') {
          decoded = zlib.zstdDecompressSync(wire)
        } else if (enc === 'dcz') {
          if (!mode.supportDcz) {
            res.writeHead(415, { 'content-type': 'application/json' })
            return res.end(JSON.stringify({ error: 'unsupported content-encoding: dcz' }))
          }
          if (wire.length < 40 || !wire.subarray(0, 8).equals(DCZ_MAGIC)) {
            res.writeHead(400, { 'content-type': 'application/json' })
            return res.end(JSON.stringify({ error: 'invalid dcz magic' }))
          }
          const frameDictB64 = wire.subarray(8, 40).toString('base64')
          const hdrDictB64 = parseSf(req.headers['available-dictionary'])
          assert.equal(hdrDictB64, frameDictB64, 'Available-Dictionary must match frame digest')

          if (mode.forceDictMissOnce || !dicts.has(frameDictB64)) {
            mode.forceDictMissOnce = false
            dicts.delete(frameDictB64)
            res.writeHead(400, { 'content-type': 'application/json', 'x-dict-miss': '1' })
            return res.end(JSON.stringify({ error: 'dictionary miss' }))
          }

          const dictBuf = dicts.get(frameDictB64)
          decoded = zlib.zstdDecompressSync(wire.subarray(40), { dictionary: dictBuf })
          const hdrBodyB64 = parseSf(req.headers['x-dict-body-digest'])
          assert.equal(hdrBodyB64, sha256B64(decoded), 'X-Dict-Body-Digest must match decoded body')
        }
      } catch (err) {
        res.writeHead(400, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({ error: `decode failed: ${err.message}` }))
      }

      record.decodedLen = decoded.length
      record.decodedHash = sha256B64(decoded)

      const respHeaders = { 'content-type': 'application/json' }
      if (mode.supportDcz && req.headers['x-dict-offer'] === '1' && decoded.length >= 16 * 1024) {
        const b64 = sha256B64(decoded)
        dicts.set(b64, decoded)
        respHeaders['x-dict-kept'] = `:${b64}:`
      }

      res.writeHead(200, respHeaders)
      res.end(
        JSON.stringify({
          ok: true,
          enc: record.enc,
          wireLen: wire.length,
          decodedLen: decoded.length,
          decodedHash: record.decodedHash,
        }),
      )
    })
  })

  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve))
  const port = server.address().port
  return {
    url: `http://127.0.0.1:${port}`,
    seen,
    dicts,
    mode,
    close: () => new Promise(resolve => server.close(resolve)),
  }
}

async function startProxy(upstreamUrl, args = [], envExtra = {}) {
  const child = spawn(process.execPath, [PROXY_BIN, '--upstream', upstreamUrl, '--port', '0', ...args], {
    env: { ...process.env, HTTP_PROXY: '', HTTPS_PROXY: '', NO_PROXY: '', http_proxy: '', https_proxy: '', no_proxy: '', ...envExtra },
  })
  const port = await new Promise((resolve, reject) => {
    let out = ''
    let err = ''
    child.stdout.on('data', d => {
      out += d.toString()
      const m = /READY (\d+)/.exec(out)
      if (m) resolve(Number(m[1]))
    })
    child.stderr.on('data', d => {
      err += d.toString()
    })
    child.on('exit', c => reject(new Error(`proxy exited ${c}: ${err}`)))
  })
  return {
    url: `http://127.0.0.1:${port}`,
    stop: async () => {
      child.kill('SIGTERM')
      await new Promise(resolve => child.on('exit', resolve))
    },
  }
}

test('auto mode prefers zstd on /v1/messages and /v1/messages/count_tokens', async () => {
  const up = await startMockUpstream({ supportZstd: true, supportDcz: false })
  const proxy = await startProxy(up.url)
  try {
    const body = makeConversation(40)
    assert.ok(body.length > 12 * 1024)

    const r1 = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body,
    })
    const j1 = await r1.json()
    assert.equal(r1.status, 200)
    assert.equal(j1.enc, 'zstd')
    assert.equal(j1.decodedHash, sha256B64(body))

    const r2 = await fetch(`${proxy.url}/v1/messages/count_tokens`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body,
    })
    const j2 = await r2.json()
    assert.equal(r2.status, 200)
    assert.equal(j2.enc, 'zstd')
    assert.equal(j2.decodedHash, sha256B64(body))

    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.byEncoding.zstd.compressed, 2)
    assert.equal(stats.byEncoding.gzip.compressed, 0)
    assert.equal(stats.byEncoding.dcz.compressed, 0)
    assert.equal(stats.latchedGzip, false)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('auto mode falls back to gzip on 415 and latches origin to gzip', async () => {
  const up = await startMockUpstream({
    supportZstd: false,
    rejectStatus: 415,
    rejectBody: JSON.stringify({ error: 'Unsupported Media Type: zstd' }),
  })
  const proxy = await startProxy(up.url)
  try {
    const body = makeConversation(40)
    const r1 = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body,
    })
    const j1 = await r1.json()
    assert.equal(r1.status, 200)
    assert.equal(j1.enc, 'gzip')
    assert.equal(j1.decodedHash, sha256B64(body))
    // Attempt 1 = zstd (415), Attempt 2 = gzip (200)
    assert.equal(up.seen.length, 2)
    assert.equal(up.seen[0].enc, 'zstd')
    assert.equal(up.seen[1].enc, 'gzip')

    // Second request (on count_tokens) must go straight to gzip without trying zstd again
    const r2 = await fetch(`${proxy.url}/v1/messages/count_tokens`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body,
    })
    const j2 = await r2.json()
    assert.equal(r2.status, 200)
    assert.equal(j2.enc, 'gzip')
    assert.equal(up.seen.length, 3)
    assert.equal(up.seen[2].enc, 'gzip')

    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.latchedGzip, true)
    assert.equal(stats.zstdFallbacks, 1)
    assert.equal(stats.byEncoding.gzip.compressed, 2)
    assert.equal(stats.byEncoding.zstd.compressed, 0)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('auto mode falls back to gzip on 400 unsupported content-encoding, but NOT on ordinary API 400', async () => {
  const up = await startMockUpstream({
    supportZstd: true,
    force400Message: 'messages.0.role: unsupported role value',
  })
  const proxy = await startProxy(up.url)
  try {
    const body = makeConversation(30)
    const r1 = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body,
    })
    assert.equal(r1.status, 400)
    const j1 = await r1.json()
    assert.match(j1.error.message, /unsupported role value/)
    // Must NOT retry or latch on unrelated API 400
    assert.equal(up.seen.length, 1)
    assert.equal(up.seen[0].enc, 'zstd')

    // Now simulate an upstream returning 400 unsupported content-encoding
    up.mode.force400Message = null
    up.mode.supportZstd = false
    up.mode.rejectStatus = 400
    up.mode.rejectBody = JSON.stringify({ error: 'unsupported content-encoding: zstd' })

    const r2 = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body,
    })
    const j2 = await r2.json()
    assert.equal(r2.status, 200)
    assert.equal(j2.enc, 'gzip')
    assert.equal(up.seen.length, 3)
    assert.equal(up.seen[1].enc, 'zstd')
    assert.equal(up.seen[2].enc, 'gzip')
  } finally {
    await proxy.stop()
    await up.close()
  }
})

async function sendBody(proxy, body, path = '/v1/messages') {
  const r = await fetch(`${proxy.url}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body })
  return { status: r.status, text: await r.text() }
}

test('415 about the media type only retries once as identity and latches nothing', async () => {
  const up = await startMockUpstream({
    supportZstd: false,
    rejectStatus: 415,
    rejectBody: JSON.stringify({ error: 'unsupported media type application/x-www-form-urlencoded' }),
  })
  const proxy = await startProxy(up.url)
  try {
    const body = makeConversation(30)
    const r1 = await sendBody(proxy, body)
    assert.equal(r1.status, 200)
    assert.deepEqual(up.seen.map(x => x.enc), ['zstd', 'identity'])
    // Nothing latched: the next request still starts with zstd.
    up.mode.supportZstd = true
    const r2 = await sendBody(proxy, body)
    assert.equal(r2.status, 200)
    assert.equal(up.seen[2].enc, 'zstd')
    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.latchedGzip, false)
    assert.equal(stats.zstdFallbacks, 0)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('empty-body 415 (nginx style) retries as identity without latching', async () => {
  const up = await startMockUpstream({ supportZstd: false, rejectStatus: 415, rejectBody: '' })
  const proxy = await startProxy(up.url)
  try {
    const body = makeConversation(30)
    assert.equal((await sendBody(proxy, body)).status, 200)
    assert.equal((await sendBody(proxy, body)).status, 200)
    assert.deepEqual(up.seen.map(x => x.enc), ['zstd', 'identity', 'zstd', 'identity'])
    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.latchedGzip, false)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('business 400 that merely mentions the token zstd is passed back without fallback', async () => {
  const msg = "messages.0.content: the token 'zstd' is not allowed"
  const up = await startMockUpstream({ force400Message: msg })
  const proxy = await startProxy(up.url)
  try {
    const r = await sendBody(proxy, makeConversation(30))
    assert.equal(r.status, 400)
    assert.match(r.text, /is not allowed/)
    assert.deepEqual(up.seen.map(x => x.enc), ['zstd'])
    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.latchedGzip, false)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('AsterGate 400 "unsupported request content encoding" falls back and latches', async () => {
  // Exact shape of AsterGate middleware.WriteError for an undecodable Content-Encoding.
  const up = await startMockUpstream({
    supportZstd: false,
    rejectStatus: 400,
    rejectBody: JSON.stringify({ type: 'error', error: { type: 'invalid_request_error', message: 'unsupported request content encoding "zstd"' } }),
  })
  const proxy = await startProxy(up.url)
  try {
    const body = makeConversation(30)
    assert.equal((await sendBody(proxy, body)).status, 200)
    assert.equal((await sendBody(proxy, body)).status, 200)
    assert.deepEqual(up.seen.map(x => x.enc), ['zstd', 'gzip', 'gzip'])
    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.latchedGzip, true)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('RFC 9842 dcz handshake, multi-turn delta compression, miss 400 recovery, and stats', async () => {
  const up = await startMockUpstream({ supportZstd: true, supportDcz: true })
  const proxy = await startProxy(up.url)
  try {
    // Small request (< 16 KiB, > 4 KiB): zstd without X-Dict-Offer
    const smallBody = makeConversation(15)
    assert.ok(smallBody.length >= 4096 && smallBody.length < 16384, `expected 4-16KB, got ${smallBody.length}`)
    const rSmall = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: smallBody,
    })
    assert.equal(rSmall.status, 200)
    assert.equal(up.seen[0].enc, 'zstd')
    assert.equal(up.seen[0].offer, null)

    // Turn 1 (>= 16 KiB): zstd + X-Dict-Offer -> server returns X-Dict-Kept
    const turn1 = makeConversation(120)
    assert.ok(turn1.length >= 32 * 1024, `expected >=32KB, got ${turn1.length}`)
    const r1 = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: turn1,
    })
    const j1 = await r1.json()
    assert.equal(r1.status, 200)
    assert.equal(j1.enc, 'zstd')
    assert.equal(j1.decodedHash, sha256B64(turn1))
    assert.equal(up.seen[1].offer, '1')

    // Turn 2: appended message -> proxy must send RFC 9842 dcz referencing turn1
    const turn2 = makeConversation(120, 'Follow-up turn 2: please verify dict delta size.')
    const r2 = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: turn2,
    })
    const j2 = await r2.json()
    assert.equal(r2.status, 200)
    assert.equal(j2.enc, 'dcz')
    assert.equal(j2.decodedHash, sha256B64(turn2))
    assert.equal(up.seen[2].availDict, `:${sha256B64(turn1)}:`)
    assert.equal(up.seen[2].bodyDigest, `:${sha256B64(turn2)}:`)
    assert.equal(up.seen[2].offer, '1')
    assert.ok(j2.wireLen < j1.wireLen / 2, `dcz (${j2.wireLen}B) should be << zstd (${j1.wireLen}B)`)

    // Turn 3 on /v1/messages/count_tokens: picks turn2 (newer, longer prefix)
    const turn3 = makeConversation(121, 'Follow-up turn 3 for count_tokens.')
    const r3 = await fetch(`${proxy.url}/v1/messages/count_tokens`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: turn3,
    })
    const j3 = await r3.json()
    assert.equal(r3.status, 200)
    assert.equal(j3.enc, 'dcz')
    assert.equal(j3.decodedHash, sha256B64(turn3))

    // Turn 4: simulate server dict eviction (400 + X-Dict-Miss: 1) -> proxy evicts & resends full zstd transparently!
    up.mode.forceDictMissOnce = true
    const turn4 = makeConversation(122, 'Follow-up turn 4 after server eviction.')
    const seenBeforeMiss = up.seen.length
    const r4 = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: turn4,
    })
    const j4 = await r4.json()
    assert.equal(r4.status, 200)
    assert.equal(j4.enc, 'zstd')
    assert.equal(j4.decodedHash, sha256B64(turn4))
    assert.equal(up.seen.length, seenBeforeMiss + 2)
    assert.equal(up.seen[seenBeforeMiss].enc, 'dcz')
    assert.equal(up.seen[seenBeforeMiss + 1].enc, 'zstd')
    assert.equal(up.seen[seenBeforeMiss + 1].offer, '1')
    assert.equal(up.seen[seenBeforeMiss + 1].availDict, null)

    // Turn 5: turn4 was kept on resend, so turn5 hits dcz again!
    const turn5 = makeConversation(123, 'Follow-up turn 5 re-chained on turn4.')
    const r5 = await fetch(`${proxy.url}/v1/messages`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: turn5,
    })
    const j5 = await r5.json()
    assert.equal(r5.status, 200)
    assert.equal(j5.enc, 'dcz')
    assert.equal(j5.decodedHash, sha256B64(turn5))

    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.dcz.compressed, 3)
    assert.equal(stats.dcz.misses, 1)
    assert.ok(stats.dcz.kept >= 4)
    assert.ok(stats.dcz.savedPct > 90, `expected >90% dcz savings, got ${stats.dcz.savedPct}%`)
    assert.equal(stats.byEncoding.dcz.compressed, 3)
    assert.ok(stats.dcz.cacheEntries >= 1)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('non-dcz gateway has zero extra RTT and --dict off never advertises X-Dict-Offer', async () => {
  const up = await startMockUpstream({ supportZstd: true, supportDcz: false })
  const proxyAuto = await startProxy(up.url)
  try {
    const t1 = makeConversation(100)
    const t2 = makeConversation(101)
    const r1 = await fetch(`${proxyAuto.url}/v1/messages`, { method: 'POST', body: t1 })
    const r2 = await fetch(`${proxyAuto.url}/v1/messages`, { method: 'POST', body: t2 })
    assert.equal(r1.status, 200)
    assert.equal(r2.status, 200)
    // Never received X-Dict-Kept -> never attempts dcz, zero extra RTT
    assert.equal(up.seen.length, 2)
    assert.equal(up.seen[0].enc, 'zstd')
    assert.equal(up.seen[1].enc, 'zstd')
    assert.equal(up.seen[0].availDict, null)
    assert.equal(up.seen[1].availDict, null)
  } finally {
    await proxyAuto.stop()
  }

  up.seen.length = 0
  const proxyOff = await startProxy(up.url, ['--dict', 'off'])
  try {
    const t1 = makeConversation(100)
    const r1 = await fetch(`${proxyOff.url}/v1/messages`, { method: 'POST', body: t1 })
    assert.equal(r1.status, 200)
    assert.equal(up.seen.length, 1)
    assert.equal(up.seen[0].enc, 'zstd')
    assert.equal(up.seen[0].offer, null)
  } finally {
    await proxyOff.stop()
    await up.close()
  }
})

test('explicit encoding modes (gzip, zstd, off) remain compatible', async () => {
  const up = await startMockUpstream({ supportZstd: true, supportDcz: true })
  const body = makeConversation(80)

  const pGzip = await startProxy(up.url, ['--encoding', 'gzip'])
  try {
    const r = await fetch(`${pGzip.url}/v1/messages`, { method: 'POST', body })
    const j = await r.json()
    assert.equal(j.enc, 'gzip')
    assert.equal(up.seen[up.seen.length - 1].offer, null)
  } finally {
    await pGzip.stop()
  }

  const pOff = await startProxy(up.url, ['--encoding', 'off'])
  try {
    const r = await fetch(`${pOff.url}/v1/messages`, { method: 'POST', body })
    const j = await r.json()
    assert.equal(j.enc, 'identity')
  } finally {
    await pOff.stop()
  }

  const pZstd = await startProxy(up.url, ['--encoding', 'zstd'])
  try {
    const r = await fetch(`${pZstd.url}/v1/responses`, { method: 'POST', body })
    const j = await r.json()
    assert.equal(j.enc, 'zstd')
  } finally {
    await pZstd.stop()
    await up.close()
  }
})

async function post(proxy, route, body) {
  const r = await fetch(`${proxy.url}${route}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body })
  return { status: r.status, json: await r.json() }
}

test('/v1/responses falls back zstd -> gzip and remembers it per origin', async () => {
  const up = await startMockUpstream({ supportZstd: false, rejectStatus: 400, rejectBody: JSON.stringify({ error: 'unsupported Content-Encoding: zstd' }) })
  const proxy = await startProxy(up.url)
  try {
    const body = makeConversation(40)
    const r1 = await post(proxy, '/v1/responses', body)
    assert.equal(r1.status, 200)
    assert.equal(r1.json.enc, 'gzip')
    assert.equal(r1.json.decodedHash, sha256B64(body))
    assert.deepEqual(up.seen.map(s => s.enc), ['zstd', 'gzip'])

    const r2 = await post(proxy, '/v1/responses', body)
    assert.equal(r2.json.enc, 'gzip')
    assert.deepEqual(up.seen.map(s => s.enc), ['zstd', 'gzip', 'gzip'])

    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.zstdFallbacks, 1)
    assert.equal(stats.gzipFallbacks, 0)
    assert.equal(stats.latchedGzip, true)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('gzip rejected -> identity, remembered per origin, and exposed in stats', async () => {
  const up = await startMockUpstream({ supportZstd: false, supportGzip: false })
  const proxy = await startProxy(up.url)
  try {
    const body = makeConversation(40)
    const r1 = await post(proxy, '/v1/messages', body)
    assert.equal(r1.status, 200)
    assert.equal(r1.json.enc, 'identity')
    assert.equal(r1.json.decodedHash, sha256B64(body))
    assert.deepEqual(up.seen.map(s => s.enc), ['zstd', 'gzip', 'identity'])

    const r2 = await post(proxy, '/v1/responses', body)
    assert.equal(r2.json.enc, 'identity')
    assert.equal(up.seen.length, 4, 'second request goes straight to identity')

    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.zstdFallbacks, 1)
    assert.equal(stats.gzipFallbacks, 1)
    assert.equal(stats.identityFallbacks, 1)
    assert.equal(stats.latchedIdentity, true)
    assert.equal(stats.latchedGzip, false)
    assert.equal(stats.compressed, 0)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('forced --encoding gzip falls back to identity when gzip is rejected', async () => {
  const up = await startMockUpstream({ supportGzip: false })
  const proxy = await startProxy(up.url, ['--encoding', 'gzip'])
  try {
    const body = makeConversation(40)
    const r1 = await post(proxy, '/v1/messages', body)
    assert.equal(r1.json.enc, 'identity')
    assert.deepEqual(up.seen.map(s => s.enc), ['gzip', 'identity'])
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('dcz rejected as unsupported clears the dictionary, stops offering, and falls back', async () => {
  const up = await startMockUpstream({ supportZstd: true, supportDcz: true })
  const proxy = await startProxy(up.url)
  try {
    const t1 = makeConversation(100)
    assert.equal((await post(proxy, '/v1/messages', t1)).json.enc, 'zstd')
    const t2 = makeConversation(100, 'turn 2')
    assert.equal((await post(proxy, '/v1/messages', t2)).json.enc, 'dcz')

    up.mode.rejectDcz = true
    const t3 = makeConversation(100, 'turn 3')
    const r3 = await post(proxy, '/v1/messages', t3)
    assert.equal(r3.status, 200)
    assert.equal(r3.json.enc, 'zstd')
    assert.equal(r3.json.decodedHash, sha256B64(t3))
    const last = up.seen.slice(-2)
    assert.deepEqual(last.map(s => s.enc), ['dcz', 'zstd'])
    assert.equal(last[1].offer, null, 'no dictionary offer on the fallback')

    const t4 = makeConversation(100, 'turn 4')
    const n = up.seen.length
    assert.equal((await post(proxy, '/v1/messages', t4)).json.enc, 'zstd')
    assert.equal(up.seen.length, n + 1)
    assert.equal(up.seen[n].offer, null, 'origin no longer offered a dictionary')

    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.dczFallbacks, 1)
    assert.equal(stats.dczRejected, true)
    assert.equal(stats.dcz.cacheEntries, 0)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('X-Dict-Miss resends once and ordinary 400 never triggers a fallback on any route', async () => {
  const up = await startMockUpstream({ supportZstd: true, supportDcz: true })
  const proxy = await startProxy(up.url)
  try {
    await post(proxy, '/v1/responses', makeConversation(100))
    up.mode.forceDictMissOnce = true
    const t2 = makeConversation(100, 'miss turn')
    const r2 = await post(proxy, '/v1/responses', t2)
    assert.equal(r2.status, 200)
    assert.equal(r2.json.decodedHash, sha256B64(t2))
    assert.deepEqual(up.seen.slice(-2).map(s => s.enc), ['dcz', 'zstd'])

    up.mode.force400Message = 'max_tokens: field required'
    const n = up.seen.length
    const r3 = await post(proxy, '/v1/responses', makeConversation(40))
    assert.equal(r3.status, 400)
    assert.equal(r3.json.error.message, 'max_tokens: field required')
    assert.equal(up.seen.length, n + 1)

    const stats = await (await fetch(`${proxy.url}/_gzip/stats`)).json()
    assert.equal(stats.dcz.misses, 1)
    assert.equal(stats.zstdFallbacks + stats.gzipFallbacks + stats.dczFallbacks + stats.identityFallbacks, 0)
  } finally {
    await proxy.stop()
    await up.close()
  }
})

test('chat/completions and Gemini generateContent/streamGenerateContent get zstd and dcz; other Gemini RPCs pass through', async () => {
  const up = await startMockUpstream({ supportZstd: true, supportDcz: true })
  const proxy = await startProxy(up.url)
  try {
    const routes = [
      '/v1/chat/completions',
      '/openai/v1/chat/completions',
      '/v1beta/models/gemini-2.5-pro:generateContent',
      '/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse',
      '/v1/models/gemini-2.5-flash:generateContent',
    ]
    for (const route of routes) {
      const t1 = makeConversation(120, `first ${route}`)
      const r1 = await post(proxy, route, t1)
      assert.equal(r1.status, 200, route)
      // The dictionary pool is per upstream origin, so after the first route a
      // shared prefix may already let the opening turn go out as dcz.
      assert.ok(['zstd', 'dcz'].includes(r1.json.enc), `${route}: ${r1.json.enc}`)
      if (route === routes[0]) assert.equal(r1.json.enc, 'zstd')
      assert.equal(r1.json.decodedHash, sha256B64(t1), route)
      assert.equal(up.seen.at(-1).offer, '1', route)

      const t2 = makeConversation(121, `first ${route}`)
      const r2 = await post(proxy, route, t2)
      assert.equal(r2.status, 200, route)
      assert.equal(r2.json.enc, 'dcz', route)
      assert.equal(r2.json.decodedHash, sha256B64(t2), route)
    }

    for (const route of ['/v1beta/models/gemini-2.5-pro:countTokens', '/v1beta/models/gemini-2.5-pro:embedContent', '/v1/embeddings']) {
      const body = makeConversation(40)
      const r = await post(proxy, route, body)
      assert.equal(r.status, 200, route)
      assert.equal(r.json.enc, 'identity', route)
    }
  } finally {
    await proxy.stop()
    await up.close()
  }
})