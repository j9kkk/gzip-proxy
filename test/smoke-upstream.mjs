import http from 'node:http'
import { zstdDecompressSync } from 'node:zlib'

http.createServer(async (req, res) => {
  try {
    const chunks = []
    for await (const c of req) chunks.push(c)
    if (req.url !== '/v1/messages?stream=true' || req.headers.authorization !== 'Bearer fixture' || req.headers['content-encoding'] !== 'zstd') {
      res.writeHead(400).end('unexpected fixture request')
      return
    }
    const decoded = zstdDecompressSync(Buffer.concat(chunks))
    const data = JSON.parse(decoded)
    if (data.model !== 'fixture' || data.messages[0].content !== 'fixture '.repeat(2000)) {
      res.writeHead(400).end('unexpected fixture body')
      return
    }
    res.writeHead(200, { 'content-type': 'text/event-stream' })
    res.write(`data: zstd:${decoded.length}\n\n`)
    setTimeout(() => res.end('data: [DONE]\n\n'), 30)
  } catch {
    res.writeHead(500).end('fixture decode failed')
  }
}).listen(18100, '0.0.0.0')
