# Changelog

## 0.1.0

- Extract the standalone request compression server from `cc-mods` gzip-proxy 0.4.0. No Claude Code plugin or npm dependencies.
- Retain zstd/gzip/dcz negotiation, SSE passthrough, health and compression statistics. Support outbound HTTP(S) proxies.
- Ship a loopback-only Docker Compose deployment and tag-triggered amd64/arm64 image publication to GHCR.
