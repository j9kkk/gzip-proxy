FROM node:24-bookworm-slim
WORKDIR /app
COPY --chown=node:node server.mjs LICENSE ./
ENV GZIP_PROXY_HOST=0.0.0.0 GZIP_PROXY_PORT=18091
USER node
EXPOSE 18091
HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 CMD ["node", "-e", "fetch('http://127.0.0.1:' + process.env.GZIP_PROXY_PORT + '/_gzip/health', {signal: AbortSignal.timeout(3000)}).then(r => { if (!r.ok) process.exitCode = 1 }).catch(() => { process.exitCode = 1 })"]
CMD ["node", "server.mjs"]
