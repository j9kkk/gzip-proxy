# gzip-proxy

固定上游的 HTTP 反向代理，独立于 Claude Code 插件，无 npm 依赖。保留 gzip、zstd、RFC 9842 `dcz` 字典压缩及编码降级，SSE 流式返回。适用于支持压缩请求体的自定义模型网关。

## Docker Compose

镜像为私有包。先用有仓库访问权限、带 `read:packages` 的 GitHub PAT (classic) 登录 GHCR（将令牌通过安全的本机方式提供到 `GHCR_TOKEN`，不要写进 `.env`）：

```sh
printf '%s' "$GHCR_TOKEN" | docker login ghcr.io -u YOUR_GITHUB_USERNAME --password-stdin
cp .env.example .env
# 编辑 .env：把 GZIP_PROXY_UPSTREAM 改成实际网关的 Base URL
# 若 18091 已被占用，把 PROXY_PORT 改为其他端口，例如 18092
chmod 600 .env
docker compose pull
docker compose up -d --wait
curl -fsS http://127.0.0.1:18091/_gzip/health
```

然后把客户端 Base URL 指向 `http://127.0.0.1:18091`（或设置的端口），原 API Key 不变。需要 OpenAI 风格 `/v1` 前缀的客户端按其规则补上；上游 Base URL 中已配置的路径前缀会保留，避免在两端重复添加。`GET /_gzip/stats` 查看压缩统计；`/_gzip/health` 只表示本地服务存活，不探测上游。

| `.env` | 默认 | 用途 |
| --- | --- | --- |
| `GZIP_PROXY_UPSTREAM` | 必填 | 固定的 HTTP(S) 网关 Base URL，不带凭据、查询或片段 |
| `PROXY_PORT` | `18091` | 发布到宿主机的端口；容器内端口固定为 `18091` |
| `PROXY_BIND_IP` | `127.0.0.1` | 宿主机绑定地址；可指定宿主机网卡 IP，或用 `0.0.0.0` 绑定所有 IPv4 接口 |
| `PROXY_IMAGE` | `ghcr.io/j9kkk/gzip-proxy:0.1.1` | 指定镜像版本 |
| `GZIP_PROXY_ENCODING` | `auto` | `auto` / `zstd` / `gzip` / `off` |
| `GZIP_PROXY_DICT` | `auto` | 上游握手后才启用 `dcz`；`off` 完全关闭 |
| `GZIP_PROXY_MIN_BYTES` | `4096` | 触发压缩的请求体门槛 |
| `GZIP_PROXY_LEVEL` / `GZIP_PROXY_ZSTD_LEVEL` | `3` / `3` | 压缩等级 |
| `GZIP_PROXY_MAX_BODY` | `134217728` | 压缩路径的单请求缓冲上限（字节） |
| `GZIP_PROXY_HTTP_PROXY` / `GZIP_PROXY_HTTPS_PROXY` | 空 | 容器可访问的出口代理地址 |
| `GZIP_PROXY_NO_PROXY` | `localhost,127.0.0.1,::1` | 不经出口代理的地址 |

容器内的 `127.0.0.1` 不是宿主机。若要通过另一个容器出网，请配置共享 Docker 网络和可解析的服务名。直接运行 `server.mjs` 时使用标准 `HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY`。

### 从其他容器访问

- **推荐：** 把客户端与代理放到同一个 Docker 网络，客户端直接访问 `http://proxy:18091`。这不经过宿主机端口映射，`PROXY_BIND_IP` 可以保持默认值。不同 Compose 项目可以共用一个外部 Docker 网络。
- **走宿主机：** 在 `.env` 中把 `PROXY_BIND_IP` 设为客户端可达的宿主机网卡 IP，再运行 `docker compose up -d --wait`。客户端访问 `http://<宿主机IP>:<PROXY_PORT>`，不要用 `127.0.0.1`。`0.0.0.0` 会在所有 IPv4 接口发布端口，不是客户端的访问地址。

**网络边界：** Compose 默认仅发布到宿主机回环。服务不提供入口 TLS、鉴权或多租户隔离；不要直接暴露到公网。跨设备使用时，在受控网络内加 TLS 和访问控制，并阻止外部访问 `/_gzip/*`。`dcz` 字典仅缓存在内存，按上游而非按租户隔离；只在同一信任域使用，或设 `GZIP_PROXY_DICT=off`。只压缩代理到上游那一跳，不降低远程客户端到代理的上传流量。

## 开发与发布

建议 Node.js 24 LTS（使用该大版本的最新补丁，无需安装 npm 包）：

```sh
node --test test/proxy.test.mjs
node server.mjs --upstream https://gateway.example.com --port 18092
docker build -t gzip-proxy:local .
bash test/compose-smoke.sh gzip-proxy:local
```

推送正式版本 tag（例如 `v0.1.1`）触发 GitHub Actions：先跑代理回归和 Compose 冒烟测试，再将 `linux/amd64` 与 `linux/arm64` 发布到 `ghcr.io/j9kkk/gzip-proxy:0.1.1`，不覆盖 `latest`。使用仓库 `GITHUB_TOKEN`，无需附加发布令牌。

代理核心提取自 `reaweflow/cc-mods` 的 `5a252b1`（`gzip-proxy` v0.4.0），保留原作者的 MIT 许可。
