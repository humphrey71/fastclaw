# lemo-studio-bridge

零第三方依赖的同机伴生 Go BFF，用于将公网部署的 **FastClaw（E2B 沙箱 + 专用 Agent）** 接入 GeFeiSites 站点 **lemoopuscar.com**，实现交互式视频制作工作台（规划 → 确认 → 30 分钟+ 沙箱执行 → 实时分镜/视频产物预览 → 随时中断/原地续跑 → MP4 & ZIP 交付）与防超烧按实 Token 计费。

> 本模块独立维护 `go.mod`，仅依赖 Go 1.22+ 标准库，不修改 FastClaw 或 GeFeiSites 源码，不参与 FastClaw 主构建。

---

## 1. 编译与测试

### 方式 A：通过 GitHub Actions 自动编译下载（推荐，服务器免装 Go）

仓库已内置独立 workflow [`.github/workflows/lemo-studio-bridge.yml`](../../.github/workflows/lemo-studio-bridge.yml)（仅在 `tools/lemo-studio-bridge/**` 改动或手动 `Run workflow` 时运行）：

- **日常构建**：推送代码或手动触发后，在 GitHub Actions 的 `Lemo Studio Bridge Binary` 任务下载 `lemo-studio-bridge-binaries`（含 `lemo-studio-bridge-linux-amd64`、`lemo-studio-bridge-linux-arm64`、`SHA256SUMS`）；
- **发布直链给服务器下载**：在 GitHub Actions 页面点击 `Run workflow`，填写 `release_tag`（如 `lemo-bridge-v0.1.0`），自动发布独立 GitHub Release，服务器直接拉取：
  ```bash
  # 服务器下载（amd64 示例）：
  curl -fL -o lemo-studio-bridge https://github.com/humphrey71/fastclaw/releases/download/lemo-bridge-v0.1.0/lemo-studio-bridge-linux-amd64
  chmod +x lemo-studio-bridge
  ```

### 方式 B：服务器本地编译（Go 1.22+）

```bash
cd fastclaw/tools/lemo-studio-bridge
go test -race ./...
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o lemo-studio-bridge ./cmd/lemo-studio-bridge
```

## 2. 配置

```bash
cp .env.example .env
cp pricing.example.json pricing.json
```

关键环境变量说明：

| 变量 | 说明 |
|---|---|
| `BRIDGE_PUBLIC_URL` | BFF 对外 HTTPS 地址（推荐 `https://studio-api.lemoopuscar.com`，Cloudflare DNS 灰云直连服务器反代，避免 CF 100s 超时与 Worker 配额消耗） |
| `FASTCLAW_BASE_URL` | 本机或内网 FastClaw 地址（如 `http://127.0.0.1:8080`） |
| `FASTCLAW_API_KEY` | **必须是 Account（User）级别 API Key**（Agent Key 调用 `/v1/usage/events` 与 `/v1/billing/hook` 会被 FastClaw 拒绝） |
| `FASTCLAW_AGENT_ID` | 已搭建好的专用视频制作 Agent ID（`agt_...`） |
| `GEFEISITES_CUSTOM_AI_KEY` | 32+ 字节随机密钥，与 GeFeiSites 引擎设置中的 `custom_ai_key` 保持一致 |
| `FASTCLAW_BILLING_HOOK_SECRET` | 32+ 字节随机密钥，用于验证 FastClaw `X-Fastclaw-Signature` |
| `BRIDGE_ADMIN_TOKEN` | 管理员只读报表（`/internal/admin/usage-summary`）与测试补分接口密钥 |

**建议在 FastClaw 主服务环境变量中开启**：
- `FASTCLAW_BILLING_HOOK_FAIL_CLOSED=true`（钩子不可达时默认拒绝，防超烧）
- 若 `FASTCLAW_BILLING_HOOK_URL` 指向本机 `http://127.0.0.1:8790/internal/fastclaw/authorize`，需额外开启 `FASTCLAW_BILLING_HOOK_ALLOW_PRIVATE=true`；若直接走公网 HTTPS 域名 `https://studio-api.lemoopuscar.com/internal/fastclaw/authorize` 则无需开启。

## 3. 反向代理（Caddy / Nginx）

### Caddy 示例
```caddyfile
studio-api.lemoopuscar.com {
    reverse_proxy 127.0.0.1:8790 {
        flush_interval -1
    }
}
```

### Nginx 关键参数（必须关闭 SSE 缓冲与延长超时）
```nginx
location / {
    proxy_pass http://127.0.0.1:8790;
    proxy_http_version 1.1;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_buffering off;
    proxy_cache off;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
}
```

## 4. 查看真实 Token 与工具消耗（调计费前）

1. 查看全局与每条会话的实际 Token、`observed_usd`、E2B 沙箱运行秒数、生图/生视频次数：
   ```bash
   curl -s https://studio-api.lemoopuscar.com/internal/admin/usage-summary \
     -H "Authorization: Bearer $BRIDGE_ADMIN_TOKEN" | jq
   ```
2. 给自己的测试钱包发放测试燃料（无需改动站点商品）：
   ```bash
   curl -s -X POST https://studio-api.lemoopuscar.com/internal/admin/wallets/<wallet_id>/grant \
     -H "Authorization: Bearer $BRIDGE_ADMIN_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{"credits": 100, "reason": "e2e token cost measurement"}'
   ```
3. 直接编辑 `pricing.json`（如调整 `markup`、`credit_usd_value` 或开启 `"bill_tools": true`），5 秒内自动热生效，无需重启。
