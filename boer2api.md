# boer2api —— 玻尔（Bohrium）科学空间 · 模型网关 / 多账号池 / 控制台

> 记忆/项目文档（2026-12-17）。把玻尔 SciX（科学空间）App 侧的 LLM 光子通道，封装成 **OpenAI 兼容 API + 多账号池 + 可视化控制台**。
> 非官方项目，仅限自有账号学习与个人使用。

---

## 1. 它是什么

玻尔（Bohrium SciX / 科学空间，深势科技）有「光子」计费。官方模型网关 API Key（`cpa_`）现在只能花人民币余额，
而 App/网页端的 **SciX LLM 网关** 仍然走光子。本项目把 SciX LLM 网关逆向成 OpenAI 兼容服务：

```
客户端(任意 OpenAI 客户端 / DSH / OpenCode)
        │  Authorization: Bearer <gateway-key>
        ▼
   nginx  https://<your-domain>/v1/* ──► bohrium2api  (127.0.0.1:8791)  ──► www.bohrium.com SciX LLM
                                                │                          (x-scix-execution + brmToken)
   nginx  https://<your-domain>/panel/ ──► panel_server (127.0.0.1:8793)
                                                │  读写 bohrium_accounts.json / gateway_settings.json / usage.jsonl
                                                ▼
                                      systemd: bohrium2api / bohrium2api-panel
```

组件：

| 文件 | 作用 |
|---|---|
| `bohrium2api.py` | 网关本体（FastAPI + uvicorn）。账号池、SciX 通道转发、流式 SSE 中转、限流/提示词改写/模型开关、usage 记录 |
| `panel_server.py` | 控制台后端（FastAPI，127.0.0.1:8793），`/panel/`及`/panel/api/*` |
| `bohrium_tasks.py` | 任务中心：扫描/执行玻尔账号任务与福利（每日任务、签到、首登、新手、学术写作） |
| `panel/index.html` | 控制台前端（单文件，无构建） |
| `panel/login.html` | 「浏览器登录」页：iframe 嵌入 platform.bohrium.com/login，postMessage 拿 token |

---

## 2. 特性

- **OpenAI 兼容**：`POST /v1/chat/completions`（流式/非流式）、`GET /v1/models`、`GET /health`、`GET /pool`
- **真正的多轮 / 工具 / 图片**：messages 原样透传（system/history/tools/tool_choice/图片 data URL）；`reasoning_content` 回传并双写 `reasoning`
- **7 个 SciX 模型**（见 §4 映射表），`reasoning_effort` 归一化为 `low/high/max`
- **多账号池**：轮询选号、401/403 摘除、402/429 冷却换号、透传错误体、`/pool` 快照
- **brmToken 自动续期**：后台线程每 6h 检查，剩余 < 30 天自动 `refresh_token` 换新 90 天；面板「续期令牌」可手动
- **提示词改写**：`passthrough / append / custom`（对 system 生效）
- **限流**：全局 RPM + 按模型 RPM（60s 滑动窗口）→ 429 + `Retry-After`；429 也记入 usage
- **模型开关**：`disabled_models` 从 `/v1/models` 隐藏并返回 404
- **监控**：KPI / 30 分钟柱状图 / 限流状态（模型锁池式）/ 账号状态 / 请求日志（可按 全部/成功/失败/429 过滤）
- **浏览器登录**：面板一键生成链接 → 新窗口官方登录页 → 扫码/手机号 → 自动检测并把账号加入池
- **任务中心**：每日任务（club.bohrium.com）claim + 完成上报（`sb-cloud query-events` / 客户端 chat `queryTaskKey`）、CARSI 签到、客户端首登福利、新手任务、学术写作奖励（目前官方多处下线，见 §9）
- **性能**：requests.Session keep-alive；大 body 上传超时 300s；建议服务端开 TCP BBR

---

## 3. 对外接口（网关 8791）

| 路径 | 说明 |
|---|---|
| `POST /v1/chat/completions` | 主接口（`stream` 支持 SSE） |
| `GET /v1/models` | 可用模型（过滤禁用模型） |
| `GET /health` | 状态 + 池摘要 + models_cached |
| `GET /pool` | 账号池详情（需网关 key） |
| `POST /admin/reload?hard=1` | 重新加载账号文件（hard 重建池） |
| `POST /admin/refresh` | 刷新模型目录与余额 |
| `GET /v1/models/{id}` | 单模型 |

鉴权：`Authorization: Bearer <BOHRIUM2API_KEY>`。
错误体：`{"error":{"message","type","code"}}`；`Retry-After` 头用于 429。

### 请求处理流程（proxy_post）

1. 校验网关 key → 读 settings
2. 模型是否在 `disabled_models` → 404 + 记 usage
3. `prompt_mode` 改写 messages（append/custom）
4. `check_rate_limit(model)` → 超限 429 + 记 usage
5. `open_upstream` → 取号 → app_chat（SciX）或普通 model-gateway
6. 流式：线程泵 + 解析 usage（SSE 中 `data:` 行）→ 记 usage；非流式：解析 usage 后记 usage
7. 账号 401/403 摘除、402/429 冷却、5xx/连接错误换号重试（`max_attempts=3`）

### usage.jsonl 关键字段

`ts, ok, status, stream, model, account, prompt_tokens, completion_tokens, total_tokens, estimated, upstream_id, chunks, done, aborted, latency_ms, total_ms, attempts, switched_from, error`

---

## 4. SciX 协议（核心）

### 4.1 上游

```
POST https://www.bohrium.com/bohrapi/v1/sigma-search/api/v1/scix/llm/chat/completions?tag=shrimp-brain-v2
```

请求头：

| 头 | 值 |
|---|---|
| `Authorization` | `Bearer <brmToken>`（RS256 JWT，约 90 天） |
| `Content-Type` | `application/json` |
| `Accept` | `text/event-stream`（流式）/ `application/json` |
| `X-Bohrium-Platform` | `web` |
| `x-scix-execution` | base64url(JSON)，见下 |
| `traceparent` | `00-<32hex>-<16hex>-01` |
| `User-Agent` | `Mozilla/5.0 magpie-bohr`（任意 UA 皆可） |
| `X-SciX-Runtime` | `client`（客户端任务时才用） |

`x-scix-execution`（缺了会 400 `execution context is required`；缺少字段会分别报
`execution IDs must be canonical UUIDs`、`scenario is required`）：

```json
{
  "version": 1,
  "storeId": "<uuid4>",
  "rootSessionId": "<uuid4>",
  "sessionId": "<uuid4>",
  "callId": "<uuid4>",
  "purpose": "agent",
  "scenario": "local_agent",
  "recoveryAttempt": 0,
  "rootRunId": "<uuid4>",
  "runId": "<uuid4>",
  "sessionCreatedAt": "2026-12-17T00:00:00.000Z",
  "question": "<最后一条 user 文本，≤512 字>"
}
```
→ `base64url(JSON.stringify(h))`（无 padding）。

> 每次尝试都要生成新的 `x-scix-execution`（新 callId/rootRunId/sessionId），否则重试会 409 `duplicate_request`。

### 4.2 请求体

与 OpenAI chat/completions 基本一致：`model`（SciX id）、`messages`、`stream`、`max_tokens`、`tools`、`tool_choice`、`reasoning_effort`（`low|high|max`）等。
网关会剥离：`model_format`, `store`, `metadata`, `prompt_cache_key`, `stream_options`；`max_completion_tokens` → `max_tokens`。

### 4.3 响应

- 标准 OpenAI chat.completion(.chunk)；`message.reasoning_content`（网关额外双写 `reasoning`）
- 流式以 `data: [DONE]` 结束（心跳为 `: heartbeat` 注释行，忽略）
- usage 字段：`prompt_tokens / completion_tokens / prompt_cache_hit_tokens …`

### 4.4 模型映射（对外名 → SciX id）

| 对外 | SciX id | 倍率 | 图片输入 | 上下文 | 输出上限 |
|---|---|---|---:|---|---:|---:|
| `deepseek-v4.1-flash` | `dsflash-high` | 0.11 | ✅实测可看图 | 1,000,000 | 384,000 |
| `deepseek-v4-pro` | `dspro-high` | 0.5 | ❌ Unsupported Image | 1,000,000 | 384,000 |
| `kimi-k3` | `kimi-k3` | 2 | ✅ | 1,050,000 | 128,000 |
| `kimi-k3.1-pro` | `kimi-k3.1-pro` | 2 | ✅ | 1,000,000 | 128,000 |
| `glm-5.4` | `glm-5.4` | 2.48 | ✅ | 1,000,000 | 131,072 |
| `glm-5.3-flash` | `glm-5.3f` | 0.27 | ✅ | 1,000,000 | 131,072 |
| `qwen4-max` | `qwen4-max` | 1.26 | ✅ | 1,000,000 | 262,144 |

→ 也接受 SciX 原生 id（`dsflash-high` 等）。

### 4.5 brmToken 获取 / 续期

- **浏览器登录**：`https://platform.bohrium.com/login?business=Bohrium&channel=scix-desktop&lang=zh-cn&parent_origin=<origin>&redirect=<origin>&hls=1&client_capabilities=edu_org_login,carsi_login`（可 iframe），登录后向 parent `postMessage` token（`data.token/brmToken/...`）。
- **手动**：从浏览器 localStorage（`coding-plan.dp.tech` → `brmToken`）或 SciX 客户端 `.cookies` 拿 JWT。
- **续期**：`POST https://www.bohrium.com/platform-gateway/v1/account/refresh_token`
  头 `authorization: Bearer <brmToken>`、`x-bohrium-platform: web`；body `{"businessLine":"bohrium","token":"<brmToken>"}` → `{code:0,data:{token,expire}}`（新 90 天 JWT）。
- 账号信息校验：`GET https://www.bohrium.com/bohrapi/v1/account/info`（Bearer brmToken）→ `data.userId / userName`。

---

## 5. 账号文件（`bohrium_accounts.json`）

```json
{
  "accounts": [
    {"name": "bohr-xxx", "enabled": true, "app_token": "eyJhbGciOiJSUzI1NiIs..."}
  ]
}
```
`app_token` 即 brmToken（走光子通道）。也兼容 `api_key`（cpa_，走人民币余额 model-gateway，不支持光子）。
权限 600。**不要提交到 git / 不要暴露**。
网关热加载：`/admin/reload?hard=1` 按文件重建池（同凭据保留统计）。

---

## 6. 网关设置（`gateway_settings.json`，热加载，无需重启）

```json
{
  "prompt_mode": "passthrough",   // passthrough | append | custom
  "prompt_text": "",
  "rate_limit_rpm": 0,            // 全局每分钟请求上限，0=不限
  "rate_limit_models": {"deepseek-v4.1-flash": 30},
  "disabled_models": []
}
```
- append：在客户端 system 后插入一条 system；custom：删掉客户端 system 换成网关提示词。
- 限流：60s 滑动窗口（内存），超限 429。

---

## 7. 控制台（`/panel/`）

登录：`PANEL_PASSWORD`（或网关 key）。`/panel/api/*` 用 `Authorization: Bearer <key or password>`。

| Tab | 功能 | 主要 API |
|---|---|---|
| 账号池 | 添加（手动/浏览器登录/批量导入）、检测、停用/启用、删除、刷新模型余额、重载账号文件、续期令牌 | `/panel/api/state`, `/panel/api/accounts*`, `/panel/api/accounts/import`, `/panel/api/accounts/{i}/check`, `/panel/api/reload`, `/panel/api/refresh`, `/panel/api/login/{start,poll,accept}`, `/panel/api/tokens*` |
| 用量 | usage.jsonl 汇总 + 最近 200 条 | `/panel/api/usage` |
| 监控 | KPI/30 分钟柱状图/限流状态/账号状态/请求日志筛选 | `/panel/api/monitor` |
| 模型 | /v1/models 列表 + 搜索 | `/panel/api/models` |
| 接入 | Base URL / API Key / curl 示例 | — |
| 任务 | 扫描并执行账号任务（§9） | `/panel/api/tasks`, `/panel/api/tasks/run` |
| 配置 | 提示词改写 / 限流 / 模型开关 | `/panel/api/settings` (GET/POST) |

nginx 关键片段：

```nginx
location = / { return 302 /panel/; }
location ^~ /panel/ {
    proxy_pass http://127.0.0.1:8793;
    proxy_http_version 1.1; proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto $scheme; proxy_read_timeout 120s;
}
location / { proxy_pass http://127.0.0.1:8791; proxy_buffering off; proxy_read_timeout 600s; proxy_send_timeout 600s; }
```

---

## 8. 部署步骤

```bash
# 1) /opt/bohrium2api 下放：bohrium2api.py panel_server.py bohrium_tasks.py panel/{index.html,login.html}
python3 -m venv venv && venv/bin/pip install -r requirements.txt   # fastapi uvicorn requests
# 2) /opt/bohrium2api/.env（chmod 600）
#    BOHRIUM2API_KEY=sk-bohrium-<random>
#    PANEL_PASSWORD=<password>
# 3) systemd：deploy/bohrium2api.service + deploy/bohrium2api-panel.service
systemctl daemon-reload && systemctl enable --now bohrium2api bohrium2api-panel
# 4) nginx 配置反代（/ → 8791，/panel/ → 8793），Let's Encrypt 证书（HTTP-01）
# 5) 第一次：面板 → 账号池 → 浏览器登录（或手写 bohrium_accounts.json 的 app_token）
```

服务器建议：`net.core.default_qdisc=fq`、`net.ipv4.tcp_congestion_control=bbr`（跨境上传 3~5 倍提升：1.2MB 上传 23-29s → 7-10s）。

---

## 9. 任务中心（bohrium_tasks.py）

| 项 | 接口 |
|---|---|
| 每日任务列表 | `GET https://club.bohrium.com/api/plaza/tasks`（头：`x-bohrium-platform: web`, `x-plaza-daily-task-gateway: production`, `origin/referer: club.bohrium.com`, `authorization: Bearer <brmToken>`） |
| 领取 | `POST https://club.bohrium.com/api/plaza/tasks/claim` `{taskKey, publisher:"bohrium-user-community"}` |
| 完成上报 | `POST https://sb-cloud.dp.tech/api/v1/query-events` `{userId, orgId, queryId, queryTime, eventKey:"uid:org:qid", task_key}` |
| 客户端任务 | scix chat + `queryTaskKey:"bohrium_science_space_client"` + `X-SciX-Runtime: client` |
| CARSI 每日 | `GET https://www.bohrium.com/bohrapi/v1/account/user/integral_receive?eventSubject=carsiLogin` |
| 客户端首登 | `POST https://www.bohrium.com/platform-gateway/v1/membership/receive_photon {"eventSubject":"client_register"}` |
| 新手任务 | `GET https://www.bohrium.com/platform-gateway/v1/novice_task/list?scene=novice_task_membership`，`POST .../novice_task/done {action, scene}` |
| 学术写作奖励 | `/api/academic-writing/upgrade-reward`（**已下线 404**） |
| 其它 | `account/info`、`account/user/integral`（光子）、`benefits/quota/info`、`membership/info`、`activity/invite/detail?activityId=2` |

**当前状态（2026-12-17）**：每日任务 403「临时下线」；网页每日签到仅 CARSI 账号；客户端首登已领/不满足；新手任务空；学术写作 404；邀请 0/200。
等官方恢复后，任务中心即可自动领取并上报完成。

---

## 10. 排障 / 经验

- **`upstream stream broken: ConnectionError ... The write operation timed out`**：216(US)→bohrium(阿里云) 跨境上传慢。修复：服务端开 BBR + `timeout=(300,300)`。上传大 body 时（~240k tokens ≈ MB 级）尤其明显。
- **`402 Insufficient Balance`**：光子不足/过期。`account/user/integral` 的 `totalExpired` 涨、`benefits/quota/info` 的 `extraTotal` 归零 = 赠送光子过期；只剩周期 quota（如 4000）时 SciX 网关也会 402。解决：等周期光子重置/充值/换号。
- **`400 execution context is required`**：缺 `x-scix-execution`。
- **`409 duplicate_request`**：重试复用了同一 callId → 每次生成新 `x-scix-execution`。
- **`400 invalid_request: …`**（generic）：缺 `X-Bohrium-Platform: web` 或 `?tag=shrimp-brain-v2`。
- **旧 token**：JWT 无状态，浏览器登出一般不影响已取出的 token；到期前自动续期。
- **上传压缩**：服务端不支持请求体 gzip（400 request body must be a JSON object）。
- **大请求上传带宽**：波动大（400KB 从 27s 到 3s 都见过）；BBR + 300s 超时兜底。

---

## 11. 安全 / 合规

- `bohrium_accounts.json`、`.env`、`usage.jsonl`、`gateway_settings.json` 勿入 git。
- 面板密码与网关 key 分开用；面板暴露公网时建议强密码 + HTTPS。
- 本项目的 SciX 协议来自对官方客户端的分析；任务是自动化代报活跃，**可能违反平台条款**，仅限自有账号、自行评估风险。
- 非官方项目，与玻尔/深势科技无关。

---

## 12. 变更（本机开发轮次摘要）

- 2026-12-16：搭起 bohrium2api（初版）+ SciX LLM 通道（`x-scix-execution`）；面板（账号池/用量/模型/接入）；电商/短剧等其它站不相关。
- 2026-12-16 晚：配置页（提示词改写/限流/模型开关）→ 监控页（KPI/柱状图/限流状态/请求日志）→ 任务中心。
- 2026-12-17：浏览器登录；brmToken 续期保活；BBR + 上传超时 300s + keep-alive Session；DSH 接入。
