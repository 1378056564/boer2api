# boer2api

把 **玻尔（Bohrium）科学空间 / SciX** App 侧的 LLM 光子通道，封装成 **OpenAI 兼容 API + 多账号池 + 可视化控制台**。

> 非官方项目，与玻尔 / 深势科技无关联；仅限自有账号学习与个人使用。
## 如果不正当使用导致封号，与本项目无关！本项目仅限学习使用 ##
## 特性

- **OpenAI 兼容**：`/v1/chat/completions`（流式 SSE / 非流式）、`/v1/models`、`/health`、`/pool`
- **完整协议**：多轮历史、system prompt 原样透传、`tools` 工具调用、图片输入、`reasoning_content`（并双写 `reasoning`）
- **7 个模型**（`deepseek-v4.1-flash` / `deepseek-v4-pro` / `kimi-k3` / `kimi-k3.1-pro` / `glm-5.4` / `glm-5.3-flash` / `qwen4-max`）
- **多账号池**：轮询、失败换号、冷却 / 摘除
- **brmToken 自动续期**：剩余 < 30 天自动换新 90 天 JWT；面板可手动续期
- **提示词改写**：`passthrough` / `append` / `custom`
- **限流**：全局 / 按模型 RPM（60s 滑动窗口）→ 429 + `Retry-After`
- **模型开关**：禁用模型从 `/v1/models` 隐藏并返回 404
- **控制台**：账号池、用量、监控（KPI / 柱状图 / 限流状态 / 请求日志）、模型、接入、任务、配置
- **浏览器登录**：内嵌玻尔官方登录页（扫码 / 手机号），登录后自动添加账号；也可手动粘贴 brmToken
- **任务中心**：每日任务 / 签到 / 首登 / 新手 / 学术写作 扫描与执行（随官方活动可用性）

## 目录

```
boer2api/
├── README.md
├── boer2api.md              # 详细文档 / 记忆文件（协议、部署、排障）
├── requirements.txt
├── gateway/
│   └── bohrium2api.py       # 网关本体（FastAPI，127.0.0.1:8791）
├── panel/
│   ├── panel_server.py      # 控制台后端（127.0.0.1:8793）
│   ├── bohrium_tasks.py     # 任务中心
│   ├── index.html           # 控制台前端（单文件）
│   └── login.html           # 浏览器登录页
└── deploy/
    ├── bohrium2api.service
    ├── bohrium2api-panel.service
    ├── nginx.example.conf
    └── env.example
```

## 快速开始

```bash
# 1) 目录与依赖（Python 3.12）
sudo mkdir -p /opt/bohrium2api/panel
# 把 gateway/bohrium2api.py 放 /opt/bohrium2api/
# 把 panel/* 放 /opt/bohrium2api/ 与 /opt/bohrium2api/panel/
python3 -m venv /opt/bohrium2api/venv
/opt/bohrium2api/venv/bin/pip install -r requirements.txt

# 2) 环境变量（/opt/bohrium2api/.env，chmod 600）
#    BOHRIUM2API_KEY=sk-bohrium-<随机串>
#    PANEL_PASSWORD=<控制台密码>

# 3) systemd
cp deploy/bohrium2api.service deploy/bohrium2api-panel.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now bohrium2api bohrium2api-panel

# 4) nginx 反代（参考 deploy/nginx.example.conf）+ HTTPS 证书

# 5) 使用
#    打开 https://<你的域名>/panel/  用 PANEL_PASSWORD 登录
#    账号池 → 「浏览器登录」扫码（或「添加账号」粘贴 brmToken）
```

## 客户端接入

```
Base URL : https://<你的域名>/v1
API Key  : BOHRIUM2API_KEY
Model    : deepseek-v4.1-flash 等 7 个
```

```bash
curl https://<你的域名>/v1/chat/completions \
  -H "Authorization: Bearer $BOHRIUM2API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"你好"}],"stream":false}'
```

## 工作原理（简述）

上游是玻尔 SciX 的 LLM 网关：

```
POST https://www.bohrium.com/bohrapi/v1/sigma-search/api/v1/scix/llm/chat/completions?tag=shrimp-brain-v2
Authorization: Bearer <brmToken>
X-Bohrium-Platform: web
x-scix-execution: base64url({"version":1,"storeId":...,"rootSessionId":...,"sessionId":...,"callId":...,
  "purpose":"agent","scenario":"local_agent","recoveryAttempt":0,"rootRunId":...,"runId":...,
  "sessionCreatedAt":"...","question":"..."})
```

完整协议、模型映射、配置项、排障经验见 **[boer2api.md](boer2api.md)**。

## 致谢

SciX LLM 协议与登录流程参考了社区 magpie 插件：
- [Yakap168/magpie-bohrium-scix](https://github.com/Yakap168/magpie-bohrium-scix)
- [Johorion/magpie-bohrium](https://github.com/Johorion/magpie-bohrium)
- [aqiu817/magpie-bohr](https://github.com/aqiu817/magpie-bohr)

## 免责声明

- 非官方项目，与玻尔 / 深势科技无关。
- 仅使用自己的账号；任务中心的部分自动化（活动上报）可能违反平台条款，风险自负。
- 上游接口与校验规则可能随时变化，失效时请更新代码或重新登录。
- 请勿提交 / 暴露 `bohrium_accounts.json`、`.env`、`usage.jsonl` 等含凭据或使用记录的文件。
