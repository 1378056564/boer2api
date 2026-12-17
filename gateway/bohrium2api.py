#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
bohrium2api —— 把多个 Bohrium（玻尔）账号聚合成一个 OpenAI 兼容网关
====================================================================

为什么需要它
------------
Bohrium 模型网关本身已经兼容 OpenAI，单账号只要一把 Key 就能直接调：
    https://open.bohrium.com/openapi/model-gateway/v1
但多个账号（多个 cpa_ 按量 Key / cpk_ 套餐 Key / 多个网页登录账号）需要
统一入口、额度汇总、失败换号、限流冷却。本服务做三件事：

    1. 账号池：直接收 api_key，或者收 portal_token / brmToken 自动换取 Key；
    2. 转发：/v1/chat/completions、/v1/responses、/v1/messages、embeddings 等
       原样转发上游，流式 SSE 直接透传；
    3. 治理：401/402/403 摘除/长冷却，429 按 Retry-After 冷却，5xx 短冷却，
       非流式与流式（输出前）自动换下一个账号，并记录用量。

上游
----
    Base URL  https://open.bohrium.com/openapi/model-gateway/v1
    鉴权      Authorization: Bearer <cpa_ / cpk_ / AccessKey>
    模型      GET /models
    对话      POST /chat/completions  (OpenAI Chat，支持 stream)
    其他      /responses /messages /embeddings /rerank ...
    余额      GET /billing/balance
    调用明细  GET /billing/requests

对外接口
--------
    GET  /v1/models                 聚合所有可用账号的模型目录
    POST /v1/chat/completions       普通 + 流式，失败自动换号
    POST /v1/*                      其余上游协议按路径透传
    GET  /health                    摘要（账号数、可用数、统计）
    GET  /pool                      账号池详情（需要 gateway key，若有配置）
    POST /admin/reload              重新加载账号文件
    POST /admin/refresh             刷新模型目录与余额

账号文件（默认 bohrium_accounts.json，已加入 .gitignore）
--------------------------------------------------------
JSON 对象 {"accounts":[...]} / JSON 数组 / JSONL / 纯文本一行一个 Key。
每个账号字段：
    name          账号备注（可选）
    api_key       已创建好的网关 Key（cpa_... / cpk_... / AccessKey）
    portal_token  玻尔登录 token 或 Cookie 里的 brmToken；没有 api_key 时用它
                  自动 reveal 套餐 Key 或按量 Key；api_key 401 时也会尝试刷新
    prefer_plan   portal_token 账号是否优先用有效月套餐的 Key
    key_id        指定门户里的某个按量 Key id（可选）
    enabled       false 可临时停用

启动
----
    export PYTHONUTF8=1 PYTHONIOENCODING=utf-8
    python bohrium2api.py --host 127.0.0.1 --port 8791 \
        --accounts-file bohrium_accounts.json --gateway-key sk-bohrium

    # 临时单 Key 调试
    python bohrium2api.py --port 8791 --key cpa_xxx

客户端：
    base_url = http://127.0.0.1:8791/v1
    api_key  = sk-bohrium（如果启动时传了 --gateway-key）
    model    = qwen3.8-flash / deepseek-v4.1-flash-1214 / ...
"""
from __future__ import annotations

import argparse
import base64
import hmac
import json
import os
import platform
import queue
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Iterable, Iterator
from urllib.parse import quote, urlparse

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

import requests
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.concurrency import run_in_threadpool

ROOT = Path(__file__).resolve().parent
DEFAULT_BASE = os.environ.get(
    "BOHRIUM_BASE_URL", "https://open.bohrium.com/openapi/model-gateway/v1")
DEFAULT_PORTAL = os.environ.get(
    "BOHRIUM_PORTAL_BASE", "https://coding-plan.dp.tech/portal-api")
DEFAULT_ACCOUNTS_FILE = ROOT / "bohrium_accounts.json"
DEFAULT_USAGE_LOG = ROOT / "results" / "bohrium2api_usage.jsonl"
DEFAULT_APP_BASE = os.environ.get("BOHRIUM_APP_BASE", "https://www.bohrium.com")
# 玻尔 SciX（App/科学空间）LLM 网关模型：对外模型名 -> (SciX 模型 id, 默认思考强度)
APP_MODEL_OPTIONS: dict[str, tuple[str, str]] = {
    "deepseek-v4.1-flash": ("dsflash-high", "high"),
    "deepseek-v4-pro": ("dspro-high", "high"),
    "kimi-k3": ("kimi-k3", "high"),
    "kimi-k3.1-pro": ("kimi-k3.1-pro", "high"),
    "glm-5.4": ("glm-5.4", "high"),
    "glm-5.3-flash": ("glm-5.3f", "high"),
    "qwen4-max": ("qwen4-max", "high"),
}
APP_NATIVE_MODELS = {"dsflash-high", "dspro-high", "kimi-k3", "kimi-k3.1-pro",
                     "glm-5.4", "glm-5.3f", "qwen4-max"}
APP_MODELS = set(APP_MODEL_OPTIONS)
_APP_STORE_ID = str(uuid.uuid4())

DEFAULT_GATEWAY_SETTINGS: dict[str, Any] = {
    "prompt_mode": "passthrough",   # passthrough | append | custom
    "prompt_text": "",
    "rate_limit_rpm": 0,            # 全局每分钟请求上限，0 = 不限
    "rate_limit_models": {},        # {"model": rpm}
    "disabled_models": [],          # 禁用的模型 id（从 /v1/models 隐藏并拒绝调用）
}
SETTINGS_FILE = Path(os.environ.get("BOHRIUM_SETTINGS_FILE", str(ROOT / "gateway_settings.json")))


def _disabled_models(settings: Any) -> set:
    d = settings.get("disabled_models") if isinstance(settings, dict) else None
    return {str(x) for x in d} if isinstance(d, list) else set()


def _apply_prompt_rules(body: dict, settings: dict) -> dict:
    """按 prompt_mode 改写 messages 里的 system：passthrough 不动 / append 追加 / custom 替换。"""
    mode = str(settings.get("prompt_mode") or "passthrough").strip().lower()
    text = str(settings.get("prompt_text") or "")
    msgs = body.get("messages") if isinstance(body, dict) else None
    if mode not in ("append", "custom") or not text.strip() or not isinstance(msgs, list):
        return body
    msgs2 = [m for m in msgs if isinstance(m, dict)]
    if mode == "custom":
        msgs2 = [m for m in msgs2 if m.get("role") not in ("system", "developer")]
        msgs2.insert(0, {"role": "system", "content": text})
    else:
        idx = 0
        for i, m in enumerate(msgs2):
            if m.get("role") in ("system", "developer"):
                idx = i + 1
        msgs2.insert(idx, {"role": "system", "content": text})
    out = dict(body)
    out["messages"] = msgs2
    return out

# 可以换号重试的状态
RETRYABLE_STATUS = {408, 409, 425, 429, 500, 502, 503, 504, 520, 521, 522, 523, 524, 529}
# 这些状态先冷却，之后再试；401/403 直接摘除
COOLDOWN_STATUS = RETRYABLE_STATUS | {402}
# 模型级错误：某个账号没这个模型的权限，换号，但不要冷却账号
MODEL_MISSING_CODES = {"model_not_found"}


def log(*args: Any) -> None:
    print(time.strftime("[%H:%M:%S]"), *args, flush=True)


def _first(d: dict[str, Any], names: tuple[str, ...]) -> Any:
    for n in names:
        if n in d and d[n] not in (None, ""):
            return d[n]
    return None


def looks_like_jwt(value: Any) -> bool:
    s = str(value or "").strip()
    parts = s.split(".")
    return len(parts) == 3 and parts[0].startswith("eyJ") and len(parts[2]) >= 16


def normalize_portal_base(value: str) -> str:
    base = str(value or "").strip().rstrip("/")
    if not base:
        return DEFAULT_PORTAL
    p = urlparse(base)
    path = p.path.rstrip("/")
    if path in ("", "/"):
        base = base + "/portal-api"
    return base


def _unwrap_data(payload: Any) -> Any:
    """门户/网关常见包装：{"data": {...}} 与直出对象都兼容。"""
    if isinstance(payload, dict) and isinstance(payload.get("data"), dict):
        return payload["data"]
    return payload


def _list_from(payload: Any, *keys: str) -> list[Any]:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for k in keys:
            if isinstance(payload.get(k), list):
                return payload[k]
        data = payload.get("data")
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            for k in keys:
                if isinstance(data.get(k), list):
                    return data[k]
            for v in data.values():
                if isinstance(v, list):
                    return v
    return []


def _extract_error(payload: Any, status: int | None = None) -> tuple[str, str]:
    """返回 (code, message)。兼容 OpenAI 包装 / 门户包装 / 纯文本。"""
    code = ""
    msg = ""
    if isinstance(payload, dict):
        err = payload.get("error")
        if isinstance(err, dict):
            code = str(err.get("code") or err.get("type") or "")
            msg = str(err.get("message") or "")
        elif isinstance(err, str):
            msg = err
        if not msg:
            msg = str(payload.get("message") or payload.get("msg") or "")
        if not code:
            code = str(payload.get("code") or "")
    elif isinstance(payload, str):
        msg = payload
    if not msg and status is not None:
        msg = f"HTTP {status}"
    return code, msg


def parse_json_or_text(text: str) -> Any:
    try:
        return json.loads(text)
    except Exception:
        return text


def parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except Exception:
        pass
    try:
        dt = parsedate_to_datetime(value)
        return max(0.0, dt.timestamp() - time.time())
    except Exception:
        return None


# --------------------------------------------------------------------------- #
# 账号
# --------------------------------------------------------------------------- #
@dataclass
class Account:
    index: int = 0
    name: str = ""
    api_key: str = ""
    portal_token: str = ""
    app_token: str = ""
    prefer_plan: bool = False
    portal_base: str = ""
    key_id: str = ""
    source: str = ""

    # 门户元数据
    user_id: str | None = None
    key_source: str = ""          # direct / portal-payg / portal-plan
    plan_id: str | None = None

    # 模型与余额
    models: set[str] = field(default_factory=set)
    models_checked_at: float = 0.0
    photon: float | None = None
    balance_cny: float | None = None
    balance_checked_at: float = 0.0

    # 运行态
    requests: int = 0
    ok_count: int = 0
    fail_count: int = 0
    fails_streak: int = 0
    active: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    dead: bool = False
    dead_reason: str = ""
    cooldown_until: float = 0.0
    last_status: int | str | None = None
    last_error: str = ""
    last_used: float = 0.0

    @property
    def tail(self) -> str:
        k = self.api_key or self.app_token or ""
        if len(k) <= 8:
            return "****"
        return k[-6:]

    @property
    def app_mode(self) -> bool:
        return bool(self.app_token)

    @property
    def label(self) -> str:
        if self.name:
            return self.name
        if self.user_id:
            return f"bohrium-{self.user_id}"
        if self.portal_token:
            return f"portal…{self.portal_token[-6:]}"
        return f"acct#{self.index}…{self.tail}"

    @property
    def has_credentials(self) -> bool:
        return bool(self.api_key or self.portal_token or self.app_token)

    def status(self) -> str:
        now = time.time()
        if self.dead:
            return "dead"
        if self.cooldown_until > now:
            return "cooling"
        if not self.api_key and not self.app_token:
            return "pending"
        return "ok"

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        return {
            "index": self.index,
            "name": self.label,
            "enabled": True,
            "status": self.status(),
            "has_api_key": bool(self.api_key),
            "has_portal_token": bool(self.portal_token),
            "has_app_token": bool(self.app_token),
            "app_mode": bool(self.app_token),
            "key_tail": self.tail if (self.api_key or self.app_token) else "",
            "key_source": self.key_source,
            "user_id": self.user_id,
            "plan_id": self.plan_id,
            "dead": self.dead,
            "dead_reason": self.dead_reason[:240],
            "cooldown_remaining_s": round(max(0.0, self.cooldown_until - now), 1),
            "models": len(self.models),
            "models_checked_at": self.models_checked_at or None,
            "photon": self.photon,
            "balance_cny": self.balance_cny,
            "requests": self.requests,
            "ok": self.ok_count,
            "fails": self.fail_count,
            "fails_streak": self.fails_streak,
            "active": self.active,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.prompt_tokens + self.completion_tokens,
            "last_status": self.last_status,
            "last_error": self.last_error[:240],
            "last_used": round(self.last_used, 3) if self.last_used else None,
        }


def _account_from_obj(obj: Any, source: str = "") -> Account | None:
    if isinstance(obj, str):
        s = obj.strip()
        if not s:
            return None
        if looks_like_jwt(s) or s.startswith("brm"):
            return Account(app_token=s, source=source)
        return Account(api_key=s, source=source)
    if not isinstance(obj, dict):
        return None
    if obj.get("enabled") is False:
        return None
    name = str(_first(obj, ("name", "label", "email", "account", "mail", "username")) or "").strip()
    raw_key = _first(obj, ("api_key", "key", "access_key", "inference_key", "bearer"))
    raw_token = _first(obj, ("portal_token", "brm_token", "brmToken", "portalToken", "cookie", "cookie_token", "token"))
    raw_app = _first(obj, ("app_token", "appToken", "scix_token", "scixToken", "brm_token", "brmToken"))
    api_key = str(raw_key or "").strip()
    portal_token = str(raw_token or "").strip()
    app_token = str(raw_app or "").strip()
    # 只出现 token 且长得像平台 JWT：当作登录 token，而不是推理 Key
    if api_key and looks_like_jwt(api_key) and not portal_token and not app_token:
        portal_token, api_key = api_key, ""
    # JWT 形式的门户令牌（brmToken）走 App 通道（光子计费）
    if portal_token and (looks_like_jwt(portal_token) or portal_token.startswith("brm")) and not app_token:
        app_token, portal_token = portal_token, ""
    if not api_key and not portal_token and not app_token:
        return None
    return Account(
        name=name,
        api_key=api_key,
        portal_token=portal_token,
        app_token=app_token,
        prefer_plan=bool(obj.get("prefer_plan") or obj.get("preferPlan") or False),
        portal_base=normalize_portal_base(str(obj.get("portal_base") or obj.get("portalBase") or "")) if (obj.get("portal_base") or obj.get("portalBase")) else "",
        key_id=str(obj.get("key_id") or obj.get("keyId") or "").strip(),
        source=source,
    )


def _parse_accounts_text(raw: str, source: str) -> list[Account]:
    out: list[Account] = []
    if not raw.strip():
        return out
    objects: list[Any] = []
    if raw.lstrip()[:1] in "[{":
        try:
            data = json.loads(raw)
        except Exception:
            data = None
        if isinstance(data, list):
            objects = data
        elif isinstance(data, dict):
            for key in ("accounts", "keys", "data", "items"):
                if isinstance(data.get(key), list):
                    objects = data[key]
                    break
            else:
                objects = [data]
    if objects:
        for o in objects:
            a = _account_from_obj(o, source)
            if a:
                out.append(a)
        return out
    for line in raw.splitlines():
        line = line.strip().rstrip(",")
        if not line or line.startswith(("#", "//")):
            continue
        if line.startswith("{"):
            try:
                o = json.loads(line)
            except Exception:
                continue
            a = _account_from_obj(o, source)
        else:
            a = _account_from_obj(line, source)
        if a:
            out.append(a)
    return out


def load_accounts(paths: Iterable[Path], direct_keys: Iterable[str] = ()) -> list[Account]:
    out: list[Account] = []
    seen_keys: set[str] = set()
    seen_tokens: set[str] = set()

    def add(a: Account | None) -> None:
        if not a:
            return
        tok = a.app_token or a.portal_token
        if a.api_key and a.api_key in seen_keys:
            return
        if not a.api_key and tok and tok in seen_tokens:
            return
        if tok:
            seen_tokens.add(tok)
        if a.api_key:
            seen_keys.add(a.api_key)
        a.index = len(out)
        out.append(a)

    for p in paths:
        if not p:
            continue
        p = Path(p)
        if not p.exists():
            continue
        try:
            raw = p.read_text(encoding="utf-8", errors="replace")
        except Exception as e:
            log(f"[accounts] 读取 {p} 失败: {e}")
            continue
        for a in _parse_accounts_text(raw, str(p)):
            add(a)

    for raw in direct_keys:
        for piece in str(raw).replace(" ", ",").split(","):
            piece = piece.strip()
            if piece:
                add(_account_from_obj(piece, "cli"))

    for i, a in enumerate(out):
        a.index = i
    return out


# --------------------------------------------------------------------------- #
# 门户：brmToken -> 模型网关 Key
# --------------------------------------------------------------------------- #
class PortalError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def portal_request(base: str, token: str, method: str, path: str,
                   body: Any = None, timeout: float = 20.0) -> Any:
    base = normalize_portal_base(base)
    url = f"{base.rstrip('/')}/{path.lstrip('/')}"
    headers = {"Accept": "application/json", "X-Bohrium-Token": token}
    if body is not None:
        headers["Content-Type"] = "application/json"
    try:
        r = requests.request(method, url, headers=headers,
                             json=body if body is not None else None,
                             timeout=timeout)
    except Exception as e:
        raise PortalError(0, f"门户网络错误: {type(e).__name__}: {str(e)[:160]}")
    data = parse_json_or_text(r.text) if r.content else {}
    if r.status_code >= 400:
        code, msg = _extract_error(data, r.status_code)
        raise PortalError(r.status_code, msg or f"门户 HTTP {r.status_code}")
    return data


def _active_plans(overview: dict[str, Any]) -> list[dict[str, Any]]:
    plans = overview.get("plans") if isinstance(overview, dict) else None
    if not isinstance(plans, list):
        return []
    now = time.time()
    usable: list[dict[str, Any]] = []
    for plan in plans:
        if not isinstance(plan, dict):
            continue
        status = str(plan.get("status") or "").lower()
        if status and status != "active":
            continue
        exp = plan.get("expires_at") or plan.get("expiresAt")
        if exp:
            try:
                ts = float(exp)
                if ts > 1e12:
                    ts /= 1000.0
                if ts <= now:
                    continue
            except Exception:
                pass
        remaining = plan.get("remaining")
        try:
            if remaining is not None and float(remaining) <= 0:
                continue
        except Exception:
            pass
        usable.append(plan)
    return usable


# --------------------------------------------------------------------------- #
# 账号池
# --------------------------------------------------------------------------- #
class AccountPool:
    def __init__(self, accounts: list[Account], cooldown_base: float = 5.0,
                 cooldown_cap: float = 300.0) -> None:
        self.accounts = accounts
        self.cooldown_base = cooldown_base
        self.cooldown_cap = cooldown_cap
        self._lock = threading.RLock()
        self._cursor = 0

    def pick(self, model: str | None = None,
             exclude: set[int] | None = None) -> Account | None:
        exclude = exclude or set()
        with self._lock:
            n = len(self.accounts)
            if n == 0:
                return None
            now = time.time()
            for i in range(n):
                idx = (self._cursor + i) % n
                a = self.accounts[idx]
                if idx in exclude:
                    continue
                if a.dead or a.cooldown_until > now or not (a.api_key or a.app_token):
                    continue
                if model and a.models and model not in a.models:
                    continue
                self._cursor = (idx + 1) % n
                return a
            return None

    def has_live(self) -> bool:
        now = time.time()
        with self._lock:
            return any(not a.dead and a.cooldown_until <= now and (a.api_key or a.app_token)
                       for a in self.accounts)

    def nearest_ready_in(self) -> float:
        with self._lock:
            now = time.time()
            waits = [a.cooldown_until - now for a in self.accounts
                     if not a.dead and (a.api_key or a.app_token) and a.cooldown_until > now]
            if any(not a.dead and (a.api_key or a.app_token) and a.cooldown_until <= now for a in self.accounts):
                return 0.0
        return max(0.0, min(waits)) if waits else 0.0

    def mark_begin(self, a: Account) -> None:
        with self._lock:
            a.requests += 1
            a.active += 1
            a.last_used = time.time()

    def end_attempt(self, a: Account) -> None:
        with self._lock:
            a.active = max(0, a.active - 1)

    def mark_ok(self, a: Account, status: int = 200) -> None:
        with self._lock:
            a.ok_count += 1
            a.fails_streak = 0
            a.last_status = status
            a.last_error = ""
            a.cooldown_until = 0.0

    def add_usage(self, a: Account, prompt_tokens: int, completion_tokens: int) -> None:
        with self._lock:
            a.prompt_tokens += max(0, int(prompt_tokens or 0))
            a.completion_tokens += max(0, int(completion_tokens or 0))

    def note_model_missing(self, a: Account, model: str) -> None:
        with self._lock:
            a.models.discard(model)
            a.last_status = 404
            a.last_error = f"model_not_found: {model}"
            a.last_used = time.time()

    def mark_fail(self, a: Account, status: int | None, err: str,
                  retry_after: float | None = None) -> tuple[bool, float]:
        """返回 (是否摘除, 冷却秒数)。"""
        with self._lock:
            a.fail_count += 1
            a.fails_streak += 1
            a.last_status = status if status is not None else "ERR"
            a.last_error = (err or "")[:500]
            a.last_used = time.time()
            if status in (401, 403):
                a.dead = True
                a.dead_reason = f"HTTP {status}: {(err or '')[:180]}"
                a.cooldown_until = 0.0
                return True, 0.0
            now = time.time()
            if status == 402:
                cd = 21600.0
            elif retry_after is not None and retry_after > 0:
                cd = min(max(retry_after, 1.0), max(self.cooldown_cap, 3600.0))
            else:
                cd = min(self.cooldown_base * (2 ** (max(1, a.fails_streak) - 1)),
                         self.cooldown_cap)
            a.cooldown_until = now + cd
            return False, cd

    def add_missing(self, fresh: list[Account]) -> int:
        with self._lock:
            have_keys = {a.api_key for a in self.accounts if a.api_key}
            have_tokens = {a.portal_token or a.app_token for a in self.accounts
                           if (a.portal_token or a.app_token)}
            added = 0
            for a in fresh:
                tok = a.portal_token or a.app_token
                if a.api_key and a.api_key in have_keys:
                    continue
                if not a.api_key and tok and tok in have_tokens:
                    continue
                a.index = len(self.accounts)
                self.accounts.append(a)
                if a.api_key:
                    have_keys.add(a.api_key)
                if tok:
                    have_tokens.add(tok)
                added += 1
            return added

    def reset_dead(self) -> int:
        n = 0
        with self._lock:
            for a in self.accounts:
                if a.dead:
                    a.dead = False
                    a.dead_reason = ""
                    a.cooldown_until = 0.0
                    a.fails_streak = 0
                    n += 1
        return n

    def reset_cooldown(self) -> dict:
        """清掉所有账号的冷却（含失败计数），并复活 dead 账号。"""
        cleared = 0
        revived = 0
        with self._lock:
            now = time.time()
            for a in self.accounts:
                if a.cooldown_until > now:
                    cleared += 1
                a.cooldown_until = 0.0
                a.fails_streak = 0
                if a.dead:
                    a.dead = False
                    a.dead_reason = ""
                    revived += 1
        return {"cooling_cleared": cleared, "dead_cleared": revived}

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            items = [a.snapshot() for a in self.accounts]
        return {
            "count": len(items),
            "alive": sum(1 for x in items if x["status"] in ("ok", "pending")),
            "ok": sum(1 for x in items if x["status"] == "ok"),
            "cooling": sum(1 for x in items if x["status"] == "cooling"),
            "dead": sum(1 for x in items if x["status"] == "dead"),
            "active": sum(x["active"] for x in items),
            "photon_sum": sum(x["photon"] for x in items if isinstance(x.get("photon"), (int, float))),
            "balance_cny_sum": round(sum(x["balance_cny"] for x in items
                                         if isinstance(x.get("balance_cny"), (int, float))), 4),
            "tokens": {
                "prompt": sum(x["prompt_tokens"] for x in items),
                "completion": sum(x["completion_tokens"] for x in items),
                "total": sum(x["total_tokens"] for x in items),
            },
            "accounts": items,
        }



# --------------------------------------------------------------------------- #
# 玻尔 App / 网页通道（sb-cloud）：brmToken 走光子
# --------------------------------------------------------------------------- #
class _AppResponse:
    """够用的 requests.Response 替身：供 open_upstream / proxy_post 统一处理。"""

    def __init__(self, status_code: int, content: bytes = b"", headers: dict[str, str] | None = None,
                 stream_factory: Any = None) -> None:
        self.status_code = status_code
        self._content = content
        self._stream_factory = stream_factory
        self._closed = False
        h = {"content-type": "application/json"}
        if headers:
            h.update({k.lower(): v for k, v in headers.items()})
        self.headers = requests.structures.CaseInsensitiveDict(h)

    @property
    def content(self) -> bytes:
        if self._stream_factory is not None:
            fac = self._stream_factory
            self._stream_factory = None
            self._content = b"".join(fac())
        return self._content or b""

    def iter_content(self, chunk_size: int | None = None):
        if self._stream_factory is not None:
            fac = self._stream_factory
            self._stream_factory = None
            for chunk in fac():
                yield chunk
        elif self._content:
            yield self._content

    def close(self) -> None:
        self._closed = True


def _app_error(status: int, message: str, code: str = "upstream_error",
               err_type: str = "server_error") -> _AppResponse:
    body = json.dumps({"error": {"message": message, "type": err_type, "code": code}},
                      ensure_ascii=False).encode("utf-8")
    return _AppResponse(status, body)


def _app_content_text(c: Any) -> str:
    if isinstance(c, str):
        return c
    if isinstance(c, list):
        parts: list[str] = []
        for x in c:
            if isinstance(x, dict):
                if x.get("type") in ("text", "input_text") and isinstance(x.get("text"), str):
                    parts.append(x["text"])
            elif isinstance(x, str):
                parts.append(x)
        return "\n".join(parts)
    return ""


def _app_messages_text(messages: Any) -> str:
    """把 OpenAI messages 压成 sb-cloud 的单段 text：system 在前，最后一条 user 在后。"""
    sys_parts: list[str] = []
    user_text = ""
    if isinstance(messages, list):
        for m in messages:
            if not isinstance(m, dict):
                continue
            role = m.get("role")
            if role in ("system", "developer"):
                t = _app_content_text(m.get("content")).strip()
                if t:
                    sys_parts.append(t)
            elif role == "user":
                t = _app_content_text(m.get("content")).strip()
                if t:
                    user_text = t
    if not user_text:
        return ""
    if sys_parts:
        return "\n\n".join(sys_parts) + "\n\n" + user_text
    return user_text


def _app_sb_headers(token: str, stream: bool = False) -> dict[str, str]:
    try:
        ua = f"pi ({sys.platform} {platform.release()}; {platform.machine()})"
    except Exception:
        ua = "pi (linux)"
    return {
        "authorization": f"Bearer {token}",
        "accept": "text/event-stream, application/json" if stream else "application/json, text/event-stream",
        "content-type": "application/json",
        "origin": "https://www.bohrium.com",
        "referer": "https://www.bohrium.com/assets",
        "originator": "pi",
        "user-agent": ua,
        "openai-beta": "responses=experimental",
    }


def _app_iter_sse(resp: Any):
    """yield (event, data) from a text/event-stream requests response."""
    ev = ""
    data_lines: list[str] = []
    for raw in resp.iter_lines(decode_unicode=False):
        if raw is None:
            continue
        line = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
        if line == "":
            if data_lines:
                yield ev, "\n".join(data_lines)
            ev = ""
            data_lines = []
            continue
        if line.startswith("event:"):
            ev = line[6:].strip()
        elif line.startswith("data:"):
            data_lines.append(line[5:].strip())
    if data_lines:
        yield ev, "\n".join(data_lines)



def _app_last_user_text(messages: Any) -> str:
    if not isinstance(messages, list):
        return ""
    for m in reversed(messages):
        if isinstance(m, dict) and m.get("role") == "user":
            t = _app_content_text(m.get("content")).strip()
            if t:
                return t
    return ""


def _app_effort(payload: dict) -> str:
    raw = str(payload.get("reasoning_effort") or payload.get("reasoningEffort") or "").strip().lower()
    if not raw:
        return ""
    if raw in ("minimal", "low", "off", "none"):
        return "low"
    if raw in ("max", "xhigh"):
        return "max"
    return "high"


def _app_dual_reasoning(obj: dict) -> None:
    """把 reasoning_content 同步双写到 reasoning（兼容更多客户端 SDK）。"""
    if not isinstance(obj, dict):
        return
    for ch in obj.get("choices") or []:
        if not isinstance(ch, dict):
            continue
        for key in ("message", "delta"):
            m = ch.get(key)
            if isinstance(m, dict) and isinstance(m.get("reasoning_content"), str) \
                    and not m.get("reasoning"):
                m["reasoning"] = m["reasoning_content"]


def _app_scix_headers(token: str, question: str, stream: bool) -> dict[str, str]:
    now = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())
    h = {
        "version": 1,
        "storeId": _APP_STORE_ID,
        "rootSessionId": str(uuid.uuid4()),
        "sessionId": str(uuid.uuid4()),
        "callId": str(uuid.uuid4()),
        "purpose": "agent",
        "scenario": "local_agent",
        "recoveryAttempt": 0,
        "rootRunId": str(uuid.uuid4()),
        "runId": str(uuid.uuid4()),
        "sessionCreatedAt": now,
        "question": (question or "")[:512],
    }
    ctx = base64.urlsafe_b64encode(
        json.dumps(h, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).decode("ascii").rstrip("=")
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "text/event-stream" if stream else "application/json",
        "X-Bohrium-Platform": "web",
        "User-Agent": "Mozilla/5.0 magpie-bohr",
        "traceparent": "00-" + uuid.uuid4().hex + "-" + uuid.uuid4().hex[:16] + "-01",
        "x-scix-execution": ctx,
    }


# --------------------------------------------------------------------------- #
# 网关
# --------------------------------------------------------------------------- #
class PoolError(Exception):
    def __init__(self, status: int, message: str, *, code: str = "pool_exhausted",
                 error_type: str = "server_error", attempts: list[dict[str, Any]] | None = None,
                 retry_after: float = 0.0, pool: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.code = code
        self.error_type = error_type
        self.attempts = attempts or []
        self.retry_after = retry_after
        self.pool = pool or {}


class Gateway:
    def __init__(self, pool: AccountPool, accounts_paths: list[Path], base_url: str,
                 portal_base: str, gateway_key: str = "", max_attempts: int = 3,
                 timeout: float = 600.0, usage_log: Path | None = DEFAULT_USAGE_LOG,
                 models_ttl: float = 300.0, balance_ttl: float = 60.0) -> None:
        self.pool = pool
        self.accounts_paths = accounts_paths
        self.base_url = base_url.rstrip("/")
        self.app_base = DEFAULT_APP_BASE.rstrip("/")
        self.portal_base = normalize_portal_base(portal_base)
        self.gateway_key = gateway_key
        self.max_attempts = max(1, max_attempts)
        self.timeout = timeout
        self.usage_log = usage_log
        self.models_ttl = models_ttl
        self.balance_ttl = balance_ttl
        self._sig: list[tuple[str, int, int]] = []
        self._reload_lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._resolve_lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._log_lock = threading.Lock()
        self.stats = {"requests": 0, "ok": 0, "fail": 0, "stream": 0, "attempts": 0}
        self._sig = self._file_sig()
        self.settings_path = SETTINGS_FILE
        self._settings: dict[str, Any] = dict(DEFAULT_GATEWAY_SETTINGS)
        self._settings_sig: tuple[int, int] | None = None
        self._rl_lock = threading.Lock()
        self._rl_hits: dict[str, list[float]] = {}
        self._app_http = requests.Session()  # keep-alive：复用 TCP/TLS 连接，省去每次握手
        self.get_settings()

    # -- 网关设置（提示词改写 / 限流 / 模型禁用）-------------------------------
    def get_settings(self) -> dict[str, Any]:
        try:
            st = self.settings_path.stat()
            sig = (st.st_mtime_ns, st.st_size)
        except OSError:
            sig = None
        if sig != self._settings_sig:
            self._settings_sig = sig
            merged = dict(DEFAULT_GATEWAY_SETTINGS)
            if sig is not None:
                try:
                    d = json.loads(self.settings_path.read_text("utf-8"))
                    if isinstance(d, dict):
                        merged.update(d)
                except Exception as e:
                    log(f"[settings] 读取失败: {e}")
            self._settings = merged
        return self._settings

    def check_rate_limit(self, model: str | None) -> tuple[bool, int]:
        s = self.get_settings()
        try:
            rpm_global = int(s.get("rate_limit_rpm") or 0)
        except Exception:
            rpm_global = 0
        rpm_model = 0
        per = s.get("rate_limit_models")
        if isinstance(per, dict) and model:
            try:
                rpm_model = int(per.get(model) or 0)
            except Exception:
                rpm_model = 0
        if rpm_global <= 0 and rpm_model <= 0:
            return True, 0
        now = time.time()
        with self._rl_lock:
            all_hits = self._rl_hits.setdefault("_all", [])
            all_hits[:] = [t for t in all_hits if now - t < 60.0]
            if rpm_global > 0 and len(all_hits) >= rpm_global:
                return False, max(1, int(60 - (now - all_hits[0])) + 1)
            mhits = None
            if rpm_model > 0 and model:
                mhits = self._rl_hits.setdefault("m:" + model, [])
                mhits[:] = [t for t in mhits if now - t < 60.0]
                if len(mhits) >= rpm_model:
                    return False, max(1, int(60 - (now - mhits[0])) + 1)
            all_hits.append(now)
            if mhits is not None:
                mhits.append(now)
        return True, 0

    # -- 池文件热加载 ---------------------------------------------------------
    def _file_sig(self) -> list[tuple[str, int, int]]:
        sig = []
        for p in self.accounts_paths:
            try:
                st = p.stat()
                sig.append((str(p), st.st_mtime_ns, st.st_size))
            except OSError:
                sig.append((str(p), 0, 0))
        return sig

    def reload_if_changed(self) -> int:
        with self._reload_lock:
            sig = self._file_sig()
            if sig == self._sig:
                return 0
            self._sig = sig
            if not self.accounts_paths:
                return 0
            try:
                fresh = load_accounts(self.accounts_paths)
            except Exception as e:
                log(f"[reload] 解析账号文件失败: {type(e).__name__}: {e}")
                return 0
            added = self.pool.add_missing(fresh)
            if added:
                log(f"[reload] 新增 {added} 个账号，当前共 {len(self.pool.accounts)}")
            return added

    def reload_hard(self) -> int:
        """按账号文件重建账号池（用于面板增删/启停账号），相同凭据保留运行统计。"""
        with self._reload_lock:
            self._sig = self._file_sig()
            fresh = load_accounts(self.accounts_paths)
            old = {a.api_key or a.portal_token: a for a in self.pool.accounts}
            keep = ("models", "models_checked_at", "photon", "balance_cny", "balance_checked_at",
                    "requests", "ok_count", "fail_count", "fails_streak", "prompt_tokens",
                    "completion_tokens", "dead", "dead_reason", "cooldown_until",
                    "last_status", "last_error", "last_used", "user_id", "key_source", "plan_id")
            for a in fresh:
                prev = old.pop(a.api_key or a.portal_token, None)
                if prev is not None:
                    for k in keep:
                        setattr(a, k, getattr(prev, k))
            with self.pool._lock:
                self.pool.accounts = fresh
                self.pool._cursor = 0
            log(f"[reload] hard reload: {len(fresh)} account(s)")
            return len(fresh)

    def _gateway_auth_ok(self, req: Request) -> bool:
        if not self.gateway_key:
            return True
        hdr = req.headers.get("authorization", "")
        token = hdr[7:].strip() if hdr.lower().startswith("bearer ") else ""
        if not token:
            token = (req.headers.get("x-api-key") or "").strip()
        return bool(token) and hmac.compare_digest(token, self.gateway_key)

    def auth_error(self) -> JSONResponse:
        return JSONResponse(
            status_code=401,
            content={"error": {
                "message": "invalid gateway key",
                "type": "invalid_request_error",
                "code": "invalid_api_key",
            }},
        )

    # -- 统计与日志 -----------------------------------------------------------
    def record(self, rec: dict[str, Any]) -> None:
        with self._stats_lock:
            self.stats["requests"] += 1
            if rec.get("ok"):
                self.stats["ok"] += 1
            else:
                self.stats["fail"] += 1
            if rec.get("stream"):
                self.stats["stream"] += 1
            self.stats["attempts"] += int(rec.get("attempts") or 1)
        if not self.usage_log:
            return
        rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"), **rec}
        with self._log_lock:
            try:
                self.usage_log.parent.mkdir(parents=True, exist_ok=True)
                with self.usage_log.open("a", encoding="utf-8") as f:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            except Exception as e:
                log(f"[usage] 写日志失败: {e}")

    def stats_snapshot(self) -> dict[str, Any]:
        with self._stats_lock:
            return dict(self.stats)

    # -- 门户 token -> Key ----------------------------------------------------
    def resolve_portal_key(self, a: Account, force: bool = False) -> tuple[bool, str]:
        if not a.portal_token:
            return False, "没有 portal_token"
        base = a.portal_base or self.portal_base
        with self._resolve_lock:
            if a.api_key and not force:
                return True, ""
            try:
                overview_raw = portal_request(base, a.portal_token, "GET", "overview")
                overview = _unwrap_data(overview_raw)
                if not isinstance(overview, dict):
                    overview = {}
                if overview.get("user_id") not in (None, ""):
                    a.user_id = str(overview.get("user_id"))
                balances = overview.get("balances") if isinstance(overview.get("balances"), dict) else {}
                try:
                    if balances.get("photon") is not None:
                        a.photon = float(balances.get("photon"))
                    if balances.get("balance_cny") is not None:
                        a.balance_cny = float(balances.get("balance_cny"))
                    elif balances.get("balance") is not None:
                        a.balance_cny = float(balances.get("balance"))
                    if a.photon is not None or a.balance_cny is not None:
                        a.balance_checked_at = time.time()
                except Exception:
                    pass

                plans = _active_plans(overview)
                last_err = "当前账号没有可用的 API Key 或有效套餐"

                def set_key(key: str, key_source: str, plan_id: str | None = None) -> None:
                    a.api_key = str(key).strip()
                    a.key_source = key_source
                    a.plan_id = plan_id
                    a.dead = False
                    a.dead_reason = ""
                    a.cooldown_until = 0.0
                    a.models = set()
                    a.models_checked_at = 0.0

                def try_plans() -> bool:
                    nonlocal last_err
                    for plan in plans:
                        pid = plan.get("id") or plan.get("plan_id") or plan.get("planId")
                        if pid in (None, ""):
                            continue
                        try:
                            res = portal_request(
                                base, a.portal_token, "POST",
                                f"plans/{quote(str(pid), safe='')}/key/reveal", body={})
                            rd = _unwrap_data(res) if isinstance(res, dict) else {}
                            key = rd.get("key") if isinstance(rd, dict) else None
                            if not key and isinstance(res, dict):
                                key = res.get("key")
                            if key:
                                set_key(key, "portal-plan", str(pid))
                                return True
                        except PortalError as e:
                            last_err = e.message
                            if e.status in (401, 403):
                                raise
                    return False

                def try_payg() -> bool:
                    nonlocal last_err
                    res = portal_request(base, a.portal_token, "GET", "api-keys")
                    entries = _list_from(res, "data", "keys", "items")
                    entry = None
                    if a.key_id:
                        entry = next((x for x in entries if isinstance(x, dict)
                                      and str(x.get("id") or x.get("keyId") or "") == a.key_id), None)
                    if entry is None:
                        entry = next((x for x in entries if isinstance(x, dict)
                                      and x.get("payment_method") == "photon_only"), None)
                    if entry is None:
                        entry = next((x for x in entries if isinstance(x, dict) and (x.get("id") or x.get("keyId"))), None)
                    if entry is None:
                        return False
                    kid = entry.get("id") or entry.get("keyId")
                    if kid in (None, ""):
                        return False
                    rr = portal_request(base, a.portal_token, "POST",
                                        f"api-keys/{quote(str(kid), safe='')}/reveal", body={})
                    rd = _unwrap_data(rr) if isinstance(rr, dict) else {}
                    key = rd.get("key") if isinstance(rd, dict) else None
                    if not key and isinstance(rr, dict):
                        key = rr.get("key")
                    if key:
                        set_key(key, "portal-payg")
                        return True
                    return False

                try:
                    if a.prefer_plan and plans and try_plans():
                        pass
                    else:
                        try:
                            if not try_payg():
                                last_err = "门户没有返回可用的按量 Key"
                        except PortalError:
                            raise
                        if not a.api_key and plans:
                            try_plans()
                    if not a.api_key:
                        raise PortalError(404, last_err)
                    log(f"[portal] {a.label} 已获取 {a.key_source} key …{a.tail}")
                    return True, ""
                except PortalError as e:
                    if e.status in (401, 403):
                        a.dead = True
                        a.dead_reason = f"portal token invalid: {e.message[:180]}"
                    return False, e.message
            except PortalError as e:
                if e.status in (401, 403):
                    a.dead = True
                    a.dead_reason = f"portal token invalid: {e.message[:180]}"
                return False, e.message
            except Exception as e:
                return False, f"{type(e).__name__}: {str(e)[:180]}"

    def resolve_pending_portal_accounts(self) -> int:
        n = 0
        for a in list(self.pool.accounts):
            if a.portal_token and not a.api_key and not a.app_token and not a.dead:
                ok, _err = self.resolve_portal_key(a)
                if ok:
                    n += 1
        return n

    # -- 模型目录/余额刷新 ----------------------------------------------------
    def _refresh_balance_portal(self, a: Account) -> None:
        try:
            r = requests.get("https://token.bohrium.com/portal-api/overview",
                             headers={"x-bohrium-token": a.app_token, "accept": "application/json"},
                             timeout=(10, 20))
            if r.status_code != 200:
                return
            d = _unwrap_data(r.json())
            if not isinstance(d, dict):
                return
            b = d.get("balances") if isinstance(d.get("balances"), dict) else {}
            if b.get("photon") is not None:
                a.photon = float(b.get("photon"))
            v = b.get("balance_cny", b.get("balance"))
            if v is not None:
                a.balance_cny = float(v)
            a.balance_checked_at = time.time()
            if d.get("user_id") is not None:
                a.user_id = str(d.get("user_id"))
        except Exception:
            pass

    def _refresh_balance(self, a: Account) -> None:
        if not a.api_key:
            if a.app_token:
                self._refresh_balance_portal(a)
            return
        try:
            r = requests.get(
                f"{self.base_url}/billing/balance",
                headers={"Authorization": f"Bearer {a.api_key}", "Accept": "application/json"},
                timeout=(10, 30),
            )
            if r.status_code == 200:
                d = _unwrap_data(r.json())
                if isinstance(d, dict):
                    if d.get("photon") is not None:
                        try:
                            a.photon = float(d.get("photon"))
                        except Exception:
                            pass
                    val = d.get("balance_cny", d.get("balance"))
                    if val is not None:
                        try:
                            a.balance_cny = float(val)
                        except Exception:
                            pass
                    a.balance_checked_at = time.time()
        except Exception:
            pass

    def refresh_models(self, a: Account, force: bool = False, _allow_refresh: bool = True) -> bool:
        if a.app_mode:
            with self.pool._lock:
                a.models = set(APP_MODELS)
                a.models_checked_at = time.time()
            self.pool.mark_ok(a, 200)
            self._refresh_balance(a)
            return True
        if not a.api_key:
            ok, _ = self.resolve_portal_key(a)
            if not ok:
                return False
        now = time.time()
        if not force and a.models_checked_at and now - a.models_checked_at < self.models_ttl:
            if now - a.balance_checked_at >= self.balance_ttl:
                self._refresh_balance(a)
            return True
        try:
            r = requests.get(
                f"{self.base_url}/models",
                headers={"Authorization": f"Bearer {a.api_key}", "Accept": "application/json"},
                timeout=(10, 40),
            )
        except Exception as e:
            err = f"{type(e).__name__}: {str(e)[:160]}"
            self.pool.mark_fail(a, None, err)
            return False

        if r.status_code == 200:
            try:
                data = r.json()
                items = data.get("data") if isinstance(data, dict) else []
                ids = {str(m.get("id")) for m in (items or [])
                       if isinstance(m, dict) and m.get("id")}
            except Exception as e:
                log(f"[models] {a.label} 解析失败: {e}")
                return False
            with self.pool._lock:
                a.models = ids
                a.models_checked_at = time.time()
            self.pool.mark_ok(a, 200)
            self._refresh_balance(a)
            return True

        body = r.text[:600] if r.content else ""
        code, msg = _extract_error(parse_json_or_text(body), r.status_code)
        # 门户 token 账号遇到 401/403：尝试重新 reveal 一次
        if r.status_code in (401, 403) and a.portal_token and _allow_refresh:
            ok, err = self.resolve_portal_key(a, force=True)
            if ok:
                return self.refresh_models(a, force=True, _allow_refresh=False)
            body = body or err
        self.pool.mark_fail(a, r.status_code, body or msg,
                            parse_retry_after(r.headers.get("retry-after")))
        log(f"[models] {a.label} -> HTTP {r.status_code} {(msg or body)[:140]}")
        return False

    def refresh_models_for_all(self, force: bool = False) -> dict[str, int]:
        self.resolve_pending_portal_accounts()
        out = {"checked": 0, "ok": 0, "failed": 0}
        with self._refresh_lock:
            now = time.time()
            for a in list(self.pool.accounts):
                if a.dead:
                    continue
                stale = force or not a.models_checked_at or (now - a.models_checked_at >= self.models_ttl)
                if not stale:
                    if now - a.balance_checked_at >= self.balance_ttl:
                        self._refresh_balance(a)
                    continue
                out["checked"] += 1
                if self.refresh_models(a, force=force):
                    out["ok"] += 1
                else:
                    out["failed"] += 1
        return out

    def ensure_model_support(self, model: str | None) -> None:
        # portal_token-only 账号先换成 Key，才能参与模型目录与选号
        self.resolve_pending_portal_accounts()
        if not model:
            return
        now = time.time()
        with self.pool._lock:
            live = [a for a in self.pool.accounts
                    if (a.api_key or a.app_token) and not a.dead and a.cooldown_until <= now]
            if not live:
                live = []
            if any(model in a.models for a in live):
                return
            if any(not a.models for a in live) or any(
                    not a.models_checked_at or now - a.models_checked_at >= self.models_ttl for a in live):
                pass
            else:
                return
        if not live:
            self.resolve_pending_portal_accounts()
            with self.pool._lock:
                live = [a for a in self.pool.accounts
                        if (a.api_key or a.app_token) and not a.dead and a.cooldown_until <= now]
        if live:
            self.refresh_models_for_all(force=False)

    def aggregate_models(self) -> dict[str, Any]:
        merged: dict[str, dict[str, Any]] = {}
        owner_count: dict[str, int] = {}
        now = time.time()
        _disabled = _disabled_models(self.get_settings())
        with self.pool._lock:
            accounts = list(self.pool.accounts)
        for a in accounts:
            if a.dead or not (a.api_key or a.app_token):
                continue
            if a.models and now - a.models_checked_at > self.models_ttl:
                self.refresh_models(a, force=False)
            # 这里只做一次目录请求；上面 refresh_models 已更新 a.models
            if not a.models:
                continue
            for mid in sorted(a.models):
                if mid in _disabled:
                    continue
                owner_count[mid] = owner_count.get(mid, 0) + 1
                if mid not in merged:
                    merged[mid] = {
                        "id": mid,
                        "object": "model",
                        "created": 0,
                        "owned_by": "bohrium2api",
                    }
        data = []
        for mid in sorted(merged):
            m = merged[mid]
            m["available_accounts"] = owner_count[mid]
            data.append(m)
        if not data:
            # 没有任何账号模型时，尝试拉一次再聚合
            self.refresh_models_for_all(force=True)
            with self.pool._lock:
                accounts = list(self.pool.accounts)
            owner_count = {}
            merged = {}
            for a in accounts:
                if a.dead or not (a.api_key or a.app_token) or not a.models:
                    continue
                for mid in sorted(a.models):
                    if mid in _disabled:
                        continue
                    owner_count[mid] = owner_count.get(mid, 0) + 1
                    merged.setdefault(mid, {"id": mid, "object": "model", "created": 0,
                                             "owned_by": "bohrium2api"})
            data = []
            for mid in sorted(merged):
                m = merged[mid]
                m["available_accounts"] = owner_count[mid]
                data.append(m)
        return {"object": "list", "data": data, "has_more": False}

    # -- 选号与上游请求 -------------------------------------------------------
    @staticmethod
    def _forward_headers(req_headers: Any) -> dict[str, str]:
        wanted = {
            "anthropic-version", "anthropic-beta", "openai-beta",
            "x-model-session-id", "x-title", "http-referer",
            "x-stainless-lang", "x-stainless-package-version", "x-stainless-os",
            "x-stainless-arch", "x-stainless-runtime", "x-stainless-runtime-version",
            "x-stainless-retry-count", "x-stainless-timeout",
        }
        out: dict[str, str] = {}
        for k, v in req_headers.items():
            if k.lower() in wanted and v:
                out[k] = v
        return out

    # -- App 通道（SciX LLM 网关，光子计费）----------------------------------
    def app_chat(self, a: Account, path: str, payload: Any, stream: bool,
                 model: str | None = None) -> _AppResponse:
        p = path.strip("/")
        if p not in ("chat/completions",):
            return _app_error(400, "app-mode account supports only /v1/chat/completions",
                              code="unsupported_endpoint", err_type="invalid_request_error")
        if not isinstance(payload, dict):
            return _app_error(400, "JSON body must be an object", code="invalid_request",
                              err_type="invalid_request_error")
        model_name = str(payload.get("model") or model or "")
        mapped = APP_MODEL_OPTIONS.get(model_name)
        if mapped is not None:
            scix_model = mapped[0]
        elif model_name in APP_NATIVE_MODELS:
            scix_model = model_name
        else:
            return _app_error(404, f"model '{model_name}' is not available on app (photon) channel",
                              code="model_not_found", err_type="invalid_request_error")

        body = dict(payload)
        body["model"] = scix_model
        body.pop("model_format", None)
        for k in ("store", "metadata", "prompt_cache_key", "stream_options"):
            body.pop(k, None)
        effort = _app_effort(payload)
        if effort:
            body["reasoning_effort"] = effort
        if "max_tokens" not in body and "max_completion_tokens" in body:
            body["max_tokens"] = body.pop("max_completion_tokens")
        body.pop("max_completion_tokens", None)
        if stream:
            body["stream"] = True

        question = _app_last_user_text(payload.get("messages"))
        url = f"{self.app_base}/bohrapi/v1/sigma-search/api/v1/scix/llm/chat/completions?tag=shrimp-brain-v2"

        def make_headers():
            # 每次尝试都重新生成 x-scix-execution（新 callId），避免重试触发 duplicate_request
            return _app_scix_headers(a.app_token, question, stream)

        if not stream:
            r = None
            last_exc = ""
            for attempt in range(2):
                try:
                    r = self._app_http.post(url, headers=make_headers(), json=body, timeout=(300, 300))
                    break
                except Exception as e:
                    last_exc = f"{type(e).__name__}: {str(e)[:160]}"
                    r = None
                    if attempt == 0:
                        time.sleep(1.2)
            if r is None:
                return _app_error(502, f"scix connect error: {last_exc}")
            ctype = r.headers.get("content-type", "application/json")
            if r.status_code >= 400:
                return _AppResponse(r.status_code, r.content[:4000], {"content-type": ctype})
            try:
                j = r.json()
            except Exception:
                return _AppResponse(200, r.content, {"content-type": ctype})
            if isinstance(j, dict):
                _app_dual_reasoning(j)
            return _AppResponse(200, json.dumps(j, ensure_ascii=False).encode("utf-8"),
                                {"content-type": "application/json; charset=utf-8"})

        def open_stream():
            last_exc = None
            for attempt in range(2):
                try:
                    return self._app_http.post(url, headers=make_headers(), json=body, stream=True, timeout=(300, 300))
                except Exception as e:
                    last_exc = e
                    if attempt == 0:
                        time.sleep(1.2)
            raise last_exc

        def stream_iter():
            r = open_stream()
            try:
                if r.status_code >= 400:
                    err = {"error": {"message": f"scix HTTP {r.status_code}: {r.text[:300]}",
                                     "type": "upstream_error", "code": "upstream_error"}}
                    yield f"data: {json.dumps(err, ensure_ascii=False)}\n\n".encode("utf-8")
                    yield b"data: [DONE]\n\n"
                    return
                done = False
                for raw in r.iter_lines(decode_unicode=False):
                    if not raw:
                        continue
                    line = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if not data:
                        continue
                    if data == "[DONE]":
                        done = True
                        yield b"data: [DONE]\n\n"
                        break
                    try:
                        obj = json.loads(data)
                    except Exception:
                        continue
                    if isinstance(obj, dict):
                        _app_dual_reasoning(obj)
                    yield f"data: {json.dumps(obj, ensure_ascii=False)}\n\n".encode("utf-8")
                if not done:
                    yield b"data: [DONE]\n\n"
            finally:
                try:
                    r.close()
                except Exception:
                    pass

        return _AppResponse(200, headers={"content-type": "text/event-stream; charset=utf-8"},
                            stream_factory=stream_iter)

    def open_upstream(self, path: str, payload: Any = None, stream: bool = False,
                      method: str = "POST", model: str | None = None,
                      query: str = "", req_headers: Any = None) -> tuple[requests.Response, Account, list[dict[str, Any]]]:
        self.ensure_model_support(model)
        if not self.pool.has_live():
            self.resolve_pending_portal_accounts()

        tried: list[dict[str, Any]] = []
        used: set[int] = set()
        refreshed: set[int] = set()
        attempts = 0
        last_exc = ""
        forward = self._forward_headers(req_headers or {})

        while attempts < self.max_attempts:
            a = self.pool.pick(model=model, exclude=used)
            if a is None:
                break
            attempts += 1
            used.add(a.index)
            self.pool.mark_begin(a)
            url = f"{self.base_url}/{path.lstrip('/')}"
            if query:
                url += "?" + query.lstrip("?")
            headers = {
                "Authorization": f"Bearer {a.api_key}",
                "Content-Type": "application/json",
                "Accept": "text/event-stream" if stream else "application/json",
                "User-Agent": "bohrium2api/1.0",
            }
            headers.update(forward)
            t0 = time.time()
            try:
                if a.app_mode:
                    resp = self.app_chat(a, path, payload, stream, model)
                else:
                    resp = requests.request(
                        method.upper(), url, headers=headers,
                        json=payload if method.upper() != "GET" else None,
                        stream=stream, timeout=(15, self.timeout),
                    )
            except Exception as e:
                self.pool.end_attempt(a)
                err = f"{type(e).__name__}: {str(e)[:180]}"
                last_exc = err
                dead, cd = self.pool.mark_fail(a, None, err)
                tried.append({"account": a.label, "status": "EXC", "error": err[:180],
                              "dead": dead, "cooldown_s": round(cd, 1),
                              "ms": int((time.time() - t0) * 1000)})
                log(f"[pool] {a.label} 连接异常: {err} -> 换号")
                continue

            if resp.status_code < 400:
                self.pool.mark_ok(a, resp.status_code)
                return resp, a, tried

            # 错误：读响应体，分类
            try:
                body_text = resp.content[:4000].decode("utf-8", "replace")
            except Exception:
                body_text = ""
            payload_obj = parse_json_or_text(body_text)
            code, msg = _extract_error(payload_obj, resp.status_code)
            retry_after = parse_retry_after(resp.headers.get("retry-after"))
            ms = int((time.time() - t0) * 1000)

            # 模型不存在 / 该账号无此模型：不冷却账号，换号
            if code in MODEL_MISSING_CODES:
                if model:
                    self.pool.note_model_missing(a, model)
                tried.append({"account": a.label, "status": resp.status_code,
                              "code": code, "error": (msg or body_text)[:200],
                              "ms": ms, "model_missing": True})
                self.pool.end_attempt(a)
                try:
                    resp.close()
                except Exception:
                    pass
                continue

            # 401/403 且是门户 token 账号：刷新 Key 后重试同一账号一次
            if resp.status_code in (401, 403) and a.portal_token and a.index not in refreshed:
                refreshed.add(a.index)
                self.pool.end_attempt(a)
                try:
                    resp.close()
                except Exception:
                    pass
                ok, err = self.resolve_portal_key(a, force=True)
                if ok:
                    used.discard(a.index)
                    tried.append({"account": a.label, "status": resp.status_code,
                                  "refreshed_key": True, "ms": ms})
                    log(f"[pool] {a.label} {resp.status_code}，已刷新门户 Key，重试同一账号")
                    continue
                dead, cd = self.pool.mark_fail(a, resp.status_code, body_text or err, retry_after)
                tried.append({"account": a.label, "status": resp.status_code,
                              "error": (msg or body_text)[:200], "dead": dead,
                              "cooldown_s": round(cd, 1), "ms": ms})
                continue

            # 401/402/403 以及限流/5xx：冷却或摘除，换号
            if resp.status_code in (401, 402, 403) or resp.status_code in RETRYABLE_STATUS:
                self.pool.end_attempt(a)
                dead, cd = self.pool.mark_fail(a, resp.status_code, body_text or msg, retry_after)
                tried.append({"account": a.label, "status": resp.status_code,
                              "code": code, "error": (msg or body_text)[:200],
                              "dead": dead, "cooldown_s": round(cd, 1), "ms": ms})
                log(f"[pool] {a.label} -> HTTP {resp.status_code} "
                    f"{'摘除' if dead else f'冷却 {cd:.0f}s'} -> 换号")
                try:
                    resp.close()
                except Exception:
                    pass
                continue

            # 400 参数错误、非 model_not_found 的 404、422 等：直接透传，不换号
            return resp, a, tried

        # 所有候选失败 / 没有候选
        now = time.time()
        with self.pool._lock:
            live = [a for a in self.pool.accounts
                    if (a.api_key or a.app_token) and not a.dead and a.cooldown_until <= now]
            candidates = [a for a in live if not model or not a.models or model in a.models]
            snap = self.pool.snapshot()
        if model and live and not candidates:
            raise PoolError(
                404,
                f"model '{model}' is not available on any account in the pool",
                code="model_not_found", error_type="invalid_request_error",
                attempts=tried,
                pool={k: snap[k] for k in ("count", "alive", "ok", "cooling", "dead")},
            )
        wait = self.pool.nearest_ready_in()
        status = 429 if (wait > 0 or any(t.get("status") == 429 for t in tried)) else 503
        detail = last_exc or (
            f"tried {attempts} account(s), all unavailable" if attempts
            else "no available account in the pool (no key / all cooling or dead)"
        )
        raise PoolError(
            status,
            "all Bohrium accounts are unavailable: " + detail,
            code="pool_exhausted", error_type="server_error",
            attempts=tried, retry_after=wait,
            pool={k: snap[k] for k in ("count", "alive", "ok", "cooling", "dead")},
        )


# --------------------------------------------------------------------------- #
# FastAPI
# --------------------------------------------------------------------------- #
def _response_headers(resp: requests.Response, account: Account, attempts: int) -> dict[str, str]:
    h = {}
    for name in ("x-request-id", "x-model-session-id", "x-model-session-reassigned"):
        v = resp.headers.get(name)
        if v:
            h[name] = v
    h["X-Bohrium2API-Account"] = account.label
    h["X-Bohrium2API-Attempts"] = str(attempts)
    return h


def _usage_tokens(j: Any) -> tuple[int, int]:
    if not isinstance(j, dict):
        return 0, 0
    usage = j.get("usage") if isinstance(j.get("usage"), dict) else j
    pt = usage.get("prompt_tokens", usage.get("input_tokens", 0)) if isinstance(usage, dict) else 0
    ct = usage.get("completion_tokens", usage.get("output_tokens", 0)) if isinstance(usage, dict) else 0
    try:
        return int(pt or 0), int(ct or 0)
    except Exception:
        return 0, 0


def _error_response(status: int, message: str, code: str = "upstream_error",
                    err_type: str = "server_error") -> JSONResponse:
    return JSONResponse(status_code=status, content={
        "error": {"message": message, "type": err_type, "code": code}
    })


def build_app(gw: Gateway) -> FastAPI:
    app = FastAPI(title="bohrium2api", version="1.0")

    @app.exception_handler(PoolError)
    async def _pool_error(_req: Request, exc: PoolError):
        headers = {"Retry-After": str(int(exc.retry_after) + 1)} if exc.retry_after and exc.retry_after > 0 else None
        return JSONResponse(
            status_code=exc.status,
            headers=headers,
            content={"error": {
                "message": exc.message,
                "type": exc.error_type,
                "code": exc.code,
                "attempts": exc.attempts,
                "pool": exc.pool,
            }},
        )

    @app.get("/")
    def index():
        return {
            "service": "bohrium2api",
            "upstream": gw.base_url,
            "endpoints": ["/v1/models", "/v1/chat/completions", "/v1/responses", "/v1/messages",
                          "/health", "/pool"],
            "accounts": {"count": len(gw.pool.accounts),
                         "alive": sum(1 for a in gw.pool.accounts if not a.dead)},
            "gateway_auth": bool(gw.gateway_key),
        }

    @app.get("/health")
    def health():
        gw.reload_if_changed()
        snap = gw.pool.snapshot()
        return {
            "status": "ok" if snap["ok"] > 0 else ("degraded" if snap["alive"] > 0 else "down"),
            "upstream": gw.base_url,
            "gateway_auth": bool(gw.gateway_key),
            "models_cached": len({m for a in gw.pool.accounts for m in a.models}),
            "stats": gw.stats_snapshot(),
            "pool": {k: snap[k] for k in ("count", "alive", "ok", "cooling", "dead",
                                          "active", "tokens")},
        }

    @app.get("/pool")
    def pool_detail(req: Request, refresh: int = 0):
        if not gw._gateway_auth_ok(req):
            return gw.auth_error()
        gw.reload_if_changed()
        if refresh:
            gw.refresh_models_for_all(force=True)
        snap = gw.pool.snapshot()
        return {"upstream": gw.base_url, "stats": gw.stats_snapshot(), "pool": snap}

    @app.post("/admin/reload")
    async def admin_reload(req: Request, reset: int = 0, hard: int = 0):
        if not gw._gateway_auth_ok(req):
            return gw.auth_error()
        if hard:
            count = gw.reload_hard()
            reset_n = gw.pool.reset_dead() if reset else 0
            if reset:
                for a in gw.pool.accounts:
                    a.models_checked_at = 0.0
            return {"ok": True, "hard": True, "count": count, "reset_dead": reset_n}
        added = gw.reload_if_changed()
        reset_n = gw.pool.reset_dead() if reset else 0
        if reset:
            # 允许重新刷新已恢复的账号
            for a in gw.pool.accounts:
                a.models_checked_at = 0.0
        return {"ok": True, "added": added, "reset_dead": reset_n,
                "count": len(gw.pool.accounts)}

    @app.post("/admin/refresh")
    async def admin_refresh(req: Request):
        if not gw._gateway_auth_ok(req):
            return gw.auth_error()
        gw.reload_if_changed()
        res = await run_in_threadpool(gw.refresh_models_for_all, True)
        return {"ok": True, "result": res, "pool": gw.pool.snapshot()["count"]}

    @app.post("/admin/reset_cooldown")
    async def admin_reset_cooldown(req: Request):
        if not gw._gateway_auth_ok(req):
            return gw.auth_error()
        res = gw.pool.reset_cooldown()
        snap = gw.pool.snapshot()
        return {"ok": True, **res,
                "pool": {k: snap[k] for k in ("count", "alive", "ok", "cooling", "dead")}}

    @app.get("/v1/models")
    def list_models(req: Request):
        if not gw._gateway_auth_ok(req):
            return gw.auth_error()
        gw.reload_if_changed()
        # 只刷新目录过期或没有目录的账号，避免每次请求拖慢
        now = time.time()
        for a in list(gw.pool.accounts):
            if a.dead or not hasattr(a, "api_key"):
                continue
            if not a.models_checked_at or now - a.models_checked_at >= gw.models_ttl:
                if not a.api_key and a.portal_token:
                    gw.resolve_portal_key(a)
                if a.api_key or a.app_token:
                    gw.refresh_models(a, force=False)
        return gw.aggregate_models()

    @app.get("/v1/models/{model_id:path}")
    def get_model(model_id: str, req: Request):
        if not gw._gateway_auth_ok(req):
            return gw.auth_error()
        data = gw.aggregate_models().get("data", [])
        for m in data:
            if m.get("id") == model_id:
                return m
        return _error_response(404, f"model '{model_id}' not found",
                               code="model_not_found", err_type="invalid_request_error")

    @app.api_route("/v1/{path:path}", methods=["POST"])
    async def proxy_post(path: str, req: Request):
        if not gw._gateway_auth_ok(req):
            return gw.auth_error()
        gw.reload_if_changed()
        _req_t0 = time.time()

        if path.startswith("billing/") or path == "billing":
            return _error_response(404, "billing endpoints are account-specific; use /pool instead",
                                   code="not_found", err_type="invalid_request_error")

        raw = await req.body()
        try:
            body = json.loads(raw) if raw else None
        except Exception:
            return _error_response(400, "invalid JSON body", code="invalid_json",
                                   err_type="invalid_request_error")
        if body is not None and not isinstance(body, dict):
            return _error_response(400, "JSON body must be an object", code="invalid_request",
                                   err_type="invalid_request_error")

        model = body.get("model") if isinstance(body, dict) else None
        if model is not None and not isinstance(model, str):
            return _error_response(400, "model must be a string", code="invalid_request",
                                   err_type="invalid_request_error")
        settings = gw.get_settings()
        if isinstance(model, str) and model in _disabled_models(settings):
            gw.record({"ok": False, "status": 404, "model": model, "account": "",
                       "stream": bool(body.get("stream")) if isinstance(body, dict) else False,
                       "attempts": 0, "latency_ms": int((time.time() - _req_t0) * 1000),
                       "error": "model disabled"})
            return _error_response(404, f"model '{model}' is disabled", code="model_not_found",
                                   err_type="invalid_request_error")
        if isinstance(body, dict):
            body = _apply_prompt_rules(body, settings)
        ok_rl, retry_after = gw.check_rate_limit(model if isinstance(model, str) else None)
        if not ok_rl:
            rresp = _error_response(429, "rate limit exceeded (requests per minute)",
                                    code="rate_limited", err_type="rate_limit_error")
            rresp.headers["Retry-After"] = str(retry_after)
            gw.record({"ok": False, "status": 429, "model": model, "account": "",
                       "stream": bool(body.get("stream")) if isinstance(body, dict) else False,
                       "attempts": 0, "latency_ms": int((time.time() - _req_t0) * 1000),
                       "error": "rate_limited"})
            return rresp
        wants_stream = bool(body.get("stream")) if isinstance(body, dict) else False
        query = req.url.query or ""
        fwd_req_headers = {k: v for k, v in req.headers.items()}

        try:
            resp, acct, tried = await run_in_threadpool(
                gw.open_upstream, path, body, wants_stream, "POST", model, query, fwd_req_headers)
        except PoolError:
            raise
        except Exception as e:
            log(f"[proxy] 未预期异常: {type(e).__name__}: {e}")
            return _error_response(500, f"{type(e).__name__}: {str(e)[:200]}",
                                   code="internal_error", err_type="server_error")

        if resp.status_code >= 400:
            content = resp.content
            ctype = resp.headers.get("content-type", "application/json")
            status = resp.status_code
            headers = _response_headers(resp, acct, len(tried) + 1)
            ra = resp.headers.get("retry-after")
            if ra:
                headers["Retry-After"] = ra
            try:
                resp.close()
            except Exception:
                pass
            gw.pool.end_attempt(acct)
            leaked = b""
            gw.record({"ok": False, "status": status, "model": model, "account": acct.label,
                       "stream": wants_stream, "attempts": len(tried) + 1,
                       "latency_ms": int((time.time() - _req_t0) * 1000),
                       "error": content[:300].decode("utf-8", "replace")})
            return Response(content=content, status_code=status, media_type=ctype, headers=headers)

        # 只有在请求 stream 且上游确实返回 SSE 时才按流处理
        ctype = (resp.headers.get("content-type") or "").lower()
        is_stream = wants_stream and "text/event-stream" in ctype

        if not is_stream:
            content = resp.content
            out_headers = _response_headers(resp, acct, len(tried) + 1)
            ctype_out = resp.headers.get("content-type", "application/json")
            try:
                j = parse_json_or_text(content.decode("utf-8", "replace"))
            except Exception:
                j = None
            pt, ct = _usage_tokens(j)
            try:
                resp.close()
            except Exception:
                pass
            gw.pool.add_usage(acct, pt, ct)
            gw.pool.end_attempt(acct)
            gw.record({"ok": True, "status": 200, "stream": False, "model": model,
                       "account": acct.label, "prompt_tokens": pt, "completion_tokens": ct,
                       "total_tokens": pt + ct, "attempts": len(tried) + 1,
                       "latency_ms": int((time.time() - _req_t0) * 1000),
                       "switched_from": tried})
            return Response(content=content, status_code=200, media_type=ctype_out,
                            headers=out_headers)

        # ---- 流式：线程泵 + 队列，解析 usage，客户端断开也收尾 ----
        tap: dict[str, Any] = {"buf": "", "usage": {}, "content": "", "reasoning": "",
                               "chunks": 0, "done": False, "id": None}
        q_out: queue.Queue = queue.Queue(maxsize=1024)
        stop = threading.Event()
        t0 = time.time()
        state = {"recorded": False, "lock": threading.Lock()}

        def feed(text: str) -> None:
            tap["buf"] += text
            while "\n" in tap["buf"]:
                line, tap["buf"] = tap["buf"].split("\n", 1)
                line = line.strip()
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if not data:
                    continue
                if data == "[DONE]":
                    tap["done"] = True
                    continue
                try:
                    obj = json.loads(data)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                if obj.get("id"):
                    tap["id"] = obj.get("id")
                if isinstance(obj.get("usage"), dict) and obj["usage"]:
                    tap["usage"] = obj["usage"]
                if isinstance(obj.get("message"), dict):
                    mu = obj["message"].get("usage")
                    if isinstance(mu, dict):
                        tap["usage"] = mu
                for ch in obj.get("choices") or []:
                    delta = ch.get("delta") or {}
                    if isinstance(delta.get("content"), str):
                        tap["content"] += delta["content"]
                    if isinstance(delta.get("reasoning_content"), str):
                        tap["reasoning"] += delta["reasoning_content"]
                if obj.get("type") == "content_block_delta":
                    delta = obj.get("delta") or {}
                    if isinstance(delta.get("text"), str):
                        tap["content"] += delta["text"]
                if obj.get("type") == "message_delta":
                    use = obj.get("usage")
                    if isinstance(use, dict):
                        tap["usage"] = use

        def finalize(aborted: bool) -> None:
            with state["lock"]:
                if state["recorded"]:
                    return
                state["recorded"] = True
            usage = tap["usage"] if isinstance(tap["usage"], dict) else {}
            pt, ct = _usage_tokens({"usage": usage})
            if not pt and not ct:
                # 回退：按字符粗估，避免统计完全为空
                def est(s: str) -> int:
                    if not s:
                        return 0
                    cjk = sum(1 for ch in s if "\u4e00" <= ch <= "\u9fff")
                    return cjk + max(0, (len(s) - cjk) // 4)
                ct = est(tap["content"] + tap["reasoning"])
            gw.pool.add_usage(acct, pt, ct)
            gw.pool.end_attempt(acct)
            gw.record({"ok": True, "status": 200, "stream": True, "model": model,
                       "account": acct.label, "prompt_tokens": pt, "completion_tokens": ct,
                       "total_tokens": pt + ct, "estimated": not bool(usage),
                       "upstream_id": tap["id"], "chunks": tap["chunks"],
                       "done": tap["done"], "aborted": aborted,
                       "latency_ms": int((time.time() - t0) * 1000),
                       "total_ms": int((time.time() - _req_t0) * 1000),
                       "attempts": len(tried) + 1, "switched_from": tried})

        def pump() -> None:
            err_msg = None
            try:
                for chunk in resp.iter_content(chunk_size=None):
                    if not chunk:
                        continue
                    if stop.is_set():
                        break
                    tap["chunks"] += 1
                    try:
                        feed(chunk.decode("utf-8", "replace"))
                    except Exception:
                        pass
                    try:
                        q_out.put(chunk, timeout=60)
                    except Exception:
                        break
            except Exception as e:
                err_msg = f"{type(e).__name__}: {str(e)[:160]}"
                log(f"[stream] 上游中断: {err_msg}")
                try:
                    q_out.put_nowait(("__error__", err_msg))
                except Exception:
                    pass
            finally:
                try:
                    resp.close()
                except Exception:
                    pass
                try:
                    q_out.put_nowait(None)
                except Exception:
                    pass
                finalize(aborted=(not tap["done"]) and stop.is_set())

        def gen() -> Iterator[bytes]:
            th = threading.Thread(target=pump, name="bohrium2api-stream", daemon=True)
            th.start()
            try:
                while True:
                    if not th.is_alive() and q_out.empty():
                        break
                    try:
                        item = q_out.get(timeout=0.5)
                    except queue.Empty:
                        continue
                    if item is None:
                        break
                    if isinstance(item, tuple):
                        err = json.dumps({"error": {
                            "message": f"upstream stream broken: {item[1]}",
                            "type": "upstream_stream_error",
                            "code": "upstream_stream_error",
                        }}, ensure_ascii=False)
                        yield f"data: {err}\n\n".encode()
                        continue
                    yield item
            finally:
                stop.set()
                try:
                    resp.close()
                except Exception:
                    pass
                # 若生成器被提前关闭而 pump 尚未收尾，这里兜底释放账号
                th.join(timeout=2.0)
                finalize(aborted=(not tap["done"]))

        out_headers = _response_headers(resp, acct, len(tried) + 1)
        out_headers["Cache-Control"] = "no-cache"
        out_headers["X-Accel-Buffering"] = "no"
        try:
            return StreamingResponse(gen(), media_type="text/event-stream", headers=out_headers)
        except Exception:
            # 构造阶段异常时释放账号并关闭上游
            stop.set()
            try:
                resp.close()
            except Exception:
                pass
            finalize(aborted=True)
            raise

    @app.api_route("/v1/{path:path}", methods=["OPTIONS"])
    async def options(path: str):
        return Response(status_code=204, headers={
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "POST, GET, OPTIONS",
            "Access-Control-Allow-Headers": "Authorization, Content-Type, x-api-key, anthropic-version, x-model-session-id",
        })

    @app.middleware("http")
    async def cors(request: Request, call_next):
        resp = await call_next(request)
        resp.headers.setdefault("Access-Control-Allow-Origin", "*")
        resp.headers.setdefault("Access-Control-Allow-Headers", "*")
        return resp

    return app


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="bohrium2api - pool multiple Bohrium model-gateway accounts behind one OpenAI-compatible API",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8791)
    p.add_argument("--accounts-file", action="append", default=[],
                   help="账号文件；可重复。默认使用项目根目录 bohrium_accounts.json")
    p.add_argument("--key", action="append", default=[],
                   help="直接给一个或多个上游 api_key（逗号分隔）；调试用")
    p.add_argument("--gateway-key", default=os.environ.get("BOHRIUM2API_KEY", ""),
                   help="客户端访问本网关时使用的 Bearer Key；留空则不校验")
    p.add_argument("--base-url", default=DEFAULT_BASE)
    p.add_argument("--portal-base", default=DEFAULT_PORTAL,
                   help="Bohrium 账户门户 API 基址（含 /portal-api）")
    p.add_argument("--max-attempts", type=int, default=3)
    p.add_argument("--timeout", type=float, default=600.0,
                   help="上游读取超时秒数")
    p.add_argument("--cooldown-base", type=float, default=5.0)
    p.add_argument("--cooldown-cap", type=float, default=300.0)
    p.add_argument("--models-ttl", type=float, default=300.0)
    p.add_argument("--balance-ttl", type=float, default=60.0)
    p.add_argument("--refresh-interval", type=float, default=600.0,
                   help="后台刷新模型/余额的间隔秒；0 表示关闭")
    p.add_argument("--usage-log", default=str(DEFAULT_USAGE_LOG))
    p.add_argument("--check", action="store_true",
                   help="只加载账号、刷新模型/余额并打印池状态，不启动服务")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    paths = [Path(x) for x in args.accounts_file]
    if not paths:
        paths = [DEFAULT_ACCOUNTS_FILE]
    accounts = load_accounts(paths, args.key or [])
    if not accounts:
        log("[boot] 没有加载到任何账号。请准备 bohrium_accounts.json（或传 --key cpa_...）。")
        log("       示例文件：bohrium_accounts.example.json")
        return 2

    pool = AccountPool(accounts, cooldown_base=args.cooldown_base, cooldown_cap=args.cooldown_cap)
    gw = Gateway(
        pool=pool, accounts_paths=paths, base_url=args.base_url,
        portal_base=args.portal_base, gateway_key=args.gateway_key,
        max_attempts=args.max_attempts, timeout=args.timeout,
        usage_log=Path(args.usage_log) if args.usage_log else None,
        models_ttl=args.models_ttl, balance_ttl=args.balance_ttl,
    )

    log(f"[boot] loaded {len(accounts)} account(s); upstream={gw.base_url}")
    for a in accounts:
        log(f"        #{a.index} {a.label} source={a.source} key={'yes' if a.api_key else 'no'} "
            f"portal={'yes' if a.portal_token else 'no'}")

    if args.check:
        res = gw.refresh_models_for_all(force=True)
        print(json.dumps({"refresh": res, "pool": gw.pool.snapshot()}, ensure_ascii=False, indent=2))
        return 0

    def refresher() -> None:
        try:
            r = gw.refresh_models_for_all(force=True)
            log(f"[refresh] initial: {r}")
        except Exception as e:
            log(f"[refresh] initial failed: {type(e).__name__}: {e}")
        if args.refresh_interval <= 0:
            return
        while True:
            time.sleep(args.refresh_interval)
            try:
                r = gw.refresh_models_for_all(force=False)
                log(f"[refresh] periodic: {r}")
            except Exception as e:
                log(f"[refresh] periodic failed: {type(e).__name__}: {e}")

    threading.Thread(target=refresher, name="bohrium2api-refresher", daemon=True).start()

    app = build_app(gw)
    import uvicorn
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
