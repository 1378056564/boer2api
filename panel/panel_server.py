#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Bohrium2API 可视化控制台后端。

只监听本机 127.0.0.1:8792，由 nginx 的 /panel/ 反代出来。
所有接口用网关密钥（BOHRIUM2API_KEY）鉴权：Authorization: Bearer <key>。
"""
from __future__ import annotations

import datetime
import hmac
import json
import os
import secrets
import sys
import threading
import time
from pathlib import Path

import requests
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse

ROOT = Path(__file__).resolve().parent
ACCOUNTS_FILE = Path(os.environ.get("BOHRIUM_ACCOUNTS_FILE", str(ROOT / "bohrium_accounts.json")))
USAGE_LOG = Path(os.environ.get("BOHRIUM_USAGE_LOG", str(ROOT / "usage.jsonl")))
GATEWAY_URL = os.environ.get("BOHRIUM_GATEWAY_URL", "http://127.0.0.1:8791").rstrip("/")
PANEL_KEY = os.environ.get("BOHRIUM2API_KEY", "").strip()
PANEL_PASSWORD = os.environ.get("PANEL_PASSWORD", "").strip()
INDEX_HTML = ROOT / "panel" / "index.html"
SETTINGS_FILE = Path(os.environ.get("BOHRIUM_SETTINGS_FILE", str(ROOT / "gateway_settings.json")))
DEFAULT_SETTINGS = {
    "prompt_mode": "passthrough",
    "prompt_text": "",
    "rate_limit_rpm": 0,
    "rate_limit_models": {},
    "disabled_models": [],
}

sys.path.insert(0, str(ROOT))
try:
    import bohrium2api as core
except Exception as _e:  # pragma: no cover
    core = None
    print(f"warn: import bohrium2api failed: {_e}", flush=True)

try:
    import bohrium_tasks as bh_tasks
except Exception as _e:  # pragma: no cover
    bh_tasks = None
    print(f"warn: import bohrium_tasks failed: {_e}", flush=True)

UPSTREAM_BASE = os.environ.get(
    "BOHRIUM_BASE_URL", "https://open.bohrium.com/openapi/model-gateway/v1").rstrip("/")

app = FastAPI(title="Bohrium2API Panel", docs_url=None, redoc_url=None)
_lock = threading.Lock()


# ---------------------------------------------------------------------------
# 账号文件读写
# ---------------------------------------------------------------------------
def read_raw():
    try:
        text = ACCOUNTS_FILE.read_text("utf-8")
    except FileNotFoundError:
        return {"accounts": []}
    except Exception as e:
        raise RuntimeError(f"读取账号文件失败: {type(e).__name__}: {e}")
    try:
        return json.loads(text)
    except Exception as e:
        raise RuntimeError(f"账号文件不是合法 JSON: {e}")


def raw_entries(raw):
    if isinstance(raw, dict):
        for key in ("accounts", "keys", "data", "items"):
            if isinstance(raw.get(key), list):
                return list(raw[key])
        return [raw]
    if isinstance(raw, list):
        return list(raw)
    return []


def write_entries(raw, entries):
    with _lock:
        if isinstance(raw, dict):
            raw = dict(raw)
            raw["accounts"] = entries
        else:
            raw = {"accounts": entries}
        tmp = ACCOUNTS_FILE.with_name(ACCOUNTS_FILE.name + ".tmp")
        tmp.write_text(json.dumps(raw, ensure_ascii=False, indent=2) + "\n", "utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, ACCOUNTS_FILE)


def entry_dict(e):
    if isinstance(e, dict):
        return dict(e)
    if isinstance(e, str):
        return {"api_key": e}
    return {}


def split_cred(obj):
    """返回 (api_key, portal_token, app_token)。JWT / brm 令牌归入 app_token（App 光子通道）。"""
    api_key = str(obj.get("api_key") or obj.get("key") or obj.get("access_key") or "").strip()
    portal_token = str(obj.get("portal_token") or obj.get("brm_token") or obj.get("brmToken")
                       or obj.get("portalToken") or obj.get("token") or "").strip()
    app_token = str(obj.get("app_token") or obj.get("appToken") or obj.get("scix_token")
                    or obj.get("scixToken") or "").strip()
    if api_key and not portal_token and not app_token:
        looks_jwt = core.looks_like_jwt(api_key) if core else (
            api_key.count(".") == 2 and len(api_key) > 60)
        if looks_jwt or api_key.startswith("brm"):
            portal_token, api_key = api_key, ""
    if portal_token and not app_token and (portal_token.startswith("eyJ") or portal_token.startswith("brm")):
        app_token, portal_token = portal_token, ""
    return api_key, portal_token, app_token


def _num(v, default=0):
    try:
        return float(v)
    except Exception:
        return default


def _pool_entries(items, pool_accounts):
    """按网关加载规则，把账号文件条目与网关池快照对应起来。"""
    seen = set()
    j = 0
    for it in items:
        it["pool"] = None
        if not it["enabled"]:
            continue
        sig = it.pop("_sig", None)
        if sig in seen:
            continue
        seen.add(sig)
        if j < len(pool_accounts):
            it["pool"] = pool_accounts[j]
            j += 1


def build_state():
    raw = read_raw()
    entries = raw_entries(raw)
    items = []
    for i, e in enumerate(entries):
        d = e if isinstance(e, dict) else {"api_key": e} if isinstance(e, str) else {}
        api_key, portal_token, app_token = split_cred(d)
        items.append({
            "idx": i,
            "name": str(d.get("name") or d.get("label") or "").strip(),
            "enabled": d.get("enabled") is not False,
            "has_api_key": bool(api_key),
            "has_portal_token": bool(portal_token),
            "has_app_token": bool(app_token),
            "app_mode": bool(app_token),
            "key_tail": api_key[-6:] if len(api_key) > 8 else "",
            "token_tail": (app_token or portal_token)[-6:] if (app_token or portal_token) else "",
            "prefer_plan": bool(d.get("prefer_plan") or d.get("preferPlan")),
            "key_id": str(d.get("key_id") or ""),
            "_sig": api_key or portal_token or app_token,
        })
    for it in items:
        it["_sig"] = it["_sig"] or f"empty-{it['idx']}"

    gateway = {"url": GATEWAY_URL, "ok": False, "error": ""}
    stats = {}
    pool = {}
    models_cached = 0
    try:
        r = gw("GET", "/pool", timeout=15)
        r.raise_for_status()
        data = r.json()
        stats = data.get("stats") or {}
        pool = data.get("pool") or {}
        gateway["ok"] = True
        try:
            h = gw("GET", "/health", timeout=10).json()
            models_cached = int(h.get("models_cached") or 0)
        except Exception:
            pass
    except Exception as e:
        gateway["error"] = f"{type(e).__name__}: {str(e)[:160]}"

    pool_accounts = pool.get("accounts") or []
    _pool_entries(items, pool_accounts)
    for it in items:
        it.pop("_sig", None)

    summary = {
        "accounts": len(items),
        "enabled": sum(1 for it in items if it["enabled"]),
        "ok": sum((it.get("pool") or {}).get("status") == "ok" for it in items),
        "cooling": sum((it.get("pool") or {}).get("status") == "cooling" for it in items),
        "dead": sum((it.get("pool") or {}).get("status") == "dead" for it in items),
        "pending": sum((it.get("pool") or {}).get("status") == "pending" for it in items),
        "photon_sum": pool.get("photon_sum", 0),
        "balance_cny_sum": pool.get("balance_cny_sum", 0),
        "tokens": pool.get("tokens") or {},
    }
    return {
        "gateway": gateway,
        "stats": stats,
        "summary": summary,
        "models_cached": models_cached,
        "upstream": UPSTREAM_BASE,
        "accounts_file": str(ACCOUNTS_FILE),
        "gateway_key": PANEL_KEY,
        "entries": items,
    }


def gw(method, path, timeout=20, **kw):
    headers = {"Authorization": f"Bearer {PANEL_KEY}"} if PANEL_KEY else {}
    headers.update(kw.pop("headers", {}))
    return requests.request(method, GATEWAY_URL + path, headers=headers, timeout=timeout, **kw)


def reload_gateway(hard=True):
    r = gw("POST", "/admin/reload?hard=1" if hard else "/admin/reload", timeout=20)
    try:
        body = r.json()
    except Exception:
        body = {"raw": r.text[:300]}
    return r.status_code, body


# ---------------------------------------------------------------------------
# 鉴权
# ---------------------------------------------------------------------------
def auth_ok(req: Request) -> bool:
    if not PANEL_KEY and not PANEL_PASSWORD:
        return True
    h = req.headers.get("authorization", "")
    token = h[7:].strip() if h.lower().startswith("bearer ") else ""
    if not token:
        token = (req.headers.get("x-panel-key") or "").strip()
    if not token:
        return False
    if PANEL_KEY and hmac.compare_digest(token, PANEL_KEY):
        return True
    if PANEL_PASSWORD and hmac.compare_digest(token, PANEL_PASSWORD):
        return True
    return False


def guard(req: Request):
    if auth_ok(req):
        return None
    return JSONResponse(status_code=401, content={"ok": False, "error": "invalid panel key"})


# ---------------------------------------------------------------------------
# 页面
# ---------------------------------------------------------------------------
@app.get("/")
def root_redirect():
    return RedirectResponse("/panel/", status_code=302)


@app.get("/panel")
@app.get("/panel/")
def index():
    if not INDEX_HTML.exists():
        return JSONResponse(status_code=500, content={"error": "panel html missing"})
    resp = FileResponse(INDEX_HTML, media_type="text/html; charset=utf-8")
    resp.headers["Cache-Control"] = "no-store"
    return resp


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
@app.get("/panel/api/state")
def api_state(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        return build_state()
    except Exception as e:
        return JSONResponse(status_code=500, content={"ok": False, "error": str(e)[:400]})


@app.post("/panel/api/reload")
def api_reload(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        code, body = reload_gateway(True)
        return {"ok": 200 <= code < 300, "gateway": body, "state": build_state()}
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {str(e)[:200]}"}


@app.post("/panel/api/refresh")
def api_refresh(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        r = gw("POST", "/admin/refresh", timeout=90)
        return {"ok": r.status_code == 200, "gateway": r.json() if r.content else {},
                "state": build_state()}
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {str(e)[:200]}"}


@app.post("/panel/api/pool/reset_cooldown")
def api_pool_reset_cooldown(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        r = gw("POST", "/admin/reset_cooldown", timeout=20)
        j = r.json() if r.content else {}
    except Exception as e:
        return JSONResponse(status_code=502, content={"ok": False, "error": f"{type(e).__name__}: {str(e)[:160]}"})
    if r.status_code != 200:
        return JSONResponse(status_code=r.status_code, content={"ok": False, "error": str(j)[:200]})
    return {"ok": True, **j, "state": build_state()}


@app.post("/panel/api/accounts")
async def api_add_account(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        body = await req.json()
    except Exception:
        return JSONResponse(status_code=400, content={"ok": False, "error": "invalid json"})
    raw_key = str(body.get("key") or body.get("credential") or "").strip()
    name = str(body.get("name") or "").strip()
    prefer_plan = bool(body.get("prefer_plan"))
    if not raw_key:
        return JSONResponse(status_code=400, content={"ok": False, "error": "请填写 API Key 或门户 Token"})

    is_portal = (core.looks_like_jwt(raw_key) if core else raw_key.count(".") == 2) or raw_key.startswith("brm")
    entry = {"name": name, "enabled": True}
    if is_portal:
        entry["app_token"] = raw_key
        if prefer_plan:
            entry["prefer_plan"] = True
    else:
        entry["api_key"] = raw_key

    raw = read_raw()
    entries = raw_entries(raw)
    api_key, portal_token, app_token = split_cred(entry)
    for e in entries:
        if not isinstance(e, dict):
            continue
        k, t, at = split_cred(e)
        if api_key and k == api_key:
            return JSONResponse(status_code=409, content={"ok": False, "error": "这个 API Key 已在账号池里"})
        if portal_token and t == portal_token:
            return JSONResponse(status_code=409, content={"ok": False, "error": "这个门户 Token 已在账号池里"})
        if app_token and at == app_token:
            return JSONResponse(status_code=409, content={"ok": False, "error": "这个登录令牌已在账号池里"})
    entries.append(entry)
    write_entries(raw, entries)
    try:
        code, gbody = reload_gateway(True)
    except Exception as e:
        gbody = {"error": str(e)[:200]}
        code = 0
    return {"ok": True, "added": entry.get("name") or "未命名", "gateway": gbody, "state": build_state()}


@app.post("/panel/api/accounts/import")
async def api_import(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        body = await req.json()
    except Exception:
        return JSONResponse(status_code=400, content={"ok": False, "error": "invalid json"})
    text = str(body.get("text") or "").strip()
    if not text:
        return JSONResponse(status_code=400, content={"ok": False, "error": "请粘贴要导入的内容"})
    if core:
        try:
            parsed = core._parse_accounts_text(text, "panel-import")
        except Exception as e:
            return JSONResponse(status_code=400, content={"ok": False, "error": f"解析失败: {e}"})
    else:
        parsed = []
        for line in text.splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                parsed.append(core.Account(api_key=line) if core else None)
    raw = read_raw()
    entries = raw_entries(raw)
    have = set()
    for e in entries:
        k, t, at = split_cred(e if isinstance(e, dict) else {"api_key": e})
        have.add(k or t or at)
    added = 0
    for a in parsed:
        k = (a.api_key or "").strip()
        t = (a.portal_token or "").strip()
        at = (getattr(a, "app_token", "") or "").strip()
        if t and (t.startswith("eyJ") or t.startswith("brm")) and not at:
            at, t = t, ""
        if not k and not t and not at:
            continue
        if (k or t or at) in have:
            continue
        e = {"name": a.name, "enabled": True}
        if at:
            e["app_token"] = at
            if a.prefer_plan:
                e["prefer_plan"] = True
        if t:
            e["portal_token"] = t
            if a.prefer_plan:
                e["prefer_plan"] = True
        if k:
            e["api_key"] = k
        entries.append(e)
        have.add(k or t or at)
        added += 1
    write_entries(raw, entries)
    try:
        reload_gateway(True)
    except Exception:
        pass
    return {"ok": True, "added": added, "state": build_state()}


@app.patch("/panel/api/accounts/{idx}")
async def api_patch_account(idx: int, req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        body = await req.json()
    except Exception:
        return JSONResponse(status_code=400, content={"ok": False, "error": "invalid json"})
    raw = read_raw()
    entries = raw_entries(raw)
    if idx < 0 or idx >= len(entries):
        return JSONResponse(status_code=404, content={"ok": False, "error": "账号不存在"})
    e = entry_dict(entries[idx])
    if "name" in body:
        e["name"] = str(body.get("name") or "").strip()
    if "enabled" in body:
        e["enabled"] = bool(body.get("enabled"))
    if "prefer_plan" in body:
        if body.get("prefer_plan"):
            e["prefer_plan"] = True
        else:
            e.pop("prefer_plan", None)
    entries[idx] = e
    write_entries(raw, entries)
    try:
        reload_gateway(True)
    except Exception:
        pass
    return {"ok": True, "state": build_state()}


@app.delete("/panel/api/accounts/{idx}")
def api_delete_account(idx: int, req: Request):
    deny = guard(req)
    if deny:
        return deny
    raw = read_raw()
    entries = raw_entries(raw)
    if idx < 0 or idx >= len(entries):
        return JSONResponse(status_code=404, content={"ok": False, "error": "账号不存在"})
    entries.pop(idx)
    write_entries(raw, entries)
    try:
        reload_gateway(True)
    except Exception:
        pass
    return {"ok": True, "state": build_state()}


@app.post("/panel/api/accounts/{idx}/check")
def api_check_account(idx: int, req: Request):
    deny = guard(req)
    if deny:
        return deny
    raw = read_raw()
    entries = raw_entries(raw)
    if idx < 0 or idx >= len(entries):
        return JSONResponse(status_code=404, content={"ok": False, "error": "账号不存在"})
    api_key, portal_token, app_token = split_cred(entry_dict(entries[idx]))
    if app_token:
        last_err = ""
        for attempt in range(3):
            try:
                r = requests.get("https://token.bohrium.com/portal-api/overview",
                                 headers={"x-bohrium-token": app_token, "accept": "application/json"},
                                 timeout=(10, 25))
                if r.status_code == 200:
                    d = r.json() or {}
                    if isinstance(d, dict) and isinstance(d.get("data"), dict):
                        d = d["data"]
                    b = (d.get("balances") or {}) if isinstance(d, dict) else {}
                    photon = float(b.get("photon")) if b.get("photon") is not None else None
                    bal = b.get("balance_cny", b.get("balance"))
                    return {"ok": True, "mode": "app", "models": len(getattr(core, "APP_MODELS", []) or []),
                            "photon": photon, "balance": float(bal) if bal is not None else None,
                            "message": "App 光子通道：令牌有效"}
                last_err = f"登录令牌校验 HTTP {r.status_code}"
                if r.status_code < 500:
                    break
            except Exception as e:
                last_err = f"{type(e).__name__}: {str(e)[:120]}"
            if attempt < 2:
                time.sleep(1.5)
        return {"ok": False, "message": last_err or "检测失败"}
    if not api_key:
        return {"ok": None, "message": "门户 Token 账号由网关自动换取 Key，请点击右上角「刷新模型/余额」整体刷新"}
    headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
    try:
        r = requests.get(f"{UPSTREAM_BASE}/models", headers=headers, timeout=(10, 40))
        if r.status_code != 200:
            msg = ""
            try:
                msg = (r.json() or {}).get("error", {}).get("message") or ""
            except Exception:
                msg = r.text[:120]
            return {"ok": False, "status": r.status_code, "message": msg or f"HTTP {r.status_code}"}
        data = r.json() or {}
        models = [m.get("id") for m in data.get("data", []) if isinstance(m, dict)]
        photon = None
        balance = None
        try:
            b = requests.get(f"{UPSTREAM_BASE}/billing/balance", headers=headers, timeout=(10, 30))
            if b.status_code == 200:
                bd = b.json()
                bd = (bd.get("data") if isinstance(bd, dict) and "data" in bd else bd) or {}
                if bd.get("photon") is not None:
                    photon = float(bd.get("photon"))
                v = bd.get("balance_cny", bd.get("balance"))
                if v is not None:
                    balance = float(v)
        except Exception:
            pass
        return {"ok": True, "models": len(models), "photon": photon, "balance": balance}
    except Exception as e:
        return {"ok": False, "message": f"{type(e).__name__}: {str(e)[:160]}"}


@app.get("/panel/api/settings")
def api_get_settings(req: Request):
    deny = guard(req)
    if deny:
        return deny
    data = dict(DEFAULT_SETTINGS)
    try:
        raw = json.loads(SETTINGS_FILE.read_text("utf-8"))
        if isinstance(raw, dict):
            data.update(raw)
    except Exception:
        pass
    return {"ok": True, "settings": data}


def _norm_settings(body: dict) -> dict:
    out = dict(DEFAULT_SETTINGS)
    mode = str(body.get("prompt_mode") or "passthrough").strip().lower()
    out["prompt_mode"] = mode if mode in ("passthrough", "append", "custom") else "passthrough"
    out["prompt_text"] = str(body.get("prompt_text") or "")[:20000]
    try:
        out["rate_limit_rpm"] = max(0, int(body.get("rate_limit_rpm") or 0))
    except Exception:
        out["rate_limit_rpm"] = 0
    models = body.get("rate_limit_models")
    cleaned = {}
    if isinstance(models, dict):
        for k, v in models.items():
            try:
                n = int(v)
            except Exception:
                continue
            if str(k).strip() and n > 0:
                cleaned[str(k).strip()] = n
    out["rate_limit_models"] = cleaned
    dis = body.get("disabled_models")
    if isinstance(dis, list):
        out["disabled_models"] = sorted({str(x).strip() for x in dis if str(x).strip()})
    return out


@app.post("/panel/api/settings")
async def api_post_settings(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        body = await req.json()
    except Exception:
        return JSONResponse(status_code=400, content={"ok": False, "error": "invalid json"})
    data = _norm_settings(body if isinstance(body, dict) else {})
    try:
        tmp = SETTINGS_FILE.with_name(SETTINGS_FILE.name + ".tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", "utf-8")
        os.replace(tmp, SETTINGS_FILE)
    except Exception as e:
        return JSONResponse(status_code=500, content={"ok": False, "error": str(e)[:200]})
    return {"ok": True, "settings": data}


def _parse_ts(v) -> float:
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v or "").strip()
    if not s:
        return 0.0
    try:
        d = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
        if d.tzinfo is None:
            d = d.replace(tzinfo=datetime.timezone.utc)
        return d.timestamp()
    except Exception:
        return 0.0


@app.get("/panel/api/monitor")
def api_monitor(req: Request, limit: int = 200):
    deny = guard(req)
    if deny:
        return deny
    limit = max(1, min(1000, int(limit or 200)))
    rows = []
    for line in _tail_lines(USAGE_LOG, 5000):
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except Exception:
            continue
    rows.reverse()
    now = time.time()

    settings = dict(DEFAULT_SETTINGS)
    try:
        raw = json.loads(SETTINGS_FILE.read_text("utf-8"))
        if isinstance(raw, dict):
            settings.update(raw)
    except Exception:
        pass
    disabled = set(settings.get("disabled_models") or [])

    totals = {"requests": 0, "ok": 0, "fail": 0, "rate_limited": 0, "tokens": 0, "stream": 0}
    lats = []
    buckets = {}
    per_model = {}
    recent_429 = {}
    used60 = 0
    model_used60 = {}
    for x in rows:
        if not isinstance(x, dict):
            continue
        ts = _parse_ts(x.get("ts"))
        ok = bool(x.get("ok"))
        st = x.get("status")
        model = x.get("model") or "(unknown)"
        totals["requests"] += 1
        if ok:
            totals["ok"] += 1
        else:
            totals["fail"] += 1
        if st == 429:
            totals["rate_limited"] += 1
        if x.get("stream"):
            totals["stream"] += 1
        try:
            totals["tokens"] += int(x.get("total_tokens") or 0)
        except Exception:
            pass
        l = x.get("latency_ms")
        if l is None and x.get("total_ms") is not None:
            l = x.get("total_ms")
        if isinstance(l, (int, float)) and l > 0:
            lats.append(l)
        if ts and now - ts <= 3600:
            b = int(ts // 60) * 60
            it = buckets.setdefault(b, {"ok": 0, "fail": 0})
            it["ok" if ok else "fail"] += 1
            if st == 429:
                ent = recent_429.setdefault(model, {"count": 0, "last": 0})
                ent["count"] += 1
                ent["last"] = max(ent["last"], ts)
        if ts and now - ts <= 60:
            used60 += 1
            model_used60[model] = model_used60.get(model, 0) + 1
        pm = per_model.setdefault(model, {"requests": 0, "ok": 0, "fail": 0, "rate_limited": 0,
                                           "tokens": 0, "lat_sum": 0.0, "lat_n": 0})
        pm["requests"] += 1
        pm["ok" if ok else "fail"] += 1
        if st == 429:
            pm["rate_limited"] += 1
        if isinstance(l, (int, float)) and l > 0:
            pm["lat_sum"] += float(l)
            pm["lat_n"] += 1

    lats.sort()

    def pct(p):
        if not lats:
            return 0
        i = min(len(lats) - 1, max(0, int(round((len(lats) - 1) * p))))
        return int(lats[i])

    lat_stats = {"avg": int(sum(lats) / len(lats)) if lats else 0, "p50": pct(0.5),
                 "p95": pct(0.95), "count": len(lats)}

    series = []
    cur = int(now // 60) * 60
    for i in range(29, -1, -1):
        b = cur - i * 60
        it = buckets.get(b, {"ok": 0, "fail": 0})
        series.append({"t": b, "ok": it["ok"], "fail": it["fail"]})

    pool_accounts = []
    try:
        r = gw("GET", "/pool", timeout=10)
        r.raise_for_status()
        pool_accounts = (r.json().get("pool") or {}).get("accounts") or []
    except Exception:
        pass
    rates = settings.get("rate_limit_models") if isinstance(settings.get("rate_limit_models"), dict) else {}
    all_models = sorted(set(list(rates.keys()) + list(model_used60.keys()) + list(per_model.keys()) + list(disabled)))
    models = []
    for m in all_models:
        pm = per_model.get(m, {})
        r429 = recent_429.get(m, {})
        models.append({
            "model": m,
            "disabled": m in disabled,
            "rpm": int(rates.get(m) or 0),
            "used_60s": int(model_used60.get(m, 0)),
            "rate_limited_1h": int(r429.get("count", 0)),
            "last_429": r429.get("last") or 0,
            "requests": int(pm.get("requests", 0)),
            "fail": int(pm.get("fail", 0)),
            "avg_latency": int(pm.get("lat_sum", 0.0) / pm["lat_n"]) if pm.get("lat_n") else 0,
        })
    models.sort(key=lambda m: (-(m["rate_limited_1h"] + m["used_60s"]), m["model"]))

    return {
        "ok": True,
        "totals": totals,
        "latency": lat_stats,
        "series": series,
        "models": models,
        "limits": {"global_rpm": int(settings.get("rate_limit_rpm") or 0), "used_60s": used60},
        "accounts": [{"name": a.get("name"), "status": a.get("status"),
                      "cooldown_remaining_s": a.get("cooldown_remaining_s"),
                      "models": a.get("models"), "photon": a.get("photon"),
                      "dead_reason": a.get("dead_reason"), "last_error": a.get("last_error")}
                     for a in pool_accounts],
        "recent": rows[:limit],
    }


def _app_accounts():
    raw = read_raw()
    out = []
    for i, e in enumerate(raw_entries(raw)):
        d = e if isinstance(e, dict) else {}
        _k, _t, app_token = split_cred(d)
        if not app_token:
            continue
        name = str(d.get("name") or "").strip() or f"账号 #{i + 1}"
        out.append({"idx": i, "name": name, "token": app_token})
    return out


@app.get("/panel/api/tasks")
def api_tasks_scan(req: Request):
    deny = guard(req)
    if deny:
        return deny
    if bh_tasks is None:
        return JSONResponse(status_code=500, content={"ok": False, "error": "bohrium_tasks not loaded"})
    accounts = []
    for a in _app_accounts():
        try:
            face = bh_tasks.scan(a["token"])
        except Exception as ex:
            face = {"ok": False, "error": f"{type(ex).__name__}: {str(ex)[:200]}"}
        accounts.append({"idx": a["idx"], "name": a["name"], "scan": face})
    return {"ok": True, "accounts": accounts}


@app.post("/panel/api/tasks/run")
async def api_tasks_run(req: Request):
    deny = guard(req)
    if deny:
        return deny
    if bh_tasks is None:
        return JSONResponse(status_code=500, content={"ok": False, "error": "bohrium_tasks not loaded"})
    try:
        body = await req.json()
    except Exception:
        body = {}
    only = body.get("idx") if isinstance(body, dict) else None
    results = []
    for a in _app_accounts():
        if only is not None and str(a["idx"]) != str(only):
            continue
        try:
            r = bh_tasks.run(a["token"])
        except Exception as ex:
            r = {"ok": False, "actions": [], "error": f"{type(ex).__name__}: {str(ex)[:200]}"}
        results.append({"idx": a["idx"], "name": a["name"], "result": r})
    return {"ok": True, "results": results}


_login_states: dict = {}
_login_lock = threading.Lock()
LOGIN_TTL = 600
LOGIN_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36")


def _login_origin(req: Request) -> str:
    proto = req.headers.get("x-forwarded-proto") or req.url.scheme or "http"
    host = req.headers.get("x-forwarded-host") or req.headers.get("host") or "127.0.0.1:8793"
    return f"{proto}://{host}"


def _normalize_login_token(raw) -> str:
    s = str(raw or "").replace("\n", "").replace("\r", "").strip()
    if s.lower().startswith("authorization:"):
        s = s.split(":", 1)[1].strip()
    if s.lower().startswith("bearer "):
        s = s[7:].strip()
    if "brmToken=" in s:
        s = s.split("brmToken=", 1)[1].split(";", 1)[0].strip().strip('"\'')
    return s.strip().strip('"\'')


@app.get("/panel/login.html")
def login_page():
    p = ROOT / "panel" / "login.html"
    if not p.exists():
        return JSONResponse(status_code=404, content={"error": "login page missing"})
    resp = FileResponse(p, media_type="text/html; charset=utf-8")
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.post("/panel/api/login/start")
def api_login_start(req: Request):
    deny = guard(req)
    if deny:
        return deny
    state = secrets.token_hex(16)
    now = time.time()
    with _login_lock:
        for k in list(_login_states):
            if now - _login_states[k]["ts"] > LOGIN_TTL:
                _login_states.pop(k, None)
        _login_states[state] = {"ts": now, "status": "pending"}
    origin = _login_origin(req)
    return {"ok": True, "state": state, "url": f"{origin}/panel/login.html?state={state}"}


@app.get("/panel/api/login/poll")
def api_login_poll(req: Request, state: str = ""):
    st = _login_states.get(state)
    if not st:
        return {"ok": False, "status": "expired", "message": "登录请求不存在或已过期"}
    return {"ok": True, "status": st.get("status"), "message": st.get("message", ""),
            "account": st.get("account", "")}


@app.post("/panel/api/login/accept")
async def api_login_accept(req: Request):
    try:
        body = await req.json()
    except Exception:
        return JSONResponse(status_code=400, content={"ok": False, "error": "invalid json"})
    state = str((body or {}).get("state") or "")
    token = _normalize_login_token((body or {}).get("token") or "")
    with _login_lock:
        st = _login_states.get(state)
    if not st:
        return JSONResponse(status_code=404, content={"ok": False, "error": "登录请求不存在或已过期，请回到控制台重新发起"})
    if st.get("status") == "done":
        return {"ok": True, "account": st.get("account", ""), "message": "已登录"}
    if not token or len(token) < 40:
        return JSONResponse(status_code=400, content={"ok": False, "error": "token 缺失或格式不对"})
    try:
        r = requests.get("https://www.bohrium.com/bohrapi/v1/account/info",
                         headers={"authorization": "Bearer " + token, "accept": "application/json",
                                  "x-bohrium-platform": "web", "user-agent": LOGIN_UA}, timeout=20)
        info = {}
        if r.status_code == 200:
            info = (r.json() or {}).get("data") or {}
        if r.status_code != 200 or not info.get("userId"):
            detail = ""
            try:
                detail = ((r.json() or {}).get("error") or {}).get("msg") or ""
            except Exception:
                pass
            return JSONResponse(status_code=400, content={"ok": False, "error": detail or f"令牌校验失败 HTTP {r.status_code}"})
    except Exception as e:
        return JSONResponse(status_code=502, content={"ok": False, "error": f"校验令牌时请求失败: {type(e).__name__}"})

    user_name = str(info.get("userName") or "").strip()
    name = ("bohr-" + user_name) if user_name else f"bohr-{info.get('userId')}"
    raw = read_raw()
    entries = raw_entries(raw)
    dup = False
    for e in entries:
        if not isinstance(e, dict):
            continue
        _k, _t, at = split_cred(e)
        if at == token:
            dup = True
            break
    if not dup:
        entries.append({"name": name, "enabled": True, "app_token": token})
        write_entries(raw, entries)
        try:
            reload_gateway(True)
        except Exception:
            pass
    msg = "账号已存在（令牌未变）" if dup else "已添加账号"
    with _login_lock:
        st.update(status="done", account=name, message=msg)
    return {"ok": True, "account": name, "duplicate": dup, "message": msg}


def _refresh_app_tokens(force: bool = False, threshold_days: int = 30) -> list:
    """app_token 剩余 < threshold_days 天时续期（POST refresh_token → 新 90 天），并写回账号文件。"""
    results = []
    if bh_tasks is None:
        return [{"ok": False, "message": "bohrium_tasks not loaded"}]
    raw = read_raw()
    entries = raw_entries(raw)
    now = time.time()
    changed = False
    for e in entries:
        if not isinstance(e, dict):
            continue
        _k, _t, at = split_cred(e)
        if not at:
            continue
        exp = bh_tasks.jwt_exp(at)
        left_days = (exp - now) / 86400 if exp else None
        name = str(e.get("name") or "")
        if not force and left_days is not None and left_days > threshold_days:
            continue
        ok, nt, err = bh_tasks.refresh_token(at)
        if ok and nt:
            e["app_token"] = nt
            changed = True
            results.append({"name": name, "ok": True,
                            "days_left": round((bh_tasks.jwt_exp(nt) - now) / 86400, 1),
                            "message": "已续期"})
        else:
            results.append({"name": name, "ok": False,
                            "days_left": round(left_days, 1) if left_days else None,
                            "message": err or "续期失败"})
    if changed:
        write_entries(raw, entries)
        try:
            reload_gateway(True)
        except Exception:
            pass
    return results


@app.post("/panel/api/tokens/refresh")
def api_tokens_refresh(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        res = _refresh_app_tokens(force=True)
    except Exception as e:
        return JSONResponse(status_code=500, content={"ok": False, "error": str(e)[:200]})
    return {"ok": True, "results": res}


@app.get("/panel/api/tokens")
def api_tokens_status(req: Request):
    deny = guard(req)
    if deny:
        return deny
    out = []
    raw = read_raw()
    for e in raw_entries(raw):
        if not isinstance(e, dict):
            continue
        _k, _t, at = split_cred(e)
        if not at:
            continue
        exp = bh_tasks.jwt_exp(at) if bh_tasks else 0
        out.append({"name": str(e.get("name") or ""), "exp": int(exp) if exp else 0,
                    "days_left": round((exp - time.time()) / 86400, 1) if exp else None})
    return {"ok": True, "tokens": out}


@app.get("/panel/api/models")
def api_models(req: Request):
    deny = guard(req)
    if deny:
        return deny
    try:
        r = gw("GET", "/v1/models", timeout=40)
        return {"ok": r.status_code == 200, "status": r.status_code,
                "data": (r.json().get("data") if r.content else []) or []}
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {str(e)[:160]}", "data": []}


def _tail_lines(path: Path, limit: int) -> list[str]:
    try:
        size = path.stat().st_size
    except FileNotFoundError:
        return []
    block = 256 * 1024
    with path.open("rb") as f:
        start = max(0, size - block * 4)
        f.seek(start)
        data = f.read()
    lines = data.decode("utf-8", errors="replace").splitlines()
    if start > 0 and lines:
        lines = lines[1:]
    return lines[-limit:]


@app.get("/panel/api/usage")
def api_usage(req: Request, limit: int = 200):
    deny = guard(req)
    if deny:
        return deny
    limit = max(1, min(2000, limit))
    rows = []
    for line in _tail_lines(USAGE_LOG, limit):
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except Exception:
            continue
    rows.reverse()
    totals = {"requests": len(rows), "ok": 0, "fail": 0,
              "prompt_tokens": 0, "completion_tokens": 0}
    by_model = {}
    for x in rows:
        if x.get("ok"):
            totals["ok"] += 1
        else:
            totals["fail"] += 1
        totals["prompt_tokens"] += int(x.get("prompt_tokens") or 0)
        totals["completion_tokens"] += int(x.get("completion_tokens") or 0)
        m = x.get("model") or "(unknown)"
        e = by_model.setdefault(m, {"requests": 0, "tokens": 0})
        e["requests"] += 1
        e["tokens"] += int(x.get("total_tokens") or 0)
    top_models = sorted(by_model.items(), key=lambda kv: -kv[1]["requests"])[:12]
    return {"ok": True, "rows": rows, "totals": totals,
            "by_model": [{"model": k, **v} for k, v in top_models]}


def _token_refresh_loop():
    time.sleep(20)
    while True:
        try:
            res = _refresh_app_tokens(force=False)
            for r in res:
                print(f"[token-refresh] {r.get('name')}: {r.get('message')} days_left={r.get('days_left')}", flush=True)
        except Exception as e:
            print(f"[token-refresh] error: {e}", flush=True)
        time.sleep(6 * 3600)


threading.Thread(target=_token_refresh_loop, daemon=True, name="bohrium-token-refresh").start()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=int(os.environ.get("PANEL_PORT", "8792")),
                log_level="info")
