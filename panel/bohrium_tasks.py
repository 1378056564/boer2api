#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""玻尔账号任务/福利：扫描（只读）与尽力完成（供面板「任务」页调用）。

涉及接口（来自社区 magpie 插件协议）：
  - club.bohrium.com/api/plaza/tasks + /claim  —— 每日任务（当前 403 临时下线）
  - sb-cloud.dp.tech/api/v1/query-events         —— 每日任务完成上报（web/文献/写作/App 端）
  - scix LLM chat（带 queryTaskKey）              —— 客户端任务
  - www.bohrium.com/bohrapi/v1/account/user/integral_receive   —— 签到/积分领取
  - platform-gateway/v1/membership/receive_photon (client_register) —— 客户端首登福利
  - platform-gateway/v1/novice_task/list + /done —— 新手任务
  - /api/academic-writing/upgrade-reward          —— 学术写作升级赠送（当前 404）
"""
from __future__ import annotations

import base64
import json
import time
import uuid

import requests

ORIGIN = "https://www.bohrium.com"
CLUB = "https://club.bohrium.com"
SB = "https://sb-cloud.dp.tech"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36")
CLUB_PUBLISHER = "bohrium-user-community"
CLUB_APP_TASK_KEYS = {
    "bohrium_science_space_web", "bohrium_literature_reading",
    "bohrium_academic_writing", "bohrium_science_space_app",
}


def _headers(token: str, web_params: bool = False) -> dict:
    h = {
        "authorization": "Bearer " + token,
        "accept": "application/json",
        "origin": ORIGIN,
        "referer": ORIGIN + "/",
        "user-agent": UA,
        "x-bohrium-platform": "web",
        "content-type": "application/json",
    }
    if web_params:
        p = base64.b64encode(json.dumps({"loginSource": "phone_code", "utmSource": ""}).encode()).decode()
        h["x-bohrium-params"] = p
        h["content-language"] = "zh-cn"
    return h


def _club_headers(token: str) -> dict:
    return {
        "x-bohrium-platform": "web",
        "x-plaza-daily-task-gateway": "production",
        "origin": CLUB,
        "referer": CLUB + "/",
        "content-type": "application/json",
        "user-agent": UA,
        "authorization": "Bearer " + token,
    }


def _get(url: str, headers: dict, timeout: float = 25):
    try:
        r = requests.get(url, headers=headers, timeout=timeout)
        return r.status_code, r.text
    except Exception as e:
        return 0, f"{type(e).__name__}: {e}"


def _post(url: str, headers: dict, body, timeout: float = 30):
    try:
        r = requests.post(url, headers=headers, json=body, timeout=timeout)
        return r.status_code, r.text
    except Exception as e:
        return 0, f"{type(e).__name__}: {e}"


def _j(text: str):
    try:
        return json.loads(text)
    except Exception:
        return None


def _err_msg(j, text=""):
    if isinstance(j, dict):
        e = j.get("error")
        if isinstance(e, dict):
            return str(e.get("msg") or e.get("message") or "")[:200]
        if isinstance(e, str) and e:
            return e[:200]
        for k in ("msg", "message"):
            if j.get(k):
                return str(j.get(k))[:200]
    return (text or "")[:160]


def _exec_header(question: str = "") -> str:
    now = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())
    h = {
        "version": 1, "storeId": str(uuid.uuid4()), "rootSessionId": str(uuid.uuid4()),
        "sessionId": str(uuid.uuid4()), "callId": str(uuid.uuid4()),
        "purpose": "agent", "scenario": "local_agent", "recoveryAttempt": 0,
        "rootRunId": str(uuid.uuid4()), "runId": str(uuid.uuid4()),
        "sessionCreatedAt": now, "question": (question or "")[:512],
    }
    return base64.urlsafe_b64encode(
        json.dumps(h, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).decode("ascii").rstrip("=")


# ---------------------------------------------------------------------------
# 只读扫描
# ---------------------------------------------------------------------------
def get_account(token: str) -> dict:
    st, t = _get(ORIGIN + "/bohrapi/v1/account/info", _headers(token))
    j = _j(t) or {}
    d = j.get("data") if isinstance(j, dict) else None
    return d if isinstance(d, dict) else {}


def get_integral(token: str) -> dict:
    st, t = _get(ORIGIN + "/bohrapi/v1/account/user/integral", _headers(token))
    j = _j(t) or {}
    d = j.get("data") if isinstance(j, dict) else None
    return d if isinstance(d, dict) else {}


def fetch_club_tasks(token: str) -> dict:
    st, t = _get(CLUB + "/api/plaza/tasks", _club_headers(token))
    j = _j(t) or {}
    if st == 200 and isinstance(j, dict):
        d = j.get("data") or j.get("result") or {}
        raw = d.get("list") if isinstance(d, dict) else None
        if not isinstance(raw, list):
            raw = d.get("tasks") if isinstance(d, dict) and isinstance(d.get("tasks"), list) else []
        tasks = []
        for x in raw:
            if not isinstance(x, dict):
                continue
            pub = x.get("publisher")
            if pub is not None and pub != CLUB_PUBLISHER:
                continue
            tasks.append({
                "taskKey": x.get("taskKey") or "",
                "title": x.get("titleZh") or x.get("title") or x.get("taskKey") or "",
                "status": x.get("status"),
                "reward": x.get("rewardAmount") or 0,
                "publisher": pub or "",
            })
        return {"ok": True, "taskDate": d.get("taskDate") if isinstance(d, dict) else "",
                "tasks": tasks}
    return {"ok": False, "status_code": st, "message": _err_msg(j, t) or f"HTTP {st}", "tasks": []}


def scan(token: str) -> dict:
    out: dict = {"ok": True}
    info = get_account(token)
    out["identity"] = {
        "userId": info.get("userId"), "userName": info.get("userName"),
        "isBindCarsi": info.get("isBindCarsi"), "phoneVerify": info.get("phoneVerify"),
        "loginSource": info.get("loginSource"),
    }
    integ = get_integral(token)
    out["photon"] = integ.get("balance")
    out["photon_total_cost"] = integ.get("totalCost")

    st, t = _get(ORIGIN + "/platform-gateway/v1/benefits/quota/info", _headers(token, True))
    q = (_j(t) or {}).get("data") or {}
    out["quota"] = {k: q.get(k) for k in ("total", "quotaTotal", "quotaAvailable", "extraTotal",
                                           "extraExpireTime", "nextResetDate")}
    st, t = _get(ORIGIN + "/platform-gateway/v1/membership/info", _headers(token, True))
    m = (_j(t) or {}).get("data") or {}
    out["membership"] = {k: m.get(k) for k in ("level", "isFree", "expireDate", "photonNumber")}

    out["club"] = fetch_club_tasks(token)

    st, t = _get(ORIGIN + "/bohrapi/v1/sigma-search/api/v1/scix/membership/client-activity?channel=scix-desktop",
                 _headers(token))
    cj = (_j(t) or {}).get("data") or {}
    out["client_benefit"] = {k: cj.get(k) for k in ("newUserBenefitFirstLogin", "isWithinActivityPeriod",
                                                     "hasOldActivityLogin", "newUserBenefitWithinPeriod")}

    st, t = _get(ORIGIN + "/api/academic-writing/upgrade-reward", _headers(token))
    if st == 200:
        aj = _j(t) or {}
        got = aj.get("received") if isinstance(aj, dict) and "received" in aj else \
            (aj.get("data") or {}).get("received") if isinstance(aj, dict) else None
        out["academic_writing"] = {"available": True, "received": got}
    else:
        out["academic_writing"] = {"available": False, "status_code": st,
                                    "message": "接口不可用（404）" if st == 404 else f"HTTP {st}"}

    st, t = _get(ORIGIN + "/platform-gateway/v1/novice_task/list?scene=novice_task_membership",
                 _headers(token, True))
    nj = _j(t) or {}
    nd = nj.get("data") or {}
    out["novice"] = {
        "isShow": nd.get("isShowNoviceTask"), "isAllDone": nd.get("isAllTaskDone"),
        "tasks": [{"key": x.get("taskKey"), "title": x.get("title") or x.get("taskName") or x.get("taskKey"),
                    "status": x.get("taskStatus")}
                   for x in (nd.get("tasks") or []) if isinstance(x, dict)],
    }

    st, t = _get(ORIGIN + "/platform-gateway/v1/activity/invite/detail?activityId=2", _headers(token, True))
    ij = _j(t) or {}
    idd = ij.get("data") if isinstance(ij, dict) and isinstance(ij.get("data"), dict) else (ij if isinstance(ij, dict) else {})
    out["invite"] = {k: idd.get(k) for k in ("invitedCount", "maxInvites", "invitee", "status") if k in idd}
    return out


# ---------------------------------------------------------------------------
# 执行（尽量完成任务/领取奖励）
# ---------------------------------------------------------------------------
def _query_event(token: str, uid: str, org_id: str, task_key: str) -> tuple[bool, str]:
    qid = str(uuid.uuid4())
    body = {
        "userId": int(uid), "orgId": int(org_id), "queryId": qid,
        "queryTime": int(time.time()),
        "eventKey": f"{uid}:{org_id}:{qid}",
        "task_key": task_key,
    }
    st, t = _post(SB + "/api/v1/query-events",
                  {"authorization": "Bearer " + token, "content-type": "application/json",
                   "origin": ORIGIN, "accept": "application/json", "user-agent": UA},
                  body, timeout=30)
    j = _j(t) or {}
    if st == 200 and isinstance(j, dict) and j.get("ok") is True:
        return True, "已上报"
    return False, _err_msg(j, t) or f"HTTP {st}"


def _client_task(token: str) -> tuple[bool, str]:
    """客户端任务：走 scix LLM chat/completions + queryTaskKey=bohrium_science_space_client。"""
    url = (ORIGIN + "/bohrapi/v1/sigma-search/api/v1/scix/llm/chat/completions?tag=shrimp-brain-v2")
    body = {
        "model": "dsflash-high",
        "messages": [{"role": "user", "content": "你好，请用一句话介绍你自己。"}],
        "max_tokens": 64, "stream": False,
        "queryTaskKey": "bohrium_science_space_client",
    }
    headers = {
        "authorization": "Bearer " + token,
        "content-type": "application/json",
        "accept": "application/json",
        "x-bohrium-platform": "web",
        "user-agent": UA,
        "X-SciX-Runtime": "client",
        "traceparent": "00-" + uuid.uuid4().hex + "-" + uuid.uuid4().hex[:16] + "-01",
        "x-scix-execution": _exec_header("bohrium_science_space_client"),
    }
    st, t = _post(url, headers, body, timeout=120)
    if st == 200:
        return True, "已触发客户端对话"
    return False, _err_msg(_j(t), t) or f"HTTP {st}"


def run(token: str) -> dict:
    actions: list[dict] = []

    def log(action: str, ok: bool, message: str) -> None:
        actions.append({"action": action, "ok": bool(ok), "message": str(message)[:300]})

    info = get_account(token)
    uid = str(info.get("userId") or "")
    org_id = str(info.get("orgId") or "")
    is_carsi = bool(info.get("isBindCarsi"))

    # 1) club 每日任务
    club = fetch_club_tasks(token)
    if not club.get("ok"):
        log("每日任务", False, club.get("message") or "不可用")
    else:
        tasks = club.get("tasks") or []
        claimable = [x for x in tasks if x.get("status") == -1]
        for x in claimable:
            st, t = _post(CLUB + "/api/plaza/tasks/claim", _club_headers(token),
                          {"taskKey": x.get("taskKey"), "publisher": CLUB_PUBLISHER})
            j = _j(t) or {}
            ok = st == 200 and isinstance(j, dict) and j.get("code", 0) in (0, None)
            log("领取任务 " + str(x.get("title") or x.get("taskKey")), ok,
                "已领取" if ok else (_err_msg(j, t) or f"HTTP {st}"))
        # 领取后再看进行中的任务，尝试上报完成
        club2 = fetch_club_tasks(token)
        pending = [x for x in (club2.get("tasks") or []) if x.get("status") == 0]
        for x in pending:
            key = str(x.get("taskKey") or "")
            title = str(x.get("title") or key)
            if key == "bohrium_science_space_client":
                ok, msg = _client_task(token)
            elif key in CLUB_APP_TASK_KEYS:
                ok, msg = _query_event(token, uid, org_id, key)
            else:
                ok, msg = False, "未支持的 taskKey"
            log("完成任务 " + title, ok, msg)
        if not claimable and not pending:
            log("每日任务", True, "暂无可领取/进行中的任务")

    # 2) 每日签到 / 积分领取（普通账号已下线；CARSI 账号有每日 300）
    if is_carsi:
        st, t = _get(ORIGIN + "/bohrapi/v1/account/user/integral_receive?eventSubject=carsiLogin",
                     _headers(token))
        j = _j(t) or {}
        ok = st == 200 and (j.get("code") in (0, None))
        log("CARSI 每日签到", ok, "已领取" if ok else (_err_msg(j, t) or f"HTTP {st}"))
    else:
        st, t = _get(ORIGIN + "/bohrapi/v1/account/user/integral_receive", _headers(token))
        j = _j(t) or {}
        ok = st == 200 and (j.get("code") in (0, None))
        log("每日签到积分", ok, "已尝试领取" if ok else (_err_msg(j, t) or f"HTTP {st}"))

    # 3) 客户端首登福利
    st, t = _get(ORIGIN + "/bohrapi/v1/sigma-search/api/v1/scix/membership/client-activity?channel=scix-desktop",
                 _headers(token))
    cj = (_j(t) or {}).get("data") or {}
    if cj.get("newUserBenefitFirstLogin"):
        st, t = _post(ORIGIN + "/platform-gateway/v1/membership/receive_photon", _headers(token, True),
                      {"eventSubject": "client_register"})
        j = _j(t) or {}
        ok = st == 200 and (j.get("code") in (0, None))
        log("客户端首登赠送", ok, "已领取" if ok else (_err_msg(j, t) or f"HTTP {st}"))
    else:
        log("客户端首登赠送", True, "当前账号不符合领取条件（已领/活动期外）")

    # 4) 新手任务
    st, t = _get(ORIGIN + "/platform-gateway/v1/novice_task/list?scene=novice_task_membership",
                 _headers(token, True))
    nd = (_j(t) or {}).get("data") or {}
    ntasks = [x for x in (nd.get("tasks") or []) if isinstance(x, dict)]
    done_n = 0
    for x in ntasks:
        try:
            s0 = int(x.get("taskStatus") or 0)
        except Exception:
            s0 = 0
        if s0 >= 2:
            continue
        key = str(x.get("taskKey") or "")
        if not key:
            continue
        st, t = _post(ORIGIN + "/platform-gateway/v1/novice_task/done", _headers(token, True),
                      {"action": key, "scene": "novice_task_membership"})
        j = _j(t) or {}
        ok = st == 200 and (j.get("code") in (0, None))
        if ok:
            done_n += 1
        log("新手任务 " + (str(x.get("title") or key)), ok,
            "已完成" if ok else (_err_msg(j, t) or f"HTTP {st}"))
    if not ntasks:
        log("新手任务", True, "当前账号没有新手任务")

    # 5) 学术写作升级赠送（接口在则尝试）
    st, t = _get(ORIGIN + "/api/academic-writing/upgrade-reward", _headers(token))
    if st == 200:
        aj = _j(t) or {}
        got = aj.get("received") if "received" in aj else (aj.get("data") or {}).get("received")
        if got is True:
            log("学术写作升级赠送", True, "已领取")
        else:
            st2, t2 = _post(ORIGIN + "/api/academic-writing/upgrade-reward", _headers(token), {})
            j2 = _j(t2) or {}
            ok = st2 == 200 and j2.get("code") in (0, None)
            log("学术写作升级赠送", ok, "已领取 +20000" if ok else (_err_msg(j2, t2) or f"HTTP {st2}"))
    else:
        log("学术写作升级赠送", False, "接口已下线（404）" if st == 404 else f"HTTP {st}")

    return {"ok": True, "actions": actions}


def jwt_exp(token: str) -> float:
    try:
        payload = str(token).split(".")[1]
        payload += "=" * (-len(payload) % 4)
        d = json.loads(base64.urlsafe_b64decode(payload))
        return float(d.get("exp") or 0)
    except Exception:
        return 0.0


def refresh_token(token: str) -> tuple[bool, str, str]:
    """续期 brmToken（POST /platform-gateway/v1/account/refresh_token）→ (ok, new_token, err)。
    实测：签发全新 90 天 JWT、旧令牌不吊销。"""
    try:
        r = requests.post(ORIGIN + "/platform-gateway/v1/account/refresh_token",
                          headers=_headers(token), json={"businessLine": "bohrium", "token": token},
                          timeout=25)
        j = _j(r.text) or {}
        if r.status_code == 200 and isinstance(j, dict) and j.get("code") in (0, None):
            nt = str((j.get("data") or {}).get("token") or "").strip()
            if nt:
                return True, nt, ""
            return False, "", "响应里没有新 token"
        return False, "", _err_msg(j, r.text) or f"HTTP {r.status_code}"
    except Exception as e:
        return False, "", f"{type(e).__name__}: {e}"
