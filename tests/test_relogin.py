# -*- coding: utf-8 -*-
"""验证「定时开抢时会话失效 → 自动重新登录」的修复。

背景（用户实际遇到）：
  12:00 点「开始定时」，12:48 才登录，13:00 开抢时：
  - 调度器用的是启动时的配置快照（token 是更早的）
  - 而且旧逻辑「只要 token 非空就不登录」
  => 服务器回 code=300 用户未登录，且被当成永久失败直接停止。

修复后应当满足：
  A. 开抢前会主动校验会话，发现失效就自动重登 —— 第一次下单就成功
  B. 下单途中 token 失效（code=300）会重新登录并继续重试，不再直接放弃

用法： python tests/test_relogin.py
"""
from __future__ import annotations

import json
import os
import sys
import threading
import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

# ★ 必须在 import app.* 之前设置，否则会写坏项目 config.json
os.environ["RESERVE_CONFIG"] = os.path.join(os.environ["TEMP"], "relogin-test.json")
try:
    os.remove(os.environ["RESERVE_CONFIG"])
except OSError:
    pass

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer  # noqa: E402

PASS, FAIL = [], []


def check(name, cond, extra=""):
    (PASS if cond else FAIL).append(name)
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"   {extra}" if extra and not cond else ""))


class State:
    def __init__(self):
        self.valid_token = ""
        self.login_count = 0
        self.book_count = 0
        self.revoke_on_first_book = False
        self.reserve_calls = []


def make_server(state: State):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _send(self, obj):
            b = json.dumps(obj, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json;charset=UTF-8")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def _token(self):
            return self.headers.get("token") or ""

        def do_GET(self):
            if "login/publicKey" in self.path:
                # 用一个真能解析的公钥由调用方注入，这里给占位由 client 侧 patch
                return self._send({"code": 0, "data": {
                    "publicKey": state.pubkey, "nonceStr": "abcd1234" * 4}})
            if "room/getAll" in self.path:
                if self._token() != state.valid_token:
                    return self._send({"code": 300, "message": "用户未登录，请重新登录"})
                return self._send({"code": 0, "data": [{"roomId": 1, "roomName": "测试区"}]})
            if "/ic-web/reserve" in self.path:
                return self._send({"code": 0, "data": [{
                    "devId": 100495052, "devName": "2F-A001", "roomId": 100492994,
                    "resvRule": {"ruleId": 1, "earliestResvTime": 0,
                                 "minResvTime": 60, "maxResvTime": 300}}]})
            return self._send({"code": 0, "data": {}})

        def do_POST(self):
            ln = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(ln) if ln else b""
            if "login/user" in self.path:
                state.login_count += 1
                state.valid_token = f"TOKEN-{state.login_count}"
                return self._send({"code": 0, "message": "登录成功",
                                   "data": {"token": state.valid_token,
                                            "accNo": 100000001}})
            if "reserve/seat" in self.path:
                state.book_count += 1
                state.reserve_calls.append(self._token())
                # 模拟 token 在下单瞬间失效
                if state.revoke_on_first_book and state.book_count == 1:
                    state.valid_token = "REVOKED"
                    return self._send({"code": 300, "message": "用户未登录，请重新登录"})
                if self._token() != state.valid_token:
                    return self._send({"code": 300, "message": "用户未登录，请重新登录"})
                return self._send({"code": 0, "message": "新增成功",
                                   "data": {"resvId": 1,
                                            "resvDevInfoList": [
                                                {"devId": 100495052, "devName": "2F-A001"}]}})
            return self._send({"code": 0, "data": {}})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def main() -> int:
    import base64
    from app import config as cfgmod, adapters
    from app.scheduler import Scheduler
    from app.httpclient import Client

    # 复用 selftest 里的 RSA 工具（只加载函数，不跑测试）
    src = open(os.path.join(ROOT, "tests", "selftest.py"), encoding="utf-8").read()
    ns = {"__name__": "_h", "__file__": os.path.join(ROOT, "tests", "selftest.py")}
    exec(compile(src.split("def main()")[0], "h", "exec"), ns)
    n, e, d = ns["gen_rsa"](1024)
    pubkey = base64.b64encode(ns["pkcs1_der"](n, e)).decode()

    state = State()
    state.pubkey = pubkey
    srv, base = make_server(state)
    tmr = (datetime.date.today() + datetime.timedelta(days=1)).isoformat()

    def save_cfg(token: str):
        cfg = {
            "base_url": base,
            "account": {"username": "100000001", "password": "pw"},
            "target": {"space_id": "100492994", "seat_id": "100495052",
                       "slot": "morning", "reserve_date": tmr},
            "schedule": {"retry": True, "retry_max": None,
                         "retry_interval_ms": 300, "retry_timeout_s": 20,
                         "prewarm": False},
            "session": {"auto_login": True},
        }
        cfg["session"]["account_hash"] = cfgmod.acct_hash(cfg)
        cfg["session"]["token"] = token
        cfg["session"]["cookie"] = ""
        cfg["session"]["acc_no"] = 100000001
        cfgmod.save(cfg, maintain=True)
        return cfgmod.load()

    # ---------- 场景 A：开抢前 token 已过期 ----------
    print()
    print("=" * 74)
    print("  A. 开抢前 token 已过期 —— 应自动重登，第一次下单就成功")
    print("=" * 74)
    adapters.IcAdapter._session_cache = None
    state.valid_token = "SERVER-TRUE"     # 服务器真正的有效 token
    state.login_count = 0
    state.book_count = 0
    state.revoke_on_first_book = False
    save_cfg("STALE-OLD-TOKEN")           # 配置里是过期 token

    logs = []
    sch = Scheduler(lambda lv, m: logs.append(f"{lv} {m}"))
    sch.trigger_after(delay_s=0.1)
    import time
    t0 = time.time()
    while time.time() - t0 < 25:
        if sch.state_snapshot()["status"] in ("success", "failed", "stopped"):
            break
        time.sleep(0.05)
    st = sch.state_snapshot()["status"]
    print(f"  status={st}  下单次数={state.book_count}  登录次数={state.login_count}")
    print(f"  下单时携带的 token: {state.reserve_calls}")
    check("★ 最终成功", st == "success", st)
    check("★ 开抢前主动重登了", state.login_count >= 1, str(state.login_count))
    check("★ 第一次下单就用了新 token（没白浪费请求）",
          state.book_count == 1, str(state.book_count))
    check("没把旧 token 拿去下单",
          all(t != "STALE-OLD-TOKEN" for t in state.reserve_calls),
          str(state.reserve_calls))

    # ---------- 场景 B：下单途中 token 失效 ----------
    print()
    print("=" * 74)
    print("  B. 下单途中 token 失效（code=300）—— 应重登后继续，不直接停止")
    print("=" * 74)
    adapters.IcAdapter._session_cache = None
    state.valid_token = "SERVER-TRUE2"
    state.login_count = 0
    state.book_count = 0
    state.reserve_calls = []
    state.revoke_on_first_book = True     # 第一次下单就让 token 失效
    save_cfg("FRESH-OK-TOKEN")

    logs2 = []
    sch2 = Scheduler(lambda lv, m: logs2.append(f"{lv} {m}"))
    sch2.trigger_after(delay_s=0.1)
    t0 = time.time()
    while time.time() - t0 < 25:
        if sch2.state_snapshot()["status"] in ("success", "failed", "stopped"):
            break
        time.sleep(0.05)
    st2 = sch2.state_snapshot()["status"]
    print(f"  status={st2}  下单次数={state.book_count}  登录次数={state.login_count}")
    print(f"  下单时的 token 序列: {state.reserve_calls}")
    check("★ 最终成功（没有因 300 直接停止）", st2 == "success", st2)
    check("★ 中途触发了重新登录", state.login_count >= 1, str(state.login_count))
    check("★ 重登后继续重试了下单", state.book_count >= 2, str(state.book_count))
    check("日志里明确说了会话失效并重登",
          any("会话失效" in x for x in logs2), str(logs2[-6:]))
    check("日志里没有「不可重试的错误」",
          not any("不可重试的错误" in x for x in logs2), str(logs2[-6:]))

    # ---------- 场景 C：参数错误仍应停止 ----------
    print()
    print("=" * 74)
    print("  C. 真·确定性错误（code=100）仍应立即停止")
    print("=" * 74)
    from app.adapters import classify_failure
    from app.httpclient import Response
    kind, _ = classify_failure(Response(200, {}, json.dumps(
        {"code": 100, "message": "请求参数错误"}).encode(), 5))
    check("code=100 仍判为 permanent", kind == "permanent", kind)
    kind2, _ = classify_failure(Response(200, {}, json.dumps(
        {"code": 300, "message": "用户未登录，请重新登录"}).encode(), 5))
    check("code=300 判为 relogin（不再 permanent）", kind2 == "relogin", kind2)

    srv.shutdown()
    try:
        os.remove(os.environ["RESERVE_CONFIG"])
    except OSError:
        pass

    print()
    print("=" * 74)
    print(f"  结果: {len(PASS)} 通过, {len(FAIL)} 失败")
    for f in FAIL:
        print("   FAIL:", f)
    print("=" * 74)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
