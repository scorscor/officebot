"""本地管理台：和服务同一进程启动，默认只监听 127.0.0.1，可通过环境变量开放局域网和 Tailscale。

安全：
- 在本机用 127.0.0.1 打开不用登录；其他电脑用验证器（Google Authenticator 等）的动态码登录，之后靠 Cookie
- 校验 Host 头，防 DNS 重绑定；写操作要求自定义请求头 + JSON，防跨站请求伪造
- 密钥只写不读：接口永远不返回明文，只返回"已设置 / 来源 / 尾号"
"""
import asyncio, json, os, re, shutil, threading, time, urllib.parse
from datetime import datetime, timedelta
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo

import agent as agent_mod
import grants
import sessions
import settings
import console_features as features
import nodes
import qr

PAGE = Path(__file__).resolve().parent / "console.html"
COOKIE = "wecom_inbox_token"
LOCAL_TRUST = True          # 在运行服务的这台电脑上用 127.0.0.1 / localhost 打开：不用登录（测试里会关掉）
LOGIN_DAYS = 30             # 远程浏览器登录一次记住多少天
LOGIN_TRIES, LOGIN_LOCK = 5, 300      # 连续输错 5 次，锁 5 分钟
TASK_KIND = {"route": "主智能体判断", "propose": "出方案", "direct": "代回复同事", "peer": "节点提问"}
_SAID = re.compile(r"## (?:(\S+?)刚发来的消息|他新发来的这一句)\n")


def task_title(t: dict) -> tuple[str, str]:
    """管理台列表里显示的标题和类型。主智能体的任务单开头是几千字的规则，显示原话更看得懂。"""
    src, prompt = t.get("source"), t.get("prompt") or ""
    try:
        mi = json.loads(t.get("message_input") or "{}")
    except ValueError:
        mi = {}
    if src == "peer" and "\n问题：\n" in prompt:
        return prompt.rsplit("\n问题：\n", 1)[1].strip(), TASK_KIND[src]
    if src not in ("route", "propose", "direct"):
        return mi.get("raw") or prompt, TASK_KIND.get(src, "")      # raw：连发合并时他的原话（任务单里还带着说明）
    if isinstance(mi.get("judge"), dict):
        return f"判断「{mi['judge'].get('text') or ''}」是补充、叫停还是新的事", "连发判断"
    said, who = mi.get("raw") or mi.get("said"), None
    if not said:
        hits = list(_SAID.finditer(prompt))
        if hits:
            who, said = hits[-1].group(1), prompt[hits[-1].end():].strip()
    title = said or prompt
    return (f"{who}：{title}" if who and src != "route" else title), TASK_KIND[src]


def _num(v, name, lo, hi):
    try:
        x = float(v)
    except (TypeError, ValueError):
        raise ValueError(f"{name} 必须是数字")
    if not lo <= x <= hi:
        raise ValueError(f"{name} 应在 {lo}–{hi} 之间")
    return int(x) if x == int(x) else x


def app_defaults() -> dict:
    import inbox
    return inbox.AUTO_DEFAULTS


def validate(raw: dict) -> dict:
    """把页面提交的配置整理成 config.toml 的结构，不合法就抛 ValueError。"""
    tz = (raw.get("timezone") or "Asia/Shanghai").strip()
    try:
        ZoneInfo(tz)
    except Exception:
        raise ValueError(f"时区不认识：{tz}")
    cfg = {
        "timezone": tz,
        "use_wecom_cli": bool(raw.get("use_wecom_cli", True)),
        "console_port": int(_num(raw.get("console_port", 8765), "管理台端口", 1024, 65535)),
    }
    g = raw.get("agent") or {}
    dirs = g.get("dirs") or []
    if isinstance(dirs, str):
        dirs = [x.strip() for x in dirs.split("\n") if x.strip()]
    dirs = [str(Path(d).expanduser()) for d in dirs]
    for d in dirs:
        if not Path(d).is_absolute() or not Path(d).is_dir():
            raise ValueError(f"工作目录不存在或不是绝对路径：{d}")
    default_dir = str(Path(g["default_dir"]).expanduser()) if (g.get("default_dir") or "").strip() else ""
    if default_dir and default_dir not in dirs:
        raise ValueError("默认工作目录必须在允许的目录列表里")
    acmd = g.get("command") or []
    if isinstance(acmd, str):
        acmd = [x.strip() for x in acmd.split("\n") if x.strip()]
    sandbox = g.get("sandbox", "workspace-write")
    if sandbox not in agent_mod.SANDBOXES:
        raise ValueError(f"沙盒级别不对：{sandbox}")
    trigger = (g.get("trigger") or "codex").strip()
    if not 1 <= len(trigger) <= 16 or any(ch in trigger for ch in " ：:，,@#"):
        raise ValueError("触发词 1–16 个字，不能含空格和标点")
    allowed = g.get("allowed_users") or []
    if not isinstance(allowed, list) or not all(isinstance(x, str) and x for x in allowed):
        raise ValueError("可指挥成员格式不对")
    admins = g.get("admin_users") or []
    if not isinstance(admins, list) or not all(isinstance(x, str) and x for x in admins):
        raise ValueError("管理员格式不对")
    enabled = bool(g.get("enabled", False))
    # 不要求本机目录：可以只用节点干活
    cfg["agent"] = {"enabled": enabled, "trigger": trigger, "command": acmd or agent_mod.DEFAULT_COMMAND,
                    "dirs": dirs, "default_dir": default_dir, "sandbox": sandbox, "allowed_users": allowed, "admin_users": admins, "private_direct": bool(g.get("private_direct", False)),
                    "main": str(g.get("main") or "")[:40], "auto_propose": bool(g.get("auto_propose", True)), "group_reply": bool(g.get("group_reply", True)),
                    "cards": bool(g.get("cards", True)), "group_command": bool(g.get("group_command", True)), "group_task": bool(g.get("group_task", True)), "node_alert": bool(g.get("node_alert", True)), "session": bool(g.get("session", True)), "merge_seconds": _num(g.get("merge_seconds", 3), "连发合并等待（秒）", 0, 30), "commander_readonly": bool(g.get("commander_readonly", False)), "confirm_send": bool(g.get("confirm_send", False)), "progress": bool(g.get("progress", True)), "stream": bool(g.get("stream", True)),
                    "max_concurrent": int(_num(g.get("max_concurrent", 5), "同时运行数", 1, 5)),
                    "timeout_minutes": _num(g.get("timeout_minutes", 60), "任务超时（分钟）", 1, 720)}
    ar = raw.get("auto_reply") or {}
    cfg["auto_reply"] = {"enabled": bool(ar.get("enabled", True))}
    cfg["auto_reply"]["ack"] = str(ar.get("ack") or app_defaults()["ack"]).strip()
    if not 1 <= len(cfg["auto_reply"]["ack"]) <= 200:
        raise ValueError("收到回执 要 1–200 个字")
    if (raw.get("owner_name") or "").strip():
        cfg["owner_name"] = raw["owner_name"].strip()
    return cfg


def console_allowed_hosts(app) -> list[str]:
    """除本机外允许用哪些地址打开管理台（局域网 IP、Tailscale 地址、域名）：
    config.toml 的 console_allowed_hosts，加上环境变量 WECOM_CONSOLE_ALLOWED_HOSTS（逗号分隔，兼容老的安装方式）。"""
    raw = app.CONFIG.get("console_allowed_hosts") or []
    items = raw.split(",") if isinstance(raw, str) else [str(x) for x in raw]
    items += os.environ.get("WECOM_CONSOLE_ALLOWED_HOSTS", "").split(",")
    return list(dict.fromkeys(h.strip() for h in items if h.strip()))


def make_handler(app, token: str, port: int):
    auth = {"token": token, "fails": 0, "locked_until": 0.0}
    auth_lock = threading.RLock()
    local_hosts = {f"127.0.0.1:{port}", f"localhost:{port}"}
    allowed_hosts = set(local_hosts)
    allowed_hosts.update(f"{host}:{port}" for host in console_allowed_hosts(app))

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        # ---------- 工具 ----------
        def _send(self, code: int, body: bytes, ctype: str, extra: dict | None = None):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Frame-Options", "DENY")
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _json(self, obj, code=200):
            self._send(code, json.dumps(obj, ensure_ascii=False).encode(), "application/json; charset=utf-8")

        def _local(self) -> bool:
            """请求是不是从运行服务的这台电脑上、用本机地址发来的。两个条件都要满足，经代理转进来的不算。"""
            return self.client_address[0] in ("127.0.0.1", "::1") and self.headers.get("Host") in local_hosts

        def _authed(self) -> bool:
            if LOCAL_TRUST and self._local():
                return True
            c = SimpleCookie(self.headers.get("Cookie", ""))
            with auth_lock:
                return COOKIE in c and c[COOKIE].value == auth["token"]

        def _login_page(self, err: str = ""):
            box = "width:100%;padding:11px;border:1px solid #d5d9e0;border-radius:8px;font:22px/1.2 ui-monospace,Menlo,monospace;letter-spacing:8px;text-align:center;box-sizing:border-box"
            if settings.totp_bound():
                msg = {"1": "动态码不对或已经用过，请等它换一个再试。", "2": "输错次数太多，请 5 分钟后再试。"}.get(err, "")
                body = ("<p style='color:#6c7480;margin:0 0 16px'>打开手机上的验证器（Google Authenticator 等），输入 6 位动态码。登录一次后这个浏览器会记住 "
                        f"{LOGIN_DAYS} 天。</p>" + (f"<p style='color:#d64545'>{msg}</p>" if msg else "") +
                        "<form method=post action='/login'><input name=code inputmode=numeric autocomplete=one-time-code maxlength=6 "
                        f"pattern='[0-9]{{6}}' placeholder='000000' autofocus required style='{box}'>"
                        "<button style='margin-top:14px;width:100%;padding:10px;border:0;border-radius:8px;background:#3b5bdb;color:#fff;font:inherit;cursor:pointer'>登录</button></form>")
            else:
                body = ("<p style='color:#6c7480;margin:0'>远程登录还没有开启。请在运行服务的那台电脑上打开 "
                        f"<code>http://127.0.0.1:{port}</code>（本机打开不用登录），到「设置 → 系统 → 远程登录」绑定验证器，之后这里就可以用动态码登录。</p>")
            return self._send(401, (
                "<!doctype html><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
                "<title>登录 OfficeBot</title>"
                "<div style='font:15px/1.6 -apple-system,sans-serif;max-width:380px;margin:12vh auto;padding:0 20px'>"
                f"<h2 style='margin:0 0 6px'>登录 OfficeBot</h2>{body}</div>").encode(), "text/html; charset=utf-8")

        def _login(self):
            """远程浏览器提交动态码。"""
            if self.headers.get("Host") not in allowed_hosts:
                return self._send(403, "Host 不允许".encode(), "text/plain; charset=utf-8")
            n = min(int(self.headers.get("Content-Length") or 0), 200)
            code = urllib.parse.parse_qs(self.rfile.read(n).decode("utf-8", "replace")).get("code", [""])[0]
            with auth_lock:
                if time.time() < auth["locked_until"]:
                    return self._send(303, b"", "text/plain", {"Location": "/?e=2"})
                if settings.totp_check(code):
                    auth["fails"] = 0
                    return self._send(303, b"", "text/plain", {"Location": "/", "Set-Cookie":
                        f"{COOKIE}={auth['token']}; HttpOnly; SameSite=Strict; Path=/; Max-Age={LOGIN_DAYS * 86400}"})
                auth["fails"] += 1
                if auth["fails"] >= LOGIN_TRIES:
                    auth["fails"], auth["locked_until"] = 0, time.time() + LOGIN_LOCK
                    app.log("管理台远程登录连续输错动态码，已锁定 5 分钟")
                    return self._send(303, b"", "text/plain", {"Location": "/?e=2"})
            return self._send(303, b"", "text/plain", {"Location": "/?e=1"})

        def _guard(self, write: bool = False) -> bool:
            if self.headers.get("Host") not in allowed_hosts:
                self._send(403, "Host 不允许".encode(), "text/plain; charset=utf-8")
                return False
            if not self._authed():
                self._json({"error": "未登录：请刷新页面，用验证器动态码登录"}, 401)
                return False
            if write and (self.headers.get("X-Requested-With") != "wecom-inbox"
                          or "application/json" not in self.headers.get("Content-Type", "")):
                self._json({"error": "请求不合法"}, 403)
                return False
            return True

        def _body(self) -> dict:
            n = int(self.headers.get("Content-Length") or 0)
            if n > 100_000:
                raise ValueError("请求太大")
            return json.loads(self.rfile.read(n) or b"{}")

        # ---------- GET ----------
        def do_GET(self):
            try:
                self._get()
            except ValueError as e:
                self._json({"error": str(e)}, 400)

        def _get(self):
            u = urllib.parse.urlparse(self.path)
            q = urllib.parse.parse_qs(u.query)
            if u.path.startswith("/join/") or u.path == "/node/client.py":
                host = self.headers.get("Host")
                if host not in allowed_hosts:
                    return self._send(403, "Host 不允许".encode(), "text/plain; charset=utf-8")
                if u.path == "/node/client.py":
                    return self._send(200, nodes.CLIENT.read_bytes(), "text/x-python; charset=utf-8")
                doc = nodes.join_doc(app, f"http://{host}", u.path[len("/join/"):])
                if not doc:
                    return self._send(404, "接入码无效、已使用或已过期，请在管理台重新生成。".encode(), "text/plain; charset=utf-8")
                return self._send(200, doc.encode(), "text/markdown; charset=utf-8")
            if u.path == "/":
                if self.headers.get("Host") not in allowed_hosts:
                    return self._send(403, "Host 不允许".encode(), "text/plain; charset=utf-8")
                if not self._authed():
                    return self._login_page(q.get("e", [""])[0])
                return self._send(200, PAGE.read_bytes(), "text/html; charset=utf-8")
            if not self._guard():
                return
            if u.path == "/api/state":
                return self._json({**state(app), "access": {"local": self._local(), "bound": settings.totp_bound()}})
            if u.path == "/api/logs":
                return self._json(features.logs(app))
            if u.path == "/api/export":
                data = features.export_csv(app, q.get("kind", [None])[0], q.get("target", [None])[0])
                return self._send(200, data, "text/csv; charset=utf-8", {
                    "Content-Disposition": 'attachment; filename="wecom-inbox-' + app.now().strftime("%Y%m%d-%H%M%S") + '.csv"'})
            if u.path == "/api/messages":
                days = max(1, min(int(q.get("days", ["7"])[0]), 90))
                return self._json(messages(app, days))
            if u.path == "/api/nodes":
                items, pending = nodes.list_nodes(app)
                hosts = sorted(h for h in allowed_hosts if not h.startswith(("127.0.0.1", "localhost")))
                return self._json({"nodes": items, "pending_invites": pending, "hosts": hosts,
                                   "records": nodes.records(app, limit=50)["records"],
                                   "local_only": not hosts})
            if u.path == "/api/notes":
                return self._json({"items": nodes.notes_list(app, bodies=True), "kinds": nodes.NOTE_KINDS})
            if u.path == "/api/browse":
                return self._json(browse(q.get("path", [""])[0]))
            if u.path == "/api/tasks":
                tasks = app._agents.recent(50) if app._agents else []
                for t in tasks:
                    t["requester_name"] = app.display_name(t["requester"]) if t.get("requester") else ""
                    t["where"] = app._agents.where(t)
                    t["title"], t["kind"] = task_title(t)
                    t.pop("message_input", None)
                return self._json({"tasks": tasks,
                                   "labels": agent_mod.STATUS_LABEL})
            if u.path == "/api/task":
                t = app._agents.get(int(q.get("id", ["0"])[0])) if app._agents else None
                if t:
                    t["title"], t["kind"] = task_title(t)
                if t:        # 结果里带的附件：给页面一个能打开的地址（文件都在 media/ 下）
                    base = app.MEDIA.resolve()
                    t["files"] = [{"name": f["name"], "error": f.get("error"), "sent": f.get("sent"),
                                   "url": str(Path(f["path"]).resolve().relative_to(base))
                                   if f.get("path") and base in Path(f["path"]).resolve().parents and Path(f["path"]).is_file() else None}
                                  for f in json.loads(t.pop("outputs", None) or "[]")]
                return self._json(t or {"error": "没有这个任务"}, 200 if t else 404)
            if u.path.startswith("/media/"):
                return self._media(urllib.parse.unquote(u.path[len("/media/"):]))
            self._json({"error": "not found"}, 404)

        def _media(self, rel: str):
            base = app.MEDIA.resolve()
            p = (base / rel).resolve()
            if base not in p.parents or not p.is_file():
                return self._json({"error": "not found"}, 404)
            ext = p.suffix.lower()
            ctype = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif",
                     ".mp4": "video/mp4", ".pdf": "application/pdf"}.get(ext, "application/octet-stream")
            extra = {} if ctype != "application/octet-stream" else {
                "Content-Disposition": "attachment; filename*=UTF-8''" + urllib.parse.quote(p.name)}
            self._send(200, p.read_bytes(), ctype, extra)

        # ---------- POST ----------
        def _node_api(self, path: str):
            """节点接口：不走管理台 Cookie，靠接入码 / 节点令牌鉴权。"""
            if self.headers.get("Host") not in allowed_hosts:
                return self._send(403, "Host 不允许".encode(), "text/plain; charset=utf-8")
            try:
                fn = {"/node/register": nodes.register, "/node/poll": nodes.poll,
                      "/node/output": nodes.output, "/node/finish": nodes.finish, "/node/alias": nodes.set_aliases,
                      "/node/upload": nodes.upload,
                      "/node/peers": nodes.peers, "/node/say": nodes.say, "/node/ask": nodes.ask,
                      "/node/answer": nodes.answer, "/node/records": nodes.records, "/node/notes": nodes.notes_api}.get(path)
                if not fn and path != "/node/attachment":
                    return self._json({"error": "not found"}, 404)
                n = int(self.headers.get("Content-Length") or 0)
                if n > 1_000_000:
                    raise ValueError("请求太大")
                body = json.loads(self.rfile.read(n) or b"{}")
                if path == "/node/attachment":
                    with nodes.attachment(app, body).open("rb") as src:
                        self.send_response(200)
                        self.send_header("Content-Type", "application/octet-stream")
                        self.send_header("Content-Length", str(os.fstat(src.fileno()).st_size))
                        self.send_header("Cache-Control", "no-store")
                        self.end_headers()
                        try:
                            shutil.copyfileobj(src, self.wfile)
                        except (BrokenPipeError, ConnectionResetError):
                            pass
                else:
                    self._json(fn(app, body))
            except PermissionError as e:
                self._json({"error": str(e)}, 401)
            except ValueError as e:
                self._json({"error": str(e)}, 400)
            except Exception as e:
                self._json({"error": f"内部错误：{e}"}, 500)

        def do_POST(self):
            if urllib.parse.urlparse(self.path).path.startswith("/node/"):
                return self._node_api(urllib.parse.urlparse(self.path).path)
            if urllib.parse.urlparse(self.path).path == "/login":
                return self._login()
            if not self._guard(write=True):
                return
            try:
                body = self._body()
                path = urllib.parse.urlparse(self.path).path
                if path == "/api/token/reset":          # 让所有已登录的远程浏览器退出
                    if body.get("confirm") is not True:
                        raise ValueError("请确认退出所有远程登录")
                    with auth_lock:
                        if not self._authed():
                            return self._json({"error":"登录已失效"}, 401)
                        auth["token"] = settings.rotate_console_token()
                        return self._json({"ok": True})
                if path.startswith("/api/totp/"):       # 绑定、解绑验证器：密钥只在本机显示，远程登录的浏览器不能操作
                    if not self._local():
                        raise ValueError(f"请在运行服务的那台电脑上打开 http://127.0.0.1:{port} 操作")
                    if path == "/api/totp/begin":
                        d = settings.totp_begin()
                        return self._json({"ok": True, "secret": d["secret"], "svg": qr.svg(d["uri"])})
                    if path == "/api/totp/confirm":
                        if not settings.totp_check(body.get("code"), "pending"):
                            raise ValueError("动态码不对。请确认手机时间准确，等它换一个再试")
                        with auth_lock:                 # 换了验证器：以前登录的远程浏览器全部退出
                            auth["token"] = settings.rotate_console_token()
                        return self._json({"ok": True, "bound": True})
                    if path == "/api/totp/clear":
                        settings.totp_clear()
                        with auth_lock:
                            auth["token"] = settings.rotate_console_token()
                        return self._json({"ok": True, "bound": False})
                if path == "/api/node/invite":
                    return self._json({"ok": True, "code": nodes.create_invite(app)})
                if path == "/api/node/invite/revoke":
                    nodes.revoke_invite(app, str(body.get("code") or ""))
                    return self._json({"ok": True})
                if path == "/api/notes/save":
                    return self._json(nodes.note_save(app, body.get("kind"), str(body.get("name") or ""), str(body.get("description") or ""),
                                                      str(body.get("body") or ""), "管理台"))
                if path == "/api/notes/delete":
                    return self._json(nodes.note_delete(app, body.get("kind"), str(body.get("name") or ""), "管理台"))
                if path == "/api/node/rename":
                    return self._json(rename_node(app, str(body.get("id") or ""), str(body.get("name") or "")))
                if path == "/api/node/remove":
                    nodes.remove_node(app, str(body.get("id") or ""))
                    return self._json({"ok": True})
                if path == "/api/reconnect":
                    return self._json(features.reconnect(app))
                if path == "/api/command/check":
                    return self._json(features.check_command(body))
                if path == "/api/read":
                    return self._json(features.read_mark(app, body))
                if path == "/api/reply/send":
                    return self._json(features.send_reply(app, body))
                if path == "/api/save":
                    return self._json(save(app, body))
                if path == "/api/owner":
                    return self._json(set_owner(app, body.get("id")))
                if path == "/api/timezone":
                    return self._json(set_timezone(app, body.get("id"), str(body.get("timezone") or "").strip()))
                if path == "/api/permission":
                    return self._json(set_permission(app, body.get("id"), body.get("level") or ("allowed" if body.get("allowed") is True else "ordinary")))
                if path == "/api/grant":                # 常设授权：在管理台生效或撤销
                    gid, act = int(body.get("id") or 0), body.get("action")
                    if act not in ("confirm", "revoke"):
                        raise ValueError("不认识的操作")
                    (grants.confirm if act == "confirm" else grants.revoke)(app, gid)
                    return self._json({"ok": True, "state": state(app)})
                if path == "/api/session":              # 持续会话：重开（之前的上下文不再带入）
                    if body.get("action") != "reset":
                        raise ValueError("不认识的操作")
                    sessions.reset(app, str(body.get("key") or sessions.OWNER))
                    return self._json({"ok": True, "state": state(app)})
                if path == "/api/name":
                    return self._json(set_name(app, body.get("id"), body.get("name")))
                if path in ("/api/task/new", "/api/task/stop", "/api/task/continue"):
                    return self._json(task_action(app, path.rsplit("/", 1)[1], body))
                self._json({"error": "not found"}, 404)
            except ValueError as e:
                self._json({"error": str(e)}, 400)
            except Exception as e:
                self._json({"error": f"内部错误：{e}"}, 500)

    return H


# ---------- 接口实现 ----------
def state(app) -> dict:
    c = app.db()
    try:
        st = json.loads(app.STATUS.read_text()) if app.STATUS.exists() else {}
    except ValueError:
        st = {}
    hb = st.get("heartbeat_at") or st.get("connected_at")
    alive = bool(st.get("connected") and hb and (app.now() - datetime.fromisoformat(hb)).total_seconds() < 90)
    cfg = app.CONFIG
    own = app.owner(c)
    contacts = []
    for kind, col in (("user", "from_userid"), ("group", "chatid")):
        for u, last_seen in c.execute(f"SELECT {col}, MAX(received_at) FROM messages "
                                     f"WHERE {col} IS NOT NULL AND msgtype != 'reply' GROUP BY {col}"):
            row = c.execute("SELECT name FROM names WHERE id=?", (u,)).fetchone()
            contacts.append({"id": u, "kind": kind, "named": bool(row), "name": app.name_of(c, u),
                             "last_seen": last_seen, "timezone": (app.cfg(c, f"tz:{u}") or "") if kind == "user" else ""})
    out = {
        "grants": grants.all_grants(app),
        "sessions": [{"key": s["key"], "active": bool(s["thread"]), "turns": s["turns"], "started_at": s["started_at"]} for s in sessions.all_sessions(app)],
        "status": {"online": alive, "heartbeat_at": hb, "last_error": st.get("last_error"),
                   "last_msg_at": st.get("last_msg_at"),
                   "today": len(app.rows_for(c, app.now().strftime("%Y-%m-%d"))),
                   "total": c.execute("SELECT count(*) FROM messages").fetchone()[0]},
        "config": {"timezone": cfg.get("timezone", "Asia/Shanghai"), "use_wecom_cli": cfg.get("use_wecom_cli", True),
                   "console_port": cfg.get("console_port", app.DEFAULT_CONSOLE_PORT),
                   "owner_name": cfg.get("owner_name", ""),
                   "auto_reply": {**app.AUTO_DEFAULTS, **cfg.get("auto_reply", {})}
                   },
        "secrets": {k: settings.secret_info(k, cfg) for k in settings.SECRET_KEYS},
        "owner": {"id": own, "name": app.name_of(c, own)} if own else None,
        "contacts": sorted(contacts, key=lambda x: (x["named"], x["kind"], x["name"])),
        "agent": dict(agent_mod.defaults(cfg.get("agent", {})), sandboxes=list(agent_mod.SANDBOXES),
                      running=len(app._agents.procs) if app._agents else 0,
                      queued=app._agents.queue.qsize() if app._agents else 0),
    }
    out["status"].update(features.overview(app, c))
    c.close()
    return out


def messages(app, days: int) -> list:
    c = app.db()
    out = []
    read_rows = {(k,t):r for k,t,r in c.execute("SELECT kind,target,last_rowid FROM console_reads")}
    for i in range(days):
        d = (app.now() - timedelta(days=i)).strftime("%Y-%m-%d")
        rows = []
        records = c.execute("SELECT received_at,chattype,chatid,from_userid,content,media_path,msgtype,raw,rowid "
                            "FROM messages WHERE substr(received_at,1,10)=? ORDER BY received_at", (d,))
        for received_at, chattype, chatid, uid, content, media, msgtype, raw, rowid in records:
            # Legacy reply records contain the owner's ID, not the recipient's ID.
            # Keep those in a separate archive rather than attributing them to the owner.
            outgoing = msgtype == "reply"
            meta = json.loads(raw or "{}") if outgoing else {}
            recipient = meta.get("recipient_id")
            content = meta.get("reply_text", content)
            legacy = outgoing and not recipient
            kind = "replies" if legacy else "single" if chattype == "single" else "group"
            conversation_id = "replies" if legacy else recipient or (uid if kind == "single" else chatid)
            rows.append({"time": datetime.fromisoformat(received_at).strftime("%H:%M:%S"),
                         "received_at": received_at, "kind": kind, "outgoing": outgoing,
                         "rowid": rowid, "unread": not outgoing and rowid > read_rows.get((kind,conversation_id),0),
                         "conversation_id": conversation_id,
                         "conversation_name": "机器人回复记录" if legacy else app.name_of(c, conversation_id),
                         "who": "机器人" if outgoing else app.name_of(c, uid), "who_id": uid,
                         "where": "私聊" if chattype == "single" else f"群「{app.name_of(c, chatid)}」",
                         "content": content,
                         "media": [str(Path(p).resolve().relative_to(app.MEDIA.resolve()))
                                   for p in (media or "").split(";") if p and Path(p).exists()
                                   and app.MEDIA.resolve() in Path(p).resolve().parents]})
        if rows:
            out.append({"day": d, "rows": list(reversed(rows))})
    c.close()
    return out


def save(app, body: dict) -> dict:
    cfg = validate(body.get("config") or {})
    old = settings.load_config()
    for k in ("bot", "console_host", "console_allowed_hosts"):  # 手写在 config.toml 里、管理台不改的项保留
        if k in old:
            cfg[k] = old[k]
    for name, value in (body.get("secrets") or {}).items():
        if name in settings.SECRET_KEYS and isinstance(value, str) and value.strip():
            settings.save_secret(name, value.strip())
    for name in body.get("clear") or []:
        if name in settings.SECRET_KEYS:
            settings.save_secret(name, None)
    settings.save_config(cfg)
    app.reload_config()
    return {"ok": True, "state": state(app)}


def set_owner(app, uid) -> dict:
    c = app.db()
    try:
        if not c.execute("SELECT 1 FROM messages WHERE from_userid=?", (uid,)).fetchone():
            raise ValueError("这个人还没给机器人发过消息")
        app.cfg(c, "owner_userid", uid)
    finally:
        c.close()
    return {"ok": True, "state": state(app)}


def rename_node(app, node_id: str, name: str) -> dict:
    """节点改名。主智能体如果指向这个节点，配置跟着改，不会因为改名而失效。"""
    old, new = nodes.rename_node(app, node_id, name)
    cfg = settings.load_config()
    if old != new and cfg.get("agent", {}).get("main") == old:
        cfg["agent"]["main"] = new
        settings.save_config(cfg)
        app.reload_config(reconnect=False)
    return {"ok": True, "name": new, "state": state(app)}


def set_timezone(app, uid, tz: str) -> dict:
    """设置某个人的时区；留空 = 跟随总机的时区。智能体回答他时，说到时间按这个时区。"""
    if tz:
        try:
            ZoneInfo(tz)
        except Exception:
            raise ValueError(f"时区不认识：{tz}")
    c = app.db()
    try:
        if not uid or not c.execute("SELECT 1 FROM messages WHERE from_userid=? AND msgtype!='reply'", (uid,)).fetchone():
            raise ValueError("这个人还没给机器人发过消息")
        app.cfg(c, f"tz:{uid}", tz or None, delete=not tz)
    finally:
        c.close()
    return {"ok": True, "state": state(app)}


def set_permission(app, uid, level: str) -> dict:
    """把某个成员设为 ordinary（普通）/ allowed（指挥者）/ admin（管理员）。三选一，立即生效，不需要重连企业微信。主人另外单独设置。"""
    if level not in ("ordinary", "allowed", "admin"):
        raise ValueError("权限级别不对")
    c = app.db()
    try:
        if not uid or not c.execute("SELECT 1 FROM messages WHERE from_userid=? AND msgtype!='reply'", (uid,)).fetchone():
            raise ValueError("这个人还没给机器人发过消息")
        if uid == app.owner(c):
            raise ValueError("主人本来就可以指挥，不需要单独授权")
    finally:
        c.close()
    cfg = settings.load_config()
    ag = cfg.setdefault("agent", {})
    ag.pop("trusted_users", None)               # 旧的「免确认回复」档位已取消
    for key, lv in (("allowed_users", "allowed"), ("admin_users", "admin")):
        users = [u for u in ag.get(key, []) if u != uid]
        ag[key] = users + [uid] if level == lv else users
    settings.save_config(cfg)
    app.reload_config(reconnect=False)
    return {"ok": True, "state": state(app)}


def set_name(app, uid, name) -> dict:
    name = (name or "").strip()
    if not uid or not name or len(name) > 32:
        raise ValueError("名字不能为空，且不超过 32 个字")
    c = app.db()
    try:
        c.execute("INSERT OR REPLACE INTO names VALUES(?,?)", (uid, name))
        c.commit()
        for d in {r[0][:10] for r in c.execute("SELECT received_at FROM messages")}:
            app.write_day_md(c, d)
    finally:
        c.close()
    return {"ok": True, "state": state(app)}


def browse(path: str) -> dict:
    """目录选择器：列出某个目录下的子文件夹（不列文件、不列隐藏目录）。"""
    p = Path(path).expanduser() if path else Path.home()
    try:
        p = p.resolve()
        if not p.is_dir():
            p = Path.home()
        dirs = sorted((x.name for x in p.iterdir() if x.is_dir() and not x.name.startswith(".")), key=str.lower)
    except (PermissionError, OSError):
        dirs = []
    return {"path": str(p), "parent": str(p.parent) if p != p.parent else None, "home": str(Path.home()), "dirs": dirs}


def task_action(app, action: str, body: dict) -> dict:
    ag = app._agents
    if not ag:
        raise ValueError("服务还没启动完成")
    if action == "new":
        d = body.get("dir") or None
        alias = body.get("alias") or None          # 「节点名」或「节点名/目录名」
        tid = app.in_loop(ag.submit, body.get("prompt", ""), alias, "console", None, None, None if alias else d)
        return {"ok": True, "id": tid}
    tid = int(body.get("id") or 0)
    if action == "stop":
        return {"ok": True, "message": app.in_loop(ag.stop, tid)}
    prompt, d = ag.continue_prompt(tid, (body.get("prompt") or "").strip() or "继续")
    new = app.in_loop(ag.submit, prompt, None, "console", tid, None, d)
    return {"ok": True, "id": new}


def start(app, port: int) -> str | None:
    features.initialize(app)
    token = settings.console_token()
    try:
        host = os.environ.get("WECOM_CONSOLE_HOST") or str(app.CONFIG.get("console_host") or "127.0.0.1")     # 环境变量优先
        srv = ThreadingHTTPServer((host, port), make_handler(app, token, port))
    except OSError as e:
        app.log(f"管理台端口 {port} 启动失败：{e}（服务照常运行，可在 config.toml 改 console_port）")
        return None
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True, name="console").start()
    return f"http://127.0.0.1:{port}/"
