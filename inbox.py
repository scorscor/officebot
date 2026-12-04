"""企业微信智能机器人：收消息存档 + 转发提醒 + 主人指挥回复。

通过官方长连接（wss://openws.work.weixin.qq.com）接收别人私聊 / 群里 @ 机器人的消息，
存进 SQLite，并按天写一份 Markdown，图片 / 文件 / 视频当场下载解密。
服务启动时一并启动本地管理台（默认只监听 127.0.0.1，可配置网络访问），在网页上配置机器人、AI 模型和密钥。

  uv run inbox.py run                 # 常驻服务 + 管理台（launchd / systemd 调用）
  uv run inbox.py console             # 打印管理台地址（带访问令牌）
  uv run inbox.py show [--date D]     # 看某天的消息（默认今天，按配置时区）
  uv run inbox.py show --days 7       # 看最近 N 天
  uv run inbox.py status              # 连接状态、今日条数
  uv run inbox.py name <userid> <名字> # 手动给发送人起名
  uv run inbox.py owner <名字>        # 设置主人：别人的消息会转发提醒给他
"""
import asyncio, base64, hashlib, json, random, re, shutil, sqlite3, subprocess, sys, tempfile, threading, time, uuid, urllib.parse, urllib.request
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import websockets
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

import agent, grants, message_input, nodes, outputs, router, sessions, settings, sysenv

WS_URL = "wss://openws.work.weixin.qq.com"
HOME = Path(__file__).resolve().parent
CONFIG = settings.load_config()
TZ = ZoneInfo(CONFIG.get("timezone", "Asia/Shanghai"))
DEFAULT_CONSOLE_PORT = 8765
DB = HOME / "inbox.db"
ARCHIVE = HOME / "archive"
MEDIA = HOME / "media"
STATUS = HOME / "status.json"
_loop: asyncio.AbstractEventLoop | None = None
_reconnect: asyncio.Event | None = None
_conn = None      # 当前长连接（Conn），断线时为 None
_agents = None    # agent.Agents


def now() -> datetime:
    return datetime.now(TZ)


def log(msg: str) -> None:
    print(f"{now():%Y-%m-%d %H:%M:%S} {msg}", flush=True)


def credential(account: str) -> str | None:
    """bot_id / secret：环境变量 → 管理台 → config.toml [bot] → macOS 钥匙串（只在 macOS 上有）。"""
    return settings.secret(account, CONFIG)[0]


def reload_config(reconnect: bool = True) -> None:
    """管理台保存后调用：重新读配置；reconnect 时让长连接用新凭证重连。可在任意线程调用。"""
    global CONFIG, TZ
    CONFIG = settings.load_config()
    TZ = ZoneInfo(CONFIG.get("timezone", "Asia/Shanghai"))
    if reconnect and _loop and _reconnect:
        _loop.call_soon_threadsafe(_reconnect.set)


def db() -> sqlite3.Connection:
    c = sqlite3.connect(DB, timeout=10)
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript("""
    CREATE TABLE IF NOT EXISTS messages(
      msgid TEXT PRIMARY KEY, received_at TEXT, chattype TEXT, chatid TEXT,
      from_userid TEXT, msgtype TEXT, content TEXT, media_path TEXT, raw TEXT);
    CREATE TABLE IF NOT EXISTS names(id TEXT PRIMARY KEY, name TEXT);
    CREATE TABLE IF NOT EXISTS config(k TEXT PRIMARY KEY, v TEXT);
    CREATE TABLE IF NOT EXISTS dialog(at REAL, role TEXT, text TEXT);
    """)
    return c


def owner(c: sqlite3.Connection) -> str | None:
    """机器人主人的 userid（长连接里的格式），别人的消息转发给他。"""
    row = c.execute("SELECT v FROM config WHERE k='owner_userid'").fetchone()
    return row[0] if row else None


_status_lock = threading.Lock()


def set_status(**kw) -> None:
    # 存档线程和心跳会同时写，加锁 + 原子替换，避免读到半截文件
    with _status_lock:
        try:
            s = json.loads(STATUS.read_text()) if STATUS.exists() else {}
        except ValueError:
            s = {}
        s.update(kw)
        tmp = STATUS.with_suffix(".tmp")
        tmp.write_text(json.dumps(s, ensure_ascii=False, indent=1))
        tmp.replace(STATUS)


# ---------- 名字解析 ----------
# 长连接推来的 userid / chatid 和 wecom-cli 的会话 ID 不是同一套，
# 只能靠"刚收到消息的那个会话 last_msg_time 最新"把两边对上，对上后永久缓存。
def guess_name(c: sqlite3.Connection, key: str, chattype: str, at: datetime) -> str | None:
    row = c.execute("SELECT name FROM names WHERE id=?", (key,)).fetchone()
    if row:
        return row[0]
    if not CONFIG.get("use_wecom_cli", True) or not sysenv.which("wecom-cli"):
        return None
    try:
        out = subprocess.run([sysenv.which("wecom-cli"), "message", "aibot", "sessions", "list"],
                             capture_output=True, text=True, timeout=30).stdout
        sessions = json.loads(out).get("sessions", [])
    except Exception as e:
        log(f"查会话列表失败：{e}")
        return None
    # 转发提醒会刷新主人那个会话的时间，比对时把主人排除掉
    own = owner(c)
    own_name = name_of(c, own) if own and key != own else None
    hits = []
    for s in sessions:
        if s.get("chat_type") != chattype or not s.get("last_msg_time") or s.get("chat_name") == own_name:
            continue
        t = datetime.strptime(s["last_msg_time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
        if abs((t - at).total_seconds()) <= 10:
            hits.append(s.get("chat_name"))
    if len(hits) == 1 and hits[0]:
        c.execute("INSERT OR REPLACE INTO names VALUES(?,?)", (key, hits[0]))
        c.commit()
        return hits[0]
    return None


def name_of(c: sqlite3.Connection, key: str | None) -> str:
    if not key:
        return "?"
    row = c.execute("SELECT name FROM names WHERE id=?", (key,)).fetchone()
    return row[0] if row else f"未知({key[:6]}…)"


# ---------- 媒体下载解密 ----------
def decrypt(data: bytes, aeskey: str) -> bytes:
    k = aeskey.strip()
    key = base64.b64decode(k + "=" * (-len(k) % 4))
    d = Cipher(algorithms.AES(key), modes.CBC(key[:16])).decryptor()
    out = d.update(data) + d.finalize()
    pad = out[-1]
    return out[:-pad] if 1 <= pad <= 32 else out


def save_media(msgid: str, msgtype: str, item: dict) -> str | None:
    url, aeskey = item.get("url"), item.get("aeskey")
    if not url or not aeskey:
        return None
    try:
        with urllib.request.urlopen(url, timeout=60) as r:
            raw = r.read()
            cd = r.headers.get("Content-Disposition", "")
        plain = decrypt(raw, aeskey)
        fname = urllib.parse.unquote(cd.split("filename=")[-1].strip('"; ')) if "filename=" in cd else ""
        fname = re.sub(r'[<>:"/\\|?*;\x00-\x1f]', "_", fname)
        ext = Path(fname).suffix or {"image": ".jpg", "video": ".mp4"}.get(msgtype, ".bin")
        day = now().strftime("%Y-%m-%d")
        suffix = re.sub(r"[^A-Za-z0-9_-]", "_", msgid[-12:])
        p = MEDIA / day / f"{now():%H%M%S}_{suffix}{('_' + Path(fname).stem) if fname else ''}{ext}"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(plain)
        return str(p)
    except Exception as e:
        log(f"媒体下载失败 {msgid}: {e}")
        return None


# ---------- 存档 ----------
def text_of(body: dict) -> str:
    return message_input.describe(body)


def _archive(c: sqlite3.Connection, body: dict):
    """返回提醒和附件；重复收到的消息返回 None。"""
    msgid = body.get("msgid") or uuid.uuid4().hex
    if c.execute("SELECT 1 FROM messages WHERE msgid=?", (msgid,)).fetchone():
        return None  # 重复推送
    at = now()
    msgtype = body.get("msgtype", "")
    chattype = body.get("chattype", "single")
    chatid = body.get("chatid")
    uid = (body.get("from") or {}).get("userid")

    paths = []
    for i, (kind, item) in enumerate(message_input.media_items(body)):
        path = save_media(f"{msgid}_{i}", kind, item)
        if path:
            paths.append(path)
    media_path = ";".join(paths) or None

    content = text_of(body)
    cur = c.execute("INSERT OR IGNORE INTO messages VALUES(?,?,?,?,?,?,?,?,?)",
                    (msgid, at.isoformat(), chattype, chatid, uid, msgtype, content, media_path,
                     json.dumps(body, ensure_ascii=False)))
    c.commit()
    if cur.rowcount == 0:
        return None  # 并发的重复推送

    if chattype == "single" and uid:
        guess_name(c, uid, "single", at)
    elif chatid:
        guess_name(c, chatid, "group", at)

    write_day_md(c, at.strftime("%Y-%m-%d"))
    set_status(last_msg_at=at.isoformat())
    log(f"收到 {chattype} {msgtype} 来自 {name_of(c, uid)}")

    own = owner(c)
    if not own or uid == own:
        return None, paths
    where = "私聊机器人" if chattype == "single" else f"在群「{name_of(c, chatid)}」@机器人"
    note = "\n> 附件已存档到 wecom-inbox/media" if media_path else ""
    tip = "\n\n（引用这条写怎么回；指定了主智能体的话，稍后会自动给你一份回复方案）" if chattype == "single" else ""
    return f"📩 **{name_of(c, uid)}** {at:%H:%M} {where}：\n{content[:1500]}{note}{tip}", paths


def archive(c: sqlite3.Connection, body: dict) -> str | None:
    """存档；如果是别人发的，返回要转发给主人的提醒文本。"""
    saved = _archive(c, body)
    return saved[0] if saved else None


def archive_isolated(body: dict) -> str | None:
    """在工作线程里用独立连接存档：下载附件、查姓名都可能慢，不能卡住长连接心跳。"""
    saved = archive_message(body)
    return saved[0] if saved else None


def archive_message(body: dict):
    with closing(db()) as c:
        return _archive(c, body)


def fmt_row(c: sqlite3.Connection, r) -> str:
    received_at, chattype, chatid, uid, content, media = r
    t = datetime.fromisoformat(received_at).strftime("%H:%M:%S")
    where = "私聊" if chattype == "single" else f"群「{name_of(c, chatid)}」"
    line = f"- {t} **{name_of(c, uid)}**（{where}）：{content}"
    for p in (media or "").split(";"):
        if p:
            line += f" [附件]({urllib.parse.quote(str(Path(p).relative_to(HOME)))})" if p.startswith(str(HOME)) else f" {p}"
    return line


def rows_for(c: sqlite3.Connection, day: str):
    return c.execute("SELECT received_at,chattype,chatid,from_userid,content,media_path FROM messages "
                     "WHERE substr(received_at,1,10)=? ORDER BY received_at", (day,)).fetchall()


def write_day_md(c: sqlite3.Connection, day: str) -> None:
    ARCHIVE.mkdir(exist_ok=True)
    lines = [f"# 机器人收到的消息 {day}", ""] + [fmt_row(c, r) for r in rows_for(c, day)]
    # 附件链接相对 archive/ 目录
    (ARCHIVE / f"{day}.md").write_text("\n".join(lines).replace("](media/", "](../media/") + "\n")


# ---------- 主人指挥机器人回复 ----------
# 同事私聊机器人 → 主智能体给出处理方案和建议回复 → 主人回「发」才发出，或直接说怎么改。
# 主人也可以主动说：引用一条 📩 提醒写怎么回，或写「回复 名字：怎么回」。以「原话」开头的内容一字不改直接发。
CONFIRM = {"发", "发送", "确认", "可以", "好", "行", "ok", "OK", "Ok"}
PENDING_TTL = 30 * 60  # 草稿 30 分钟内有效，防止很久以后一句"好"把旧草稿发出去
REVISING = 3 * 60      # 你说完话这么久之内主智能体还没回，才认为它可能在改草稿、先拦住「发」；它在干别的长活不拦
CANCEL = {"取消", "算了", "不发了", "不用了"}
DRAFT_CMD = re.compile(r"^(全部发|都发|全部取消|都取消)()$|^(?:发送|发|取消)\s+(\S+)$")
PREFIX = re.compile(r"^(?:回复|回)\s*([^\s：:，,]{1,8}?)\s*[：:，,]\s*(.+)$", re.S)
QUOTED = re.compile(r"📩\s*\**\s*([^\s*]+)")
HELP = ("没看懂要回复谁。用法：\n"
        "1. 引用我转发的 📩 提醒，写上怎么回（比如：告诉他今天下班前发）\n"
        "2. 或者写：回复 张三：告诉他今天下班前发\n"
        "以「原话」开头会一字不改直接发出，比如：回复 张三：原话 收到，马上处理")


def owner_name(c: sqlite3.Connection) -> str:
    return CONFIG.get("owner_name") or (name_of(c, owner(c)) if owner(c) else "主人")


def people(c: sqlite3.Connection) -> dict:
    """给机器人发过消息的人（私聊，或在群里 @ 过）{userid: 名字}，不含主人。"""
    own, out = owner(c), {}
    for (u,) in c.execute("SELECT DISTINCT from_userid FROM messages WHERE msgtype!='reply' AND from_userid IS NOT NULL"):
        row = c.execute("SELECT name FROM names WHERE id=?", (u,)).fetchone()
        if u != own and row:
            out[u] = row[0]
    return out


def match_person(c: sqlite3.Connection, hint: str, strict: bool = False) -> tuple[str, str] | None:
    """按名字找人。strict = 只认名字相同或互相包含的，不用下面「同音错字」那种猜的办法（不经确认直接发消息时用）。"""
    hint = (hint or "").strip()
    if not hint:                                # 空名字和谁都「互相包含」：不能当成找到了人
        return None
    ps = people(c)
    for test in (lambda n: n == hint, lambda n: hint in n or n in hint):
        hit = [(u, n) for u, n in ps.items() if test(n)]
        if len(hit) == 1:
            return hit[0]
    if strict:
        return None
    # 同音错字兜底（小明→张晓明）：按共同字数取唯一最多的
    scored = sorted(((len(set(hint) & set(n)), u, n) for u, n in ps.items()), reverse=True)
    if scored and scored[0][0] > 0 and (len(scored) == 1 or scored[0][0] > scored[1][0]):
        return scored[0][1], scored[0][2]
    return None


def parse_owner(c: sqlite3.Connection, text: str, quote: str | None):
    """返回 (userid, 名字, 指示, 名字线索)。"""
    hint, instr = None, text
    m = QUOTED.search(quote or "")
    if m:
        hint = m.group(1)
    else:
        m = PREFIX.match(text)
        if m:
            hint, instr = m.group(1), m.group(2).strip()
    if not hint:
        return None, None, instr, None
    p = match_person(c, hint)
    return (p[0], p[1], instr, hint) if p else (None, None, instr, hint)


def recent_from(c: sqlite3.Connection, uid: str, n: int = 5) -> list[str]:
    since = (now() - timedelta(hours=24)).isoformat()
    rows = c.execute("SELECT received_at, content FROM messages WHERE from_userid=? AND received_at>=? "
                     "ORDER BY received_at DESC LIMIT ?", (uid, since, n)).fetchall()
    return [f"{datetime.fromisoformat(t):%H:%M} {x}" for t, x in reversed(rows)]


def cfg(c: sqlite3.Connection, k: str, v=None, delete=False):
    if delete:
        c.execute("DELETE FROM config WHERE k=?", (k,)); c.commit(); return None
    if v is not None:
        c.execute("INSERT OR REPLACE INTO config VALUES(?,?)", (k, v)); c.commit(); return v
    row = c.execute("SELECT v FROM config WHERE k=?", (k,)).fetchone()
    return row[0] if row else None


# ---------- 先接一下同事 ----------
# 同事私聊机器人后由主智能体介入（见 router.propose）：纯打招呼 → 它随手回一句；正事 → 先回一句「已收到」，再给主人出回复方案。
AUTO_DEFAULTS = {"enabled": True, "ack": "消息已收到，请稍后。"}
AUTO_GAP = 10 * 60          # 同一个人 10 分钟内只回一次「已收到」，连发几条不刷屏
GREET_MAX = 40              # 主智能体随手回的招呼最多这么长；超过就不直接发，改成给主人看
TRUSTED_MAX = 1500          # 给「免确认」成员直接回复的长度上限
TRUSTED_HOLD = "收到，这个我确认一下再回复您。"      # 主智能体答不了、要问主人时，先回对方这句


def chat_history(c: sqlite3.Connection, uid: str, chat: str | None, n: int = 10) -> list[str]:
    """机器人在这个会话里看得到的最近几条往来（群里只有 @ 它的消息和它自己的回复），从旧到新。"""
    if chat:
        rows = c.execute("SELECT received_at,from_userid,msgtype,content FROM messages WHERE chattype='group' AND chatid=? "
                         "ORDER BY received_at DESC LIMIT ?", (chat, n)).fetchall()
    else:
        rows = c.execute("SELECT received_at,from_userid,msgtype,content FROM messages WHERE chattype='single' AND from_userid=? "
                         "ORDER BY received_at DESC LIMIT ?", (uid, n)).fetchall()
    return [f"{at[11:16]} {'机器人' if mt == 'reply' else name_of(c, u)}：{(content or '')[:300]}" for at, u, mt, content in reversed(rows)]


# 发给主人、管理员以外的人之前，把账号密码类内容隐去。智能体被要求不写出来，这里再兜一层底。
_CRED_KEYS = (r"password|passwd|pwd|pass|密码|口令|token|secret|api[_-]?key|access[_-]?key|private[_-]?key|密钥|秘钥|令牌|验证码|"
              r"账号|帐号|账户|用户名|登录名|username|user[_-]?name|login")
_CRED = re.compile(rf"(?i)((?:{_CRED_KEYS})[^\S\n]{{0,3}}(?:是|为|[:=：])[^\S\n]{{0,3}}[`'\"“]?)([^\s`'\"”，。；,;）)]{{2,}})")
_CRED_SHAPE = re.compile(r"\b(?:sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}|xox[baprs]-[A-Za-z0-9-]{10,}|eyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_.-]{20,})|"
                         r"(?i:bearer)\s+[A-Za-z0-9._~+/=-]{16,}")
CRED_MASK = "（已隐去）"


def redact(text: str) -> tuple[str, int]:
    """返回 (隐去账号密码后的文字, 隐去了几处)。隐去过就在末尾加一句，让对方直接找主人要。"""
    text, n1 = _CRED.subn(lambda m: m.group(1) + CRED_MASK, text or "")
    text, n2 = _CRED_SHAPE.subn(CRED_MASK, text)
    if n1 + n2:
        with closing(db()) as c:
            who = owner_name(c)
        text += f"\n\n（其中账号密码类信息已隐去。需要的话请直接找{who}本人要。）"
    return text, n1 + n2


# ---------- 时间按提问者的时区说 ----------
# 各台电脑的系统时区不一样（比如这台 Mac 在美国山区时间），智能体直接用本机时间会和提问的人差出一天。
# 所以每张任务单都写明：现在是提问者那个时区的几月几日几点。每个人的时区可在管理台单独设，不设就用总机的时区。
WEEKDAYS = "一二三四五六日"


def user_tz(c: sqlite3.Connection, uid: str | None) -> str:
    return (cfg(c, f"tz:{uid}") if uid else None) or CONFIG.get("timezone", "Asia/Shanghai")


def time_note(source: str, requester: str | None, brief: bool = False) -> str:
    """加在任务单最前面的一段。requester 为空表示主人；给主人出方案（propose）时读结果的人是主人，也按主人的时区。"""
    with closing(db()) as c:
        asker = requester if requester and source != "propose" else owner(c)
        name = user_tz(c, asker)
    try:
        at = datetime.now(ZoneInfo(name))
    except Exception:
        name, at = "Asia/Shanghai", datetime.now(ZoneInfo("Asia/Shanghai"))
    if brief:                                   # 接着旧会话说：规则它记得，只报现在几点
        return f"（现在 {at:%Y-%m-%d %H:%M} 星期{WEEKDAYS[at.weekday()]}）\n"
    return (f"【时间】现在是 {at:%Y-%m-%d %H:%M}，星期{WEEKDAYS[at.weekday()]}（{name} 时区）。提问的人用的就是这个时区："
            f"你说到日期和时间（今天、昨天、几点、截止日期）一律按这个时区，不要直接用这台电脑的系统时间，它的时区可能不一样；"
            f"查到的是别的时区的时间，换算成这个时区再说。\n\n" + address_note(source, requester))


def address_note(source: str, requester: str | None) -> str:
    """称呼：只有主人本人看的回复才以「主人，」开头；同事、管理员、群里别人、别的节点看的，一律不用这个称呼。"""
    with closing(db()) as c:
        own = owner(c)
    for_owner = source != "peer" and (not requester or requester == own or source == "propose")
    if for_owner:
        return ""
    return ("【称呼】这次的回答是给主人以外的人看的（同事、管理员、群里的人或别的节点）：开头不要写「主人，」，"
            "全文也不要称呼对方为「主人」。这一条优先于你自己的习惯设置。\n\n")


ADDRESS = re.compile(r"(?m)^([ \t>*_`#-]*)主人[，,：:、]\s*")


def unaddress(text: str) -> str:
    """去掉每行开头的「主人，」：发给主人以外的人时用，智能体照着自己的习惯加了也不会带出去。"""
    return ADDRESS.sub(r"\1", text or "")


def _for_others(uid: str | None) -> bool:
    with closing(db()) as c:
        return bool(uid) and uid != owner(c)


def last_chat(c: sqlite3.Connection, uid: str) -> str | None:
    """这个人最近一次是在哪个群里 @ 机器人的；最近一次是私聊则返回 None。回复就发到那里。"""
    return cfg(c, f"lastchat:{uid}") or None


def ack_due(c: sqlite3.Connection, uid: str) -> str | None:
    """这次如果要回「已收到」会回什么；关掉了、或 10 分钟内刚回过，返回 None。只看不记。"""
    conf = {**AUTO_DEFAULTS, **CONFIG.get("auto_reply", {})}
    return conf["ack"] if conf["enabled"] and now().timestamp() - float(cfg(c, f"auto:ack:{uid}") or 0) >= AUTO_GAP else None


def reply_place(c: sqlite3.Connection, uid: str) -> str | None:
    """不经确认直接替主人回复这个人时发到哪：他最近一句话是 24 小时内在群里 @ 机器人说的，就回到那个群；否则私聊。
    （last_chat 不看时间，几周前在群里说过一句也算；直接发出去的话不能凭那个发到群里。）"""
    row = c.execute("SELECT received_at,chattype,chatid FROM messages WHERE from_userid=? AND msgtype!='reply' "
                    "ORDER BY received_at DESC LIMIT 1", (uid,)).fetchone()
    if not row or row[1] != "group" or not row[2]:
        return None
    return row[2] if (now() - datetime.fromisoformat(row[0])).total_seconds() < REPLY_WINDOW else None


def ack_text(c: sqlite3.Connection, uid: str) -> str | None:
    """这次该不该回「已收到」：关掉了、或 10 分钟内刚回过，返回 None。"""
    conf = {**AUTO_DEFAULTS, **CONFIG.get("auto_reply", {})}
    key, at = f"auto:ack:{uid}", now().timestamp()
    if not conf["enabled"] or at - float(cfg(c, key) or 0) < AUTO_GAP:
        return None
    cfg(c, key, str(at))
    return conf["ack"]


async def send_colleague(uid: str, text: str, chat: str | None = None) -> bool:
    """直接发给同事（chat 不为空则发到那个群里）并记进存档。"""
    kind = "group" if chat else "single"
    if _for_others(uid):
        text = unaddress(text)
    r = await _conn.push(chat or uid, text, kind) if _conn else {"errcode": -1, "errmsg": "未连接"}
    if r.get("errcode") != 0:
        log(f"发给 {uid[:6]}… 失败：{r.get('errcode')} {r.get('errmsg')}")
        return False
    with closing(db()) as c:
        record_out(c, name_of(c, uid), text, chat or uid, kind)
    return True


def drafts(c: sqlite3.Connection) -> tuple[list[dict], list[dict]]:
    """待主人确认的回复草稿，每位同事最多一份。返回 (有效的, 刚过期的)；过期的顺手清掉。"""
    raw = json.loads(cfg(c, "pending") or "[]")
    items = [raw] if isinstance(raw, dict) else raw          # 兼容旧格式（只有一份）
    cut_at = now().timestamp() - PENDING_TTL
    live = [d for d in items if d.get("ts", 0) > cut_at]
    if len(live) != len(items):
        cfg(c, "pending", json.dumps(live, ensure_ascii=False))
    return live, [d for d in items if d.get("ts", 0) <= cut_at]


def set_draft(c: sqlite3.Connection, uid: str, name: str, text: str) -> list[dict]:
    """写入给某人的草稿（覆盖他原来那份）。返回其他人还没处理的草稿。"""
    others = [d for d in drafts(c)[0] if d["uid"] != uid]
    mine = {"uid": uid, "name": name, "text": text, "ts": now().timestamp(), "chat": last_chat(c, uid)}
    cfg(c, "pending", json.dumps(others + [mine], ensure_ascii=False))
    return others


def drop_draft(c: sqlite3.Connection, uid: str) -> None:
    cfg(c, "pending", json.dumps([d for d in drafts(c)[0] if d["uid"] != uid], ensure_ascii=False))


def record_out(c: sqlite3.Connection, name: str, text: str, target=None, kind="single", request_id=None, media=None) -> None:
    at = now()
    c.execute("INSERT OR IGNORE INTO messages VALUES(?,?,?,?,?,?,?,?,?)",
              ("out_" + (request_id or uuid.uuid4().hex), at.isoformat(), kind, target if kind == "group" else None,
               target if target and kind == "single" else owner(c), "reply",
               f"↩️ 机器人代回复 {name}：{text}", media,
               json.dumps({"recipient_id":target,"reply_text":text}) if target else "{}"))
    c.commit()
    write_day_md(c, at.strftime("%Y-%m-%d"))


async def handle_owner(c: sqlite3.Connection, body: dict, tell, send_to, req_id: str | None = None,
                       inputs=None, requester: str | None = None, chat: str | None = None) -> None:
    """处理主人的指令；管理员和主人权利一样，也走这里（requester 是管理员的 userid，结果回给他本人）。
    tell(文本) 发给下指令的人；send_to(userid, 文本) 发给对方，返回服务端响应。
    chat 不为空 = 他是在这个群里 @ 机器人说的：和私聊一样处理，回答和结果发回这个群。"""
    if body.get("chattype") != "single" and not chat:
        return
    t = message_input.command_text(body)
    me = sys.modules[__name__]
    if not t:
        text = message_input.describe(body, include_quote=False)
        quote = body.get("quote")
        if not (_agents and await router.route(me, text, tell, message_input.describe(quote) if quote else None,
                                              inputs=inputs, requester=requester, req_id=req_id, chat=chat)):
            await tell("消息已收件。请先配置主智能体，才能自动处理语音、图片和文件。")
        return
    if _agents and not body.get("quote") and await _agents.handle(t, tell, req_id, requester=requester, inputs=inputs):
        return
    if await grants.handle(sys.modules[__name__], t, tell, requester):     # 确认授权 #N / 撤销授权 #N / 授权列表
        return
    if not body.get("quote") and not chat and await sessions.handle(sys.modules[__name__], t, tell, requester):     # 新对话 / 另开 #N / 补充 #N
        return
    q = body.get("quote") or {}
    quote = message_input.describe(q, include_quote=False) if q else None
    remember(c, "owner", f"（管理员 {name_of(c, requester)}）{t}" if requester else t)

    cmd = nodes.command(me, t) if _agents and not q else None
    if cmd:                                     # 「/指令 内容」：查指令表，交给主智能体按指令的意思转译成任务去做
        name, desc, body, rest = cmd
        if not desc:
            have = "、".join(f"/{i['name']}" for i in nodes.notes_list(me, "command")) or "（还没有）"
            await tell(f"没有「/{name}」这个指令。现有的指令：{have}\n要加新指令：管理台「记忆库」里新增，类型选「指令」")
            return
        text = (f"他用了指令「/{name}」，后面写的是：{rest or '（什么都没写）'}\n"
                f"这个指令的意思：{desc}\n{body}\n\n"
                f"请按这个指令的意思，把他的要求转译成一段完整、具体的任务描述去做：交给合适的智能体（第 1 种），"
                f"或者就在你自己的工作目录里做完（第 5 种）。他后面没写内容、看不懂要做什么时，选 4 问他。")
        if not await router.route(me, text, tell, None, inputs=inputs, requester=requester, req_id=req_id, chat=chat):
            await tell("没有配置主智能体，用不了指令")
        return

    async def deliver(uid, name, text, chat=None):
        if chat:                                  # 他是在群里 @ 的：回到那个群里
            ok = await send_colleague(uid, text, chat)
            await tell(f"✅ 已在群里回复 **{name}**" if ok else f"❌ 在群里回复 {name} 失败（见日志）")
            return ok
        r = await send_to(uid, text)
        if r.get("errcode") == 0:
            record_out(c, name, text, uid)
            await tell(f"✅ 已发给 **{name}**")
        else:
            await tell(f"❌ 发给 {name} 失败：{r.get('errcode')} {r.get('errmsg')}")
        return r.get("errcode") == 0

    m = DRAFT_CMD.match(t)
    if m or t in CONFIRM or t in CANCEL:
        every, who = bool(m and m.group(1)), (m.group(3) if m and m.group(3) else "")
        send = t in CONFIRM or bool(m and "发" in t.split()[0])
        word = "发" if send else "取消"
        live, expired = drafts(c)
        if not live:
            if expired and send:
                await tell(f"给 {'、'.join(d['name'] for d in expired)} 的草稿已过期（超过 30 分钟），没有发送。需要的话请重新说一遍怎么回")
                return
            if m or t in ("发", "发送", "取消"):
                await tell("现在没有待确认的草稿")
                return
        else:
            if who:
                picked = [d for d in live if d["name"] == who] or [d for d in live if who in d["name"] or d["name"] in who]
                if len(picked) != 1:
                    await tell(f"没找到给「{who}」的草稿。待确认的有：{'、'.join(d['name'] for d in live)}")
                    return
            elif every or len(live) == 1:
                picked = live
            else:
                names = "、".join(d["name"] for d in live)
                await tell(f"有 {len(live)} 份草稿待确认：{names}。回「{word} {live[0]['name']}」处理其中一份，或回「全部{word}」")
                return
            oldest = min(d["ts"] for d in picked)
            if send and _agents and any(x["source"] == "route" and x["status"] in ("queued", "running")
                                        and oldest < datetime.fromisoformat(x["created_at"]).timestamp() > now().timestamp() - REVISING
                                        for x in _agents.recent(20)):      # 这份草稿写好之后你刚又说了话、主智能体还没处理完：多半是在改稿
                await tell("主智能体还在处理你上一句话，等它回复后再回「发」，免得发出去的是改之前的版本")
                return
            for d in picked:
                if not send:
                    drop_draft(c, d["uid"])
                    await tell(f"已取消给 {d['name']} 的回复")
                elif await deliver(d["uid"], d["name"], d["text"], d.get("chat")):
                    drop_draft(c, d["uid"])
            return

    uid, name, instr, hint = parse_owner(c, t, quote)
    if uid and instr.startswith("原话"):
        await deliver(uid, name, instr[2:].lstrip("：: ，,"))
    elif uid:                     # 说了大意：交给主智能体写，写好直接发出；名字是猜出来的（同音字之类）则存草稿让他确认
        guess = None if match_person(c, hint, strict=True) == (uid, name) else hint
        if not (_agents and await router.route(me, f"回复 {name}：{instr}", tell, quote, inputs=inputs, requester=requester, req_id=req_id,
                                              chat=chat, guess=guess)):
            await tell("没有配置主智能体，没法替你写。请用「原话」直接发，比如：回复 张三：原话 收到")
    elif hint:
        await tell(f"没找到「{hint}」。能回复的人：{'、'.join(people(c).values()) or '暂无'}")
    elif t in ("帮助", "help", "？", "?"):
        await tell(HELP + "\n指挥智能体：codex：要做的事 ｜ 任务列表 ｜ #编号 ｜ 停止 #编号 ｜ 继续 #编号：…"
                   + "\n指令：/名字 内容，比如「/pic 给张总鞠个躬」（指令表在管理台「记忆库」里，类型选「指令」）"
                   + ("\n已配置主智能体：直接用大白话说要做什么也可以。" if router.main_target(me) else ""))
    elif not (_agents and await router.route(me, t, tell, quote, inputs=inputs, requester=requester, req_id=req_id, chat=chat)):
        await tell(HELP)


# ---------- 长连接 ----------
class Conn:
    def __init__(self, ws):
        self.ws, self.waiting = ws, {}

    async def send(self, cmd: str, body: dict | None = None, wait: bool = False, req_id: str | None = None) -> dict:
        rid = req_id or uuid.uuid4().hex
        msg = {"cmd": cmd, "headers": {"req_id": rid}}
        if body is not None:
            msg["body"] = body
        fut = asyncio.get_running_loop().create_future() if wait and rid not in self.waiting else None
        if fut:
            self.waiting[rid] = fut
        await self.ws.send(json.dumps(msg))
        if not fut:
            return {}
        try:
            return await asyncio.wait_for(fut, ACK_WAIT)
        except asyncio.TimeoutError:
            return {"errcode": -1, "errmsg": "等待响应超时"}
        finally:
            self.waiting.pop(rid, None)

    def resolve(self, m: dict) -> bool:
        fut = self.waiting.get((m.get("headers") or {}).get("req_id"))
        if fut and not fut.done():
            fut.set_result(m)
            return True
        return False

    async def push(self, userid: str, text: str, kind: str = "single") -> dict:
        body = {"chatid": userid, "msgtype": "markdown", "markdown": {"content": text}}
        if kind == "single":
            body["chat_type"] = 1
        return await self.send("aibot_send_msg", body, wait=True)

    async def upload(self, data: bytes, kind: str, filename: str) -> str:
        """上传临时素材，返回 media_id。企业微信规定分三步：登记 → 逐片上传（每片不超过 512KB）→ 完成。"""
        chunks = [data[i:i + UPLOAD_CHUNK] for i in range(0, len(data), UPLOAD_CHUNK)]
        r = await self.send("aibot_upload_media_init", {"type": kind, "filename": filename, "total_size": len(data),
                                                        "total_chunks": len(chunks), "md5": hashlib.md5(data).hexdigest()}, wait=True)
        upload_id = (r.get("body") or {}).get("upload_id")
        if not upload_id:
            raise RuntimeError(f"登记上传失败：{r.get('errcode')} {r.get('errmsg')}")
        for i, chunk in enumerate(chunks):
            body = {"upload_id": upload_id, "chunk_index": i, "base64_data": base64.b64encode(chunk).decode()}
            for attempt in range(UPLOAD_TRIES):          # 网络抖一下不该让整个文件作废：每片失败了再试，一片一片来不并发
                r = await self.send("aibot_upload_media_chunk", body, wait=True)
                if r.get("errcode") == 0:
                    break
                if attempt < UPLOAD_TRIES - 1:
                    await asyncio.sleep(UPLOAD_RETRY_WAIT * (attempt + 1))
            else:
                raise RuntimeError(f"第 {i + 1}/{len(chunks)} 片上传失败（试了 {UPLOAD_TRIES} 次）：{r.get('errcode')} {r.get('errmsg')}")
        r = await self.send("aibot_upload_media_finish", {"upload_id": upload_id}, wait=True)
        media_id = (r.get("body") or {}).get("media_id")
        if not media_id:
            raise RuntimeError(f"完成上传失败：{r.get('errcode')} {r.get('errmsg')}")
        return media_id

    async def push_media(self, chatid: str, kind: str, media_id: str, chat_kind: str = "single") -> dict:
        """把传好的素材作为图片 / 文件消息发出去。"""
        body = {"chatid": chatid, "msgtype": kind, kind: {"media_id": media_id}}
        if chat_kind == "single":
            body["chat_type"] = 1
        return await self.send("aibot_send_msg", body, wait=True)


# ---------- 主人和机器人的对话记录 ----------
# 主智能体每次都是一次全新的运行，自己不记得上一句。所以把主人说的话、机器人回的话记下来，下次判断时带给它。
DIALOG_KEEP = 200            # 库里最多留这么多条
DIALOG_SKIP = ("🧭 收到，主智能体正在判断", "📩")      # 过场话、同事消息的转发提醒不算对话


def remember(c: sqlite3.Connection, role: str, text: str) -> None:
    text = (text or "").strip()
    if not text or text.startswith(DIALOG_SKIP):
        return
    c.execute("INSERT INTO dialog VALUES(?,?,?)", (now().timestamp(), role, text[:1500]))
    c.execute("DELETE FROM dialog WHERE rowid <= (SELECT MAX(rowid) FROM dialog) - ?", (DIALOG_KEEP,))
    c.commit()


def recent_dialog(c: sqlite3.Connection, n: int = 12, hours: float = 3, since: float | None = None) -> list[tuple[str, str]]:
    """最近几小时里主人和机器人的对话，从旧到新。since 不为空：只要这个时间之后的。"""
    rows = c.execute("SELECT role,text FROM dialog WHERE at>? ORDER BY rowid DESC LIMIT ?",
                     (now().timestamp() - hours * 3600 if since is None else since, n)).fetchall()
    return list(reversed(rows))


async def notify_owner(text: str) -> None:
    """发给主人；断线时先存起来，重连后补发。"""
    c = db()
    try:
        remember(c, "bot", text)
        own = owner(c)
        if not own:
            log(f"没有设置主人，通知未发送：{text[:60]}")
            return
        if _conn:
            r = await _conn.push(own, text)
            if r.get("errcode") == 0:
                record_out(c, name_of(c, own), text, own)      # 回主人的话也全文进存档，收件箱里才看得到完整对话
                return
            log(f"通知主人失败，稍后补发：{r}")
        pend = json.loads(cfg(c, "pending_notices") or "[]")
        cfg(c, "pending_notices", json.dumps((pend + [text])[-20:], ensure_ascii=False))
    finally:
        c.close()


async def notify_user(userid: str, text: str) -> None:
    """发给某个成员（智能体任务的发起人）；断线就只记日志，主人那边另有通知兜底。"""
    if _for_others(userid):
        text = unaddress(text)
    r = await _conn.push(userid, text) if _conn else {"errcode": -1, "errmsg": "未连接"}
    if r.get("errcode") != 0:
        log(f"通知 {userid[:6]}… 失败：{r.get('errmsg')}")
        return
    with closing(db()) as c:                  # 发给成员的话也记进存档，和其他回复一样进公共上下文
        record_out(c, name_of(c, userid), text, userid)


UPLOAD_CHUNK = 512 * 1024            # 企业微信规定的单片上限（编码前）
UPLOAD_TRIES = 3                     # 每个分片最多传几次
UPLOAD_RETRY_WAIT = 1                # 重传前等几秒（第二次重传等两倍）
# 什么文件都能发。企业微信有专门消息类型的（图片、视频、语音）按那种类型发，对方在聊天里直接看、直接播；
# 其余的、以及超出该类型上限或转不了格式的，一律按文件发。
IMAGE_EXT = {".png", ".jpg", ".jpeg", ".gif"}
IMAGE_MAX = 10 * 1024 * 1024         # 企业微信规定图片不超过 10MB，更大的按文件发
VIDEO_MAX = 10 * 1024 * 1024         # 视频消息只收 mp4，不超过 10MB
VIDEO_EXT = {".mov", ".m4v", ".avi", ".mkv", ".webm", ".wmv", ".flv", ".mpg", ".mpeg", ".3gp"}      # 这些先转成 mp4
VOICE_MAX = 2 * 1024 * 1024          # 语音消息只收 amr，不超过 2MB
VOICE_SECONDS = 60                   # 转出来的语音超过一分钟就不当语音条发了：按原文件发，音质不受损
AUDIO_EXT = {".mp3", ".wav", ".m4a", ".aac", ".ogg", ".opus", ".flac", ".aiff", ".aif", ".wma", ".caf"}   # 这些先转成 amr


def _transcode(path: Path, args: list[str], suffix: str) -> bytes | None:
    """用 ffmpeg 转一份格式。这台电脑没装 ffmpeg、或它转不了（比如没带 amr 编码器），返回 None。"""
    exe = shutil.which("ffmpeg")
    if not exe:
        return None
    with tempfile.TemporaryDirectory(prefix="wecom-out-") as d:
        out = Path(d) / ("out" + suffix)
        try:
            r = subprocess.run([exe, "-v", "error", "-nostdin", "-y", "-i", str(path), *args, str(out)],
                               capture_output=True, timeout=180)
        except (OSError, subprocess.TimeoutExpired):
            return None
        return out.read_bytes() if r.returncode == 0 and out.is_file() and out.stat().st_size else None


def native_form(path: Path, data: bytes) -> tuple[str, bytes, str] | None:
    """这个文件能不能按图片 / 视频 / 语音消息发：能则返回 (类型, 要上传的内容, 文件名)；不能返回 None，按文件发。"""
    ext, stem = path.suffix.lower(), re.sub(r"^\d+-", "", path.stem)
    if ext in IMAGE_EXT:
        return ("image", data, stem + ext) if len(data) <= IMAGE_MAX else None
    if ext == ".mp4":
        return ("video", data, stem + ext) if len(data) <= VIDEO_MAX else None
    if ext == ".amr":
        return ("voice", data, stem + ext) if len(data) <= VOICE_MAX else None
    if ext in VIDEO_EXT:
        mp4 = _transcode(path, ["-pix_fmt", "yuv420p", "-movflags", "+faststart"], ".mp4")
        return ("video", mp4, stem + ".mp4") if mp4 and len(mp4) <= VIDEO_MAX else None
    if ext in AUDIO_EXT:
        amr = _transcode(path, ["-vn", "-ar", "8000", "-ac", "1", "-b:a", "12.2k"], ".amr")
        # 12.2k 的 amr 每秒 1600 字节，由此算出时长
        return ("voice", amr, stem + ".amr") if amr and len(amr) <= min(VOICE_MAX, 6 + 1600 * VOICE_SECONDS) else None
    return None
REPLY_WINDOW = 24 * 3600             # 收到消息后 24 小时内可以对它回复
_last_req: dict[str, tuple[str, float]] = {}     # 每个人最近一条私聊消息的 req_id：主动推送发不出附件时，改用「回复」再试


async def send_file(userid: str | None, path, chat: str | None = None) -> tuple[str | None, str | None]:
    """把 media/ 下的一个文件发给某人（userid 为空 = 主人），并记进存档。什么类型的文件都发：
    能按图片 / 视频 / 语音消息发的按那种发，发不出去或不属于这几种的按文件发。
    返回 (发出去的类型, 失败原因)：成功时原因为 None，失败时类型为 None。"""
    path = Path(path)
    with closing(db()) as c:
        who = userid or owner(c)
    if not who:
        return None, "还没有设置主人"
    to, where = (chat or who), ("group" if chat else "single")      # chat 不为空 = 发到那个群里（他在群里下的指令）
    if not _conn:
        return None, "机器人当前没连上企业微信"
    why = outputs.check(path)
    if why:
        return None, why
    name = re.sub(r"^\d+-", "", path.name)          # 留底时加的序号不带给对方
    data, why = path.read_bytes(), ""
    native = await asyncio.to_thread(native_form, path, data)       # 转格式可能要几秒，不能卡住收消息
    for kind, payload, fname in ([native] if native else []) + [("file", data, name)]:
        for attempt in range(SEND_TRIES):       # 企业微信临时出错（「稍后重试」、超时）：等一下整个重新传，几次都不行才换下一种发法
            try:
                conn = _conn
                if not conn:
                    return None, "机器人当前没连上企业微信"
                media_id = await conn.upload(payload, kind, fname)
                r = await conn.push_media(to, kind, media_id, where)
                req, at = _last_req.get(to, ("", 0))
                if r.get("errcode") != 0 and req and time.time() - at < REPLY_WINDOW:
                    log(f"主动推送{kind}失败（{r.get('errcode')} {r.get('errmsg')}），改用回复再试")
                    r = await conn.send("aibot_respond_msg", {"msgtype": kind, kind: {"media_id": media_id}}, wait=True, req_id=req)
                if r.get("errcode") == 0:
                    with closing(db()) as c:
                        record_out(c, name_of(c, who), f"[{outputs.LABEL[kind]}] {name}", to, where, media=str(path))
                    return kind, None
                why = f"{r.get('errcode')} {r.get('errmsg')}"
            except Exception as e:
                why = str(e)
            transient = bool(TRANSIENT.search(why))
            log(f"按{kind}发送 {name} 失败{f'（第 {attempt + 1} 次）' if transient else ''}：{why}")
            if not transient or attempt == SEND_TRIES - 1:
                break
            await asyncio.sleep(SEND_RETRY_WAIT * (attempt + 1))
    return None, f"企业微信没有收下（{why}）"


SEND_TRIES = 3                       # 一种发法碰到临时错误最多试几次
SEND_RETRY_WAIT = 3                  # 重试前等几秒（第二次等两倍）
TRANSIENT = re.compile(r"(?:^|\D)-1\s|retry|temporar|busy|timeout|超时|稍后|未连接|system error", re.I)   # 看起来是企业微信临时出错


# ---------- 处理中的提示 ----------
# 凡是对方发来一句话、要等智能体处理的地方，消息一到就先在他那条消息下面回一条流式消息，说明处理到哪了；
# 处理完，同一条消息换成正式内容。提示里只有总机自己写的阶段和用时，不含智能体的任何输出。
THINK_EVERY = 1              # 没有正文可显示时，多久刷新一次（用时每秒走一下）
THINK_PHRASE = 5             # 随机挑的那句话几秒换一句（秒数每秒走，话不用换那么勤）
TYPE_GAP = 0.35              # 打字效果：一段一段出来时，相邻两段隔多久
# 不显示已用秒数：秒数一变就要刷新一次这条消息，企业微信每收到一次刷新，下面那三个点的动画就重来一次（看起来每秒闪一下）。
# 试过把秒数放到「思考过程」区外面，一样闪。不显示之后，只有文字变了才刷新
SHOW_SECONDS = False
TYPE_MAX = 6                 # 打字效果：最多分几段出完
# 智能体实际做的每一步（节点传上来的）怎么说给对方听。给主人、管理员私下看的带细节（命令、工具名、它中途说的话）；
# 给同事和群里看的只说这一类大概在做什么
STEP_PLAIN = {"think": "正在思考", "cmd": "正在查看和运行", "tool": "正在调用工具", "file": "正在处理文件", "agent": "正在让帮手去查", "write": "正在写回答"}
STEP_DETAIL = {"cmd": "运行命令：", "tool": "调用工具：", "file": "修改文件："}
THINK_TICK = 0.5             # 多久看一次智能体有没有写出新的正文
THINK_LIVE_EVERY = 1.0       # 正文在变时，最快多久刷新一次（企业微信官方示例是每秒一次）
THINK_FAILS = 3              # 连着这么多帧发不出去才放弃这条提示（偶尔一帧回执迟到不算）
# 智能体在想的时候自己不输出任何内容。这段时间显示的话是随机挑的，只为了让对方知道还在处理，不代表它真的在做这一步。
THINK_FILLER = ("正在理解这句话的意思", "正在回想相关的情况", "正在整理思路", "正在斟酌怎么说", "正在核对细节",
                "正在组织语言", "正在想有没有遗漏", "正在换个角度再想想", "正在把话说得更清楚一点", "快好了，再想一下")
# 给主人出方案时对方看到的：不能让人以为机器人正在写给他的答复（最后他只会收到一句「已收到」）
THINK_FILLER_HOLD = ("正在理解这句话的意思", "正在回想相关的情况", "正在整理思路", "正在核对细节", "正在想有没有遗漏", "正在换个角度再想想")
THINK_GRACE = 10             # 任务结束后等这么久，还没有正式内容来收尾，就用一句话把这条消息结束掉
STAGES_REPLY = ("已收到，正在排队", "正在想怎么回答")        # 主智能体直接回复对方
STAGES_HOLD = ("已收到，正在排队", "已收到，正在处理")        # 给主人出方案：不向对方透露在想什么
STAGES_JUDGE = ("已收到，正在排队", "正在判断该怎么处理")      # 主人、管理员的大白话
STAGES_TASK = ("等待开始", "正在执行")                        # 干活的任务
LATER = "⏳ 还没处理完，结果出来后另行通知"
_thinking: dict[int, dict] = {}       # 任务编号 → 这条提示的状态（req_id、stream_id、开始时间、发给谁……）
_partials: dict[int, str] = {}        # 任务编号 → 智能体到目前为止写出来的内容（节点边生成边传上来）
_steps: dict[int, list] = {}          # 任务编号 → 智能体实际做过的每一步（节点传上来的，最多留最近十来步）


def think_text(status: str, elapsed: float, stages: tuple = STAGES_REPLY, phrase: str | None = None, steps: list | None = None) -> str:
    """放在 <think> 里：企业微信客户端会把它当作「思考过程」展示。排队时如实说在排队；
    开始处理后，有真实步骤（steps，每行一步）就显示真实步骤，没有才用 phrase（随机挑的一句话）。"""
    used = f"（已用 {int(elapsed)} 秒）"
    lines = steps if status != "queued" and steps else [stages[0] if status == "queued" else phrase or stages[1]]
    return "<think>" + "\n".join(lines[:-1] + [lines[-1] + (used if SHOW_SECONDS else "")]) + "</think>"


def set_steps(tid: int, steps: list) -> None:
    """节点传来智能体实际做过的每一步（管理台线程里调用）。"""
    _steps[tid] = [{"k": str(s.get("k"))[:10], "t": str(s.get("t") or "")[:300]} for s in steps[-12:] if isinstance(s, dict)]


def _step_lines(st: dict) -> list[str]:
    """把真实步骤说成一行一行的话（最近 5 步，相邻重复的只留一句）。"""
    out = []
    for s in _steps.get(st["tid"], []):
        kind, text = s["k"], " ".join(s["t"].split())
        if kind == "cmd":                       # codex 把命令包在 /bin/zsh -lc '…' 里，只显示里面那句
            m = re.fullmatch(r"""\S*(?:sh|bash|zsh) -l?c (['"])(.*)\1""", text)
            text = m.group(2) if m else text
        if kind == "say":                       # 它中途自己说的话：只给主人、管理员私下看
            line = text[:200] if st["detail"] and text else None
        elif st["detail"] and text and kind in STEP_DETAIL:
            line = STEP_DETAIL[kind] + text[:120]
        else:
            line = STEP_PLAIN.get(kind)
        if line and (not out or out[-1] != line):
            out.append(line)
    return out[-5:]


def _type_cuts(text: str) -> list[int]:
    """打字效果：整段话分几次出来，每次出到哪（尽量停在标点或换行后面）。短的不分。"""
    n = min(TYPE_MAX, len(text) // 25)
    cuts = set()
    for k in range(1, n):
        i = len(text) * k // n
        m = re.search(r"[。！？；，、：,.!?\n ]", text[i:i + 15])
        cuts.add(i + m.end() if m else i)
    return sorted(c for c in cuts if 0 < c < len(text))


def set_partial(tid: int, text: str) -> None:
    """节点传来智能体写到一半的内容（管理台线程里调用）。"""
    _partials[tid] = text[-20_000:]


def _live_text(st: dict) -> str | None:
    """智能体已经写出来的正文（逐字显示用）。只有它的决定正是「直接给这个人看的话」时才显示：
    直接回复对方的任务认 reply，主人的大白话认 answer；别的决定（要问主人、派任务、给同事的草稿）里的话不是给他看的。"""
    raw = _partials.get(st["tid"])
    if not st["show"] or not raw:
        return None
    action, text = router.partial_decision(raw)
    if action != st["show"] or (action == "reply" and len(text) > TRUSTED_MAX):      # 直接回复对方的有字数上限，超了最终不会发
        return None
    if st["redact"]:
        text = redact(re.sub(r"[!-~]+$", "", text))[0]      # 末尾还没写完的英文数字串先不显示：密钥要写全了才认得出来
    if _for_others(st["uid"]):                  # 不是给主人看的：开头的「主人，」不显示，只写出「主」「主人」半截时也先不显示
        text = unaddress(text)
        if text.strip() and "主人，".startswith(text.strip()):
            return None
    return text if text.strip() else None


# 「处理中」的状态同时记在数据库里（config 表的 think:任务编号），服务重启后读回来接着显示、或者把那条消息收尾，
# 不然重启时正在显示的那条消息会一直挂着三个点
THINK_SAVED = ("tid", "req_id", "stream_id", "uid", "chat", "head", "stages", "bye", "show", "redact", "detail", "filler", "at")
THINK_STALE = "✅ 已处理完，结果见下面的消息"      # 重启期间任务已经做完、结果另发了：用这句把原来那条消息结束掉


def _save_thinking(st: dict) -> None:
    with closing(db()) as c:
        cfg(c, f"think:{st['tid']}", json.dumps({k: st[k] for k in THINK_SAVED}, ensure_ascii=False))


def _forget_thinking(tid: int) -> None:
    with closing(db()) as c:
        cfg(c, f"think:{tid}", delete=True)


async def restore_thinking() -> None:
    """连上企业微信之后调用：把数据库里记着、内存里却没有的「处理中」状态读回来（说明服务重启过）。
    任务还在排队或运行：接着刷新那条消息；任务已经结束（结果在重启前后另发过了）：用一句话把那条消息结束掉；
    超过企业微信流式消息的时限：那条消息已经被企业微信自己结束了，直接丢掉记录。"""
    with closing(db()) as c:
        rows = c.execute("SELECT k,v FROM config WHERE k LIKE 'think:%'").fetchall()
    for key, raw in rows:
        try:
            saved = json.loads(raw)
            tid = int(saved["tid"])
            st = {**{k: saved[k] for k in THINK_SAVED}, "tid": tid, "stages": tuple(saved["stages"]), "lock": asyncio.Lock(),
                  "live": None, "started": time.monotonic() - max(0.0, time.time() - float(saved["at"])), "restored": True}
        except (ValueError, KeyError, TypeError):
            with closing(db()) as c:
                cfg(c, key, delete=True)
            continue
        if tid in _thinking:
            continue                            # 只是断线重连，状态一直在内存里
        if time.monotonic() - st["started"] > agent.STREAM_WINDOW:
            _forget_thinking(tid)
            continue
        status = ((_agents.get(tid) if _agents else None) or {}).get("status")
        if status in ("queued", "running"):
            _thinking[tid] = st
            asyncio.create_task(_think_loop(st))
            log(f"服务重启后接着显示任务 #{tid} 的处理进度")
            continue
        _forget_thinking(tid)
        r = await _think_frame(st, _with_head(st, THINK_STALE), True)
        ok = r.get("errcode") == 0
        log(f"服务重启前任务 #{tid} 的「处理中」消息" + ("已收尾" if ok else f"没能收尾：{r.get('errcode')} {r.get('errmsg')}"))
        if ok:
            with closing(db()) as c:
                record_out(c, name_of(c, st["uid"]), _with_head(st, THINK_STALE), st["chat"] or st["uid"], "group" if st["chat"] else "single")


def start_thinking(tid: int, req_id: str | None, uid: str | None = None, chat: str | None = None, head: str = "",
                   stages: tuple = STAGES_REPLY, bye: str | None = None, show: str | None = None, redact: bool = False) -> bool:
    """开始对某条消息显示「处理中」，跟着任务 tid 的状态走。uid 为空 = 主人；head 是一直显示在上面的话；
    bye 是没有正式内容来收尾时用的结束语；show 是智能体的哪种决定可以边写边显示（见 _live_text），redact 表示显示前先隐去账号密码。
    没有那条消息的 req_id、没连上、或管理台关掉了，返回 False（照常另发消息）。"""
    if not req_id or not _conn or not CONFIG.get("agent", {}).get("progress", True):
        return False
    with closing(db()) as c:
        own = owner(c)
    uid = uid or own
    if not uid:
        return False
    st = _thinking[tid] = {"tid": tid, "req_id": req_id, "stream_id": f"think{tid}_{int(time.time())}", "started": time.monotonic(),
                           "at": time.time(),
                           "lock": asyncio.Lock(), "uid": uid, "chat": chat, "head": head, "stages": stages,
                           "bye": bye or TRUSTED_HOLD, "show": show, "redact": redact,
                           "filler": None, "live": None,
                           # 处理过程的细节（命令、它中途说的话）只给主人、管理员私下看
                           "detail": not chat and (uid == own or bool(_agents and _agents.is_admin(uid)))}
    pool = None if stages is STAGES_TASK else THINK_FILLER_HOLD if stages is STAGES_HOLD else THINK_FILLER
    st["filler"] = random.sample(pool, len(pool)) if pool else None
    _save_thinking(st)
    asyncio.create_task(_think_loop(st))
    return True


_hold_seq = 0


def hold_thinking(req_id: str | None, uid: str | None = None, chat: str | None = None) -> int | None:
    """消息刚到、任务还没建（在等他有没有下一句）：先在这条消息下面显示「处理中」，不让他干等。
    返回一个临时编号，任务建好后用 adopt_thinking 接过去；显示不了返回 None。"""
    global _hold_seq
    _hold_seq -= 1
    key = _hold_seq
    if not start_thinking(key, req_id, uid, chat=chat, stages=STAGES_JUDGE):
        return None
    _thinking[key]["hold"] = True
    _forget_thinking(key)                       # 临时的不用记进数据库
    return key


def adopt_thinking(key: int | None, tid: int, bye: str, show: str | None = None) -> bool:
    """hold_thinking 开始的那条提示，改为跟着任务 tid 走。"""
    st = _thinking.pop(key, None) if key is not None else None
    if not st:
        return False
    st.pop("hold", None)
    st.update(tid=tid, bye=bye, show=show)
    _thinking[tid] = st
    _save_thinking(st)
    return True


def move_thinking(old: int, new: int, head: str, stages: tuple = STAGES_TASK, bye: str = LATER) -> bool:
    """同一条提示改为跟着另一个任务走（主智能体判断完、派出了任务）：head 换成新的，继续显示那个任务的进度。"""
    st = _thinking.pop(old, None)
    if not st:
        return False
    st.update(tid=new, head=head, stages=stages, bye=bye, show=None, filler=None)
    _thinking[new] = st
    _forget_thinking(old)
    _save_thinking(st)
    with closing(db()) as c:                    # head 之后会被结果换掉，先记进存档和对话
        if st["uid"] == owner(c) and not st["chat"]:
            remember(c, "bot", head)
        record_out(c, name_of(c, st["uid"]), head, st["chat"] or st["uid"], "group" if st["chat"] else "single")
    return True


async def drop_thinking(tid: int) -> bool:
    """没有正式内容可给：用这条提示自己的结束语收尾，不让它一直挂着。没有在提示则什么都不做。"""
    st = _thinking.get(tid)
    return await end_thinking(tid, _with_head(st, st["bye"])) if st else False


async def _think_frame(st: dict, content: str, finish: bool) -> dict:
    """发一帧并等回执。加锁保证一帧一帧来：收尾的那一帧不会被前一帧迟到的回执当成自己的。"""
    async with st["lock"]:
        conn = _conn
        if not conn:
            return {"errcode": -1, "errmsg": "未连接"}
        return await conn.send("aibot_respond_msg", {"msgtype": "stream", "stream": {
            "id": st["stream_id"], "finish": finish, "content": content[:6000]}}, wait=True, req_id=st["req_id"])


def _with_head(st: dict, text: str) -> str:
    return f"{st['head']}\n\n{text}" if st["head"] else text


async def _think_loop(st: dict) -> None:
    idle, shown, sent_at, fails = 0.0, None, 0.0, 0
    while _thinking.get(st["tid"]) is st:
        tid = st["tid"]
        status = "queued" if st.get("hold") else ((_agents.get(tid) if _agents else None) or {}).get("status")
        elapsed = time.monotonic() - st["started"]
        if elapsed > agent.STREAM_WINDOW or idle >= THINK_GRACE:
            break                               # 企业微信规定 10 分钟内必须结束；或任务早就结束了却没有正式内容来收尾（任务中断）
        if status not in ("queued", "running"):
            idle += 0.2                         # 任务刚结束：正式内容马上就来，先等一等
            await asyncio.sleep(0.2)
            continue
        idle = 0.0
        live = _live_text(st)                   # 智能体已经在写正文了：有新字就刷新；否则每隔几秒换一句话
        phrase = st["filler"][int(elapsed // THINK_PHRASE) % len(st["filler"])] if st["filler"] else None
        content = _with_head(st, live or think_text(status, elapsed, st["stages"], phrase, _step_lines(st)))
        if content != shown and (shown is None or time.monotonic() - sent_at >= (THINK_LIVE_EVERY if live else THINK_EVERY)):
            r = await _think_frame(st, content, False)
            sent_at = time.monotonic()
            if r.get("errcode") != 0:           # 这一帧没发出去：隔一会儿再试；连着几帧都不行才放弃，正式内容改为另发一条
                fails += 1
                log(f"「处理中」的一帧没发出去（任务 #{tid}，第 {fails} 次）：{r.get('errcode')} {r.get('errmsg')}")
                if fails >= THINK_FAILS:
                    if _thinking.get(st["tid"]) is st:
                        del _thinking[st["tid"]]
                        _forget_thinking(st["tid"])
                    return
            else:
                fails, shown = 0, content
                if st.pop("restored", None):    # 重启后换了一条连接，还能不能刷新原来那条消息：记一笔，以后好查
                    log(f"服务重启后刷新任务 #{tid} 原来那条「处理中」消息：企业微信接受了")
                if live:
                    st["live"] = live           # 对方实际看到过的正文
        await asyncio.sleep(THINK_TICK)
    if _thinking.get(st["tid"]) is st:
        await end_thinking(st["tid"], _with_head(st, st["bye"]))


async def end_thinking(tid: int, text: str) -> bool:
    """用正式内容结束「处理中」那条消息并记进存档。没有在提示、或者发不出去，返回 False（调用方照常另发）。"""
    st = _thinking.pop(tid, None)
    _partials.pop(tid, None)
    _steps.pop(tid, None)
    if not st:
        return False                            # 数据库里可能还记着（重启后还没读回）：留给 restore_thinking 去收尾
    if _for_others(st["uid"]):                  # 不是给主人看的：不带「主人，」
        text = unaddress(text)
    _forget_thinking(tid)
    if not st.get("live") and CONFIG.get("agent", {}).get("stream", True):
        for cut in _type_cuts(text):            # 正文没来得及逐字显示（智能体一下子就写完了）：分几段出来，像打字一样
            if (await _think_frame(st, text[:cut], False)).get("errcode") != 0:
                break
            await asyncio.sleep(TYPE_GAP)
    r = await _think_frame(st, text, True)
    if r.get("errcode") != 0:
        log(f"没能在「处理中」那条消息里给出结果（任务 #{tid}）：{r.get('errcode')} {r.get('errmsg')}")
        return False
    seen = st.get("live") if st.get("live") and not text.startswith(st["live"][:20]) else None
    with closing(db()) as c:
        mine, name = st["uid"] == owner(c), name_of(c, st["uid"])
        if seen:                                # 对方看到过写到一半的内容，最后却换成了别的话：存档里要留下他实际看到过什么
            record_out(c, name, f"（逐字显示过、随后被换掉的内容）{seen}", st["chat"] or st["uid"], "group" if st["chat"] else "single")
        if mine and not st["chat"]:
            remember(c, "bot", text)            # 回主人的话要记进对话，主智能体下次才接得上
        record_out(c, name, text, st["chat"] or st["uid"], "group" if st["chat"] else "single")
    if seen and not mine:
        asyncio.create_task(notify_owner(f"ℹ️ **{name}** 在答复写到一半时看到过下面这段，之后被换成了「{text[:100]}」：\n\n{seen[:1500]}"))
    return True


async def answer_colleague(tid: int, uid: str, text: str, chat: str | None = None) -> bool:
    """主智能体直接回复对方：正在显示「处理中」就把那条消息换成答复，否则（或换不成）照常发一条。"""
    return await end_thinking(tid, text) or await (send_colleague(uid, text, chat) if chat else send_colleague(uid, text))


# ---------- 选择卡片 ----------
# 需要对方做选择时，优先发一张带按钮的卡片。按钮只是快捷方式：点一下等于替他发出那句话；他不点、自己打字照样可以。
CARD_TTL = 24 * 3600         # 卡片发出后这么久内可以点
CARD_MAX = 6                 # 企业微信规定一张卡片最多 6 个按钮


def _button(label: str) -> str:
    """按钮上的字：企业微信建议不超过 10 个字。"""
    return label if len(label) <= 10 else label[:9] + "…"


async def send_card(userid: str | None, title: str, options: list, desc: str = "", kind: str = "", chat: str | None = None) -> bool:
    """给某人（userid 为空 = 主人）发一张选择卡片。options 是 [(按钮上的字, 点了之后替他发出的话)]。
    chat 不为空 = 发到那个群里（他是在群里下的指令）：全群看得到，但只有他本人点才算，别人点没有反应。
    kind="ask" 表示按钮上的话要靠当时的上下文才看得懂：他自己打字回复之后，这张卡片就作废。
    发不出去返回 False；调用方的文字里都另外写了打字的办法，卡片没发出去不影响使用。"""
    options = [(str(a).strip(), str(b).strip()) for a, b in options if str(a).strip() and str(b).strip()][:CARD_MAX]
    if not CONFIG.get("agent", {}).get("cards", True) or not options or not _conn:
        return False
    tid = f"c{int(time.time())}_{uuid.uuid4().hex[:10]}"
    with closing(db()) as c:
        to = userid or owner(c)
        if not to:
            return False
        for k, v in c.execute("SELECT k,v FROM config WHERE k LIKE 'card:%'").fetchall():      # 顺手清掉过期的
            if json.loads(v).get("ts", 0) < time.time() - CARD_TTL:
                cfg(c, k, delete=True)
        cfg(c, f"card:{tid}", json.dumps({"uid": to, "title": title, "options": options, "kind": kind, "ts": time.time(),
                                          "chat": chat}, ensure_ascii=False))       # 先记下再发：对方手快也点得到
        if chat:
            desc = f"请 {name_of(c, to)} 选。{desc}"
    card = {"card_type": "button_interaction", "main_title": {"title": title[:26], "desc": desc[:30]},
            "button_list": [{"text": _button(label), "style": 1 if i == 0 else 2, "key": str(i)} for i, (label, _) in enumerate(options)],
            "task_id": tid}
    conn = _conn
    r = await conn.send("aibot_send_msg", {"chatid": chat or to, "chat_type": 2 if chat else 1, "msgtype": "template_card",
                                           "template_card": card}, wait=True) if conn else {"errcode": -1, "errmsg": "未连接"}
    with closing(db()) as c:
        if r.get("errcode") != 0:
            cfg(c, f"card:{tid}", delete=True)
            log(f"选择卡片没发出去：{r.get('errcode')} {r.get('errmsg')}")
            return False
        record_out(c, name_of(c, to), f"[选择卡片] {title}：{' ｜ '.join(a for a, _ in options)}", chat or to,
                   "group" if chat else "single")
    return True


async def card_click(conn, body: dict, req_id: str | None) -> dict | None:
    """有人点了卡片上的按钮：把卡片改成「已选择」（企业微信要求 5 秒内），并返回一条等同于他亲手发出那句话的消息。
    卡片已经用过、过期、或不是发给他的，返回 None。
    群里的卡片全群都看得到：别人点了、或卡片已经用过，一律不动卡片（更新会替换所有人看到的那张），只当没点。"""
    ev = body.get("event") or {}
    data = ev.get("template_card_event") or ev          # 实际推来的在 template_card_event 里；官方 SDK 的类型写在外层，两种都认
    tid, key = str(data.get("task_id") or ""), str(data.get("event_key") or "")
    uid = (body.get("from") or {}).get("userid")
    with closing(db()) as c:
        card = json.loads(cfg(c, f"card:{tid}") or "null")
        ok = (bool(card) and card["uid"] == uid and card["ts"] > time.time() - CARD_TTL
              and key.isdigit() and int(key) < len(card["options"]))
        if ok:
            cfg(c, f"card:{tid}", delete=True)          # 一张卡片只算一次
    in_group = body.get("chattype") == "group" or bool(body.get("chatid")) or bool((card or {}).get("chat"))
    if not ok and in_group and not (card and card["uid"] == uid):
        return None
    label, command = card["options"][int(key)] if ok else ("", "")
    done = {"card_type": "button_interaction",
            "main_title": {"title": str((card or {}).get("title") or "选择")[:26],
                           "desc": f"已选择：{label}"[:30] if ok else "这张卡片已经处理过或已过期"},
            "button_list": [{"text": _button("✓ " + label) if ok else "已失效", "style": 2, "key": "done"}], "task_id": tid}
    await conn.send("aibot_respond_update_msg", {"response_type": "update_template_card", "template_card": done}, req_id=req_id)
    if not ok:
        return None
    log(f"{uid[:6]}… 在卡片上选了「{label}」")
    place = {"chattype": "group", "chatid": card["chat"]} if card.get("chat") else {"chattype": "single"}      # 群号取发卡片时记下的
    return {"msgid": "card_" + uuid.uuid4().hex, "msgtype": "text", "text": {"content": command}, **place,
            "from": {"userid": uid}, "card_click": label}


def drop_asks(c: sqlite3.Connection, uid: str) -> None:
    """他自己打字回复了：之前问他问题的那些卡片作废（按钮上的话离开了当时的上下文就没有意义）。"""
    for k, v in c.execute("SELECT k,v FROM config WHERE k LIKE 'card:%'").fetchall():
        d = json.loads(v)
        if d.get("uid") == uid and d.get("kind") == "ask":
            cfg(c, k, delete=True)


async def notify_chat(chat: str, text: str, userid: str | None = None) -> None:
    """发到某个群里：主人或管理员在群里 @ 机器人下的指令，回答和结果回到那个群。userid 是下指令的人，空 = 主人。"""
    with closing(db()) as c:
        who = userid or owner(c)
    await send_colleague(who, text, chat)


def unmention(body: dict) -> dict:
    """群里 @ 机器人的消息：去掉开头的「@名字 」，剩下的才是他说的话（固定指令才对得上）。"""
    kind = body.get("msgtype")
    content = (body.get(kind) or {}).get("content") if kind in ("text", "voice") else None
    if not isinstance(content, str):
        return body
    return {**body, kind: {**body[kind], "content": re.sub(r"^(?:@\S+\s+)+", "", content.strip())}}


def display_name(userid: str) -> str:
    c = db()
    try:
        return name_of(c, userid)
    finally:
        c.close()


async def flush_notices() -> None:
    c = db()
    pend = json.loads(cfg(c, "pending_notices") or "[]")
    cfg(c, "pending_notices", delete=True)
    c.close()
    for t in pend:
        await notify_owner(t)


async def stream_reply(req_id: str, stream_id: str, content: str, finish: bool, to: str | None = None) -> None:
    """对某条消息回复/刷新流式消息（10 分钟内有效）。失败时最终结果改为推送给 to（空 = 主人）。"""
    if _for_others(to):
        content = unaddress(content)
    fallback = (lambda: notify_user(to, content)) if to else (lambda: notify_owner(content))
    if not _conn:
        if finish:
            await fallback()
        return
    r = await _conn.send("aibot_respond_msg", {"msgtype": "stream", "stream": {
        "id": stream_id, "finish": finish, "content": content[:6000]}}, wait=finish, req_id=req_id)
    if finish and r.get("errcode") not in (0, None):
        log(f"流式回复失败，改为推送：{r}")
        await fallback()
    elif finish and not to:
        with closing(db()) as c:
            remember(c, "bot", content)
            if owner(c):
                record_out(c, name_of(c, owner(c)), content, owner(c))


def in_loop(fn, *args, timeout: float = 15):
    """管理台线程里调用：把 fn(*args) 放到主事件循环执行并取回结果。"""
    async def call():
        return fn(*args)
    return asyncio.run_coroutine_threadsafe(call(), _loop).result(timeout)


ACK_WAIT = 15                # 发出一帧后等服务端回执的秒数（分片上传的回执有时要六七秒）
HEARTBEAT_EVERY = 30         # 多久发一次心跳
HEARTBEAT_MISSES = 2         # 连续几次心跳没有回应，就认定连接已经断了


async def heartbeat(conn: Conn) -> None:
    """定时发心跳并等回应。连接有时断了系统却不报错：表面在线，实际收不到消息，平台也不补发。
    所以连续几次没等到回应就主动关掉连接，外层随即重连。"""
    missed = 0
    while True:
        await asyncio.sleep(HEARTBEAT_EVERY)
        r = await conn.send("ping", wait=True)
        if "headers" in r:                               # 服务端回了一帧（不管内容）就说明连接是通的
            missed = 0
            set_status(heartbeat_at=now().isoformat())
            continue
        missed += 1
        log(f"心跳没有回应（连续 {missed} 次）")
        if missed >= HEARTBEAT_MISSES:
            log("连接已无响应，断开后重连")
            await conn.ws.close()
            return


async def session(bot_id: str, secret: str, c: sqlite3.Connection) -> str:
    """跑一次连接，返回断开原因。"""
    async with websockets.connect(WS_URL, ping_interval=None, open_timeout=20, close_timeout=2) as ws:
        conn = Conn(ws)
        await ws.send(json.dumps({"cmd": "aibot_subscribe", "headers": {"req_id": uuid.uuid4().hex},
                                  "body": {"bot_id": bot_id, "secret": secret}}))
        resp = json.loads(await asyncio.wait_for(ws.recv(), 20))
        if resp.get("errcode") != 0:
            raise RuntimeError(f"订阅失败 {resp.get('errcode')} {resp.get('errmsg')}")
        log("已连接并订阅")
        set_status(connected=True, connected_at=now().isoformat(), last_error=None)
        global _conn
        _conn = conn
        tasks = {asyncio.create_task(heartbeat(conn))}
        reconfig = False

        async def watch_reconfig():
            nonlocal reconfig
            await _reconnect.wait()
            _reconnect.clear()
            reconfig = True
            await ws.close()

        if _reconnect:
            tasks.add(asyncio.create_task(watch_reconfig()))

        async def tell(text):
            remember(c, "bot", text)
            r = await conn.push(owner(c), text)
            if r.get("errcode") != 0:
                log(f"发给主人失败：{r}")
            elif owner(c):
                record_out(c, name_of(c, owner(c)), text, owner(c))

        def spawn(coro):
            t = asyncio.create_task(coro)
            tasks.add(t)
            t.add_done_callback(tasks.discard)

        spawn(flush_notices())
        spawn(restore_thinking())

        async def process(body, req_id=None):
            try:
                saved = await asyncio.to_thread(archive_message, body)
            except Exception as e:
                log(f"存档出错：{e!r}")
                return
            if not saved:
                return
            note, files = saved
            inputs = message_input.inputs(sys.modules[__name__], body, files) if _agents else None
            uid = (body.get("from") or {}).get("userid")
            if uid and req_id and body.get("chattype") == "single":
                _last_req[uid] = (req_id, time.time())
            if uid and not body.get("card_click"):
                drop_asks(c, uid)
            async def in_group(who):                # 主人、管理员在群里 @：和私聊下指令一样处理，回答、结果和文件发回这个群
                chat = body.get("chatid")
                async def tell_group(text):
                    await notify_chat(chat, text, who)
                try:
                    await handle_owner(c, body if body.get("card_click") else unmention(body), tell_group, conn.push, req_id,
                                       inputs={**(inputs or {}), "chat": chat}, requester=who, chat=chat)
                except Exception as e:
                    log(f"处理群里的指令出错：{e!r}")
                    await tell_group(f"❌ 出错了：{e}")

            async def group_fixed(who) -> bool:
                """群里的固定指令（codex：…、任务列表、#编号、停止、继续，以及群里卡片点出来的那句话）：只能管自己发起的任务，
                结果回这个群。who 为空 = 主人。不是固定指令、或管理台关掉了群里派任务，返回 False。"""
                ag_cfg = _agents.cfg if _agents else {}
                if not (_agents and body.get("chattype") == "group" and body.get("chatid") and not body.get("quote")
                        and ag_cfg["group_reply"] and ag_cfg["group_task"]):
                    return False
                said = message_input.command_text(body if body.get("card_click") else unmention(body))
                async def tell_chat(text, chat=body["chatid"]):
                    await notify_chat(chat, text, who)
                try:
                    return bool(said) and await _agents.handle(said, tell_chat, req_id, requester=who,
                                                              inputs={**(inputs or {}), "chat": body["chatid"]})
                except Exception as e:
                    log(f"处理群里的智能体指令出错：{e!r}")
                    return False

            group_cmd = (body.get("chattype") == "group" and bool(body.get("chatid")) and bool(_agents)
                         and CONFIG.get("agent", {}).get("group_command", True))
            if note:
                await tell(note)
                if group_cmd and _agents.is_admin(uid):
                    return await in_group(uid)
                if _agents and _agents.is_admin(uid) and body.get("chattype") == "single":     # 管理员：和主人一样处理，结果回给他本人
                    async def tell_admin(text, uid=uid):
                        await notify_user(uid, text)
                    try:
                        await handle_owner(c, body, tell_admin, conn.push, req_id, inputs=inputs, requester=uid)
                    except Exception as e:
                        log(f"处理管理员指令出错：{e!r}")
                        await tell_admin(f"❌ 出错了：{e}")
                    return
                # 指挥者也可以私聊机器人让智能体干活（默认可改文件，管理台可改成只读；只能管自己发起的任务）
                command = message_input.command_text(body)
                if (_agents and uid and _agents.allowed(uid) and body.get("chattype") == "single"
                        and command and not body.get("quote")):
                    async def tell_user(text, uid=uid):
                        await notify_user(uid, text)
                    try:
                        if await _agents.handle(command, tell_user, req_id, requester=uid, inputs=inputs):
                            return          # 是智能体指令，不用再给主人出回复方案
                    except Exception as e:
                        log(f"处理成员智能体指令出错：{e!r}")
                if uid and await group_fixed(uid):  # 别人在群里 @ 时用了固定指令：处理完了，不用再交给主智能体
                    return
                if _agents and uid:
                    try:
                        await router.propose(sys.modules[__name__], uid, body, inputs=inputs, req_id=req_id)
                    except Exception as e:
                        log(f"给同事消息出方案时出错：{e!r}")
            elif owner(c) and (body.get("from") or {}).get("userid") == owner(c):
                if group_cmd:
                    return await in_group(None)
                if await group_fixed(None):
                    return
                try:
                    if body.get("chattype") == "group" and _agents:       # 群里指令关掉了：主人在群里 @ 时和别人一样，交给主智能体直接处理
                        await router.propose(sys.modules[__name__], uid, body, inputs=inputs, req_id=req_id)
                    await handle_owner(c, body, tell, conn.push, req_id, inputs=inputs)
                except Exception as e:
                    log(f"处理主人指令出错：{e!r}")
                    await tell(f"❌ 出错了：{e}")

        async def clicked(body, req_id):
            try:
                picked = await card_click(conn, body, req_id)
            except Exception as e:
                log(f"处理卡片点击出错：{e!r}")
                return
            if picked:                      # 之后和他亲手发了这句话完全一样：存档、按他的身份处理
                await process(picked)

        try:
            async for raw in ws:
                m = json.loads(raw)
                cmd, body = m.get("cmd"), m.get("body") or {}
                if not cmd and conn.resolve(m):
                    continue
                if cmd == "aibot_msg_callback":
                    spawn(process(body, (m.get("headers") or {}).get("req_id")))
                elif cmd == "aibot_event_callback":
                    ev = (body.get("event") or {}).get("eventtype")
                    if ev == "disconnected_event":
                        return "kicked"
                    if ev == "template_card_event":
                        spawn(clicked(body, (m.get("headers") or {}).get("req_id")))
                elif m.get("errcode") not in (None, 0):
                    log(f"服务端返回错误：{m}")
            return "reconfig" if reconfig else "closed"
        except websockets.ConnectionClosed:
            if reconfig:  # 管理台改了配置，是我们主动断开的
                return "reconfig"
            raise
        finally:
            _conn = None
            for t in tasks:
                t.cancel()


async def run() -> None:
    global _loop, _reconnect
    global _agents
    _loop, _reconnect = asyncio.get_running_loop(), asyncio.Event()
    _agents = agent.Agents(sys.modules[__name__])
    _agents.start()
    import console
    url = console.start(sys.modules[__name__], CONFIG.get("console_port", DEFAULT_CONSOLE_PORT))
    log(f"管理台：{url or '启动失败，见上一条日志'}")
    c = db()
    delay = 5
    while True:
        bot_id, secret = credential("bot_id"), credential("secret")
        if not bot_id or not secret:
            log("未配置机器人 BotID / Secret，等待在管理台填写")
            set_status(connected=False, last_error="未配置机器人 BotID / Secret，请在管理台填写")
            await _reconnect.wait()
            _reconnect.clear()
            continue
        log(f"连接中，主智能体：{CONFIG.get('agent', {}).get('main') or '未指定'}")
        try:
            reason = await session(bot_id, secret, c)
            log(f"连接断开：{reason}")
            set_status(connected=False, last_error=None if reason == "reconfig" else reason)
            # 被别的连接顶掉时多等一会，避免两边来回抢；配置变更立刻重连
            delay = {"kicked": 300, "reconfig": 1}.get(reason, 5)
        except Exception as e:
            log(f"连接异常：{e!r}")
            set_status(connected=False, last_error=repr(e))
            delay = min(delay * 2, 300)
        try:  # 等待期间若管理台改了配置，立刻重连
            await asyncio.wait_for(_reconnect.wait(), delay)
            _reconnect.clear()
        except asyncio.TimeoutError:
            pass


# ---------- 命令行 ----------
def main() -> None:
    args = sys.argv[1:]
    cmd = args[0] if args else "show"
    if cmd == "run":
        if sys.stdout is None:      # Windows 计划任务用 pythonw 启动，没有控制台：日志自己写进 inbox.log
            sys.stdout = sys.stderr = open(HOME / "inbox.log", "a", encoding="utf-8", buffering=1)
        sysenv.extend_path()        # 后台服务的 PATH 比终端少，补上常见安装位置（找 codex / claude / wecom-cli / ffmpeg）
        while True:
            try:
                asyncio.run(run())
                break
            except Exception as e:
                if not sysenv.WINDOWS:      # macOS / Linux 由 launchd / systemd 负责重启
                    raise
                log(f"服务异常退出：{e!r}，60 秒后自动重启")     # Windows 计划任务不会可靠地重启崩溃的进程，自己兜底
                time.sleep(60)
    elif cmd == "show":
        c = db()
        if "--days" in args:
            n = int(args[args.index("--days") + 1])
            days = [(now() - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(n - 1, -1, -1)]
        else:
            days = [args[args.index("--date") + 1] if "--date" in args else now().strftime("%Y-%m-%d")]
        for d in days:
            rows = rows_for(c, d)
            if rows or len(days) == 1:
                print(f"## {d}（{len(rows)} 条）")
                for r in rows:
                    print(fmt_row(c, r))
    elif cmd == "status":
        c = db()
        s = json.loads(STATUS.read_text()) if STATUS.exists() else {}
        hb = s.get("heartbeat_at") or s.get("connected_at")
        alive = s.get("connected") and hb and (now() - datetime.fromisoformat(hb)).total_seconds() < 90
        print(f"服务：{'在线' if alive else '离线'}（最近心跳 {hb}，最近错误 {s.get('last_error')}）")
        print(f"主智能体：{CONFIG.get('agent', {}).get('main') or '未指定'}")
        print(f"最近一条消息：{s.get('last_msg_at')}")
        print(f"今日条数：{len(rows_for(c, now().strftime('%Y-%m-%d')))}，累计：{c.execute('SELECT count(*) FROM messages').fetchone()[0]}")
    elif cmd == "owner" and len(args) == 2:
        c = db()
        ids = {r[0] for r in c.execute("SELECT from_userid FROM messages") if r[0]}
        hit = [i for i in ids if i.startswith(args[1]) or name_of(c, i) == args[1]]
        if len(hit) != 1:
            sys.exit(f"匹配到 {len(hit)} 个，请先让主人给机器人发一条消息，再填名字或 ID 前几位")
        c.execute("INSERT OR REPLACE INTO config VALUES('owner_userid',?)", (hit[0],))
        c.commit()
        print(f"转发提醒将发给：{name_of(c, hit[0])}")
    elif cmd == "console":
        port = CONFIG.get("console_port", DEFAULT_CONSOLE_PORT)
        if len(args) >= 2 and args[1] == "reset-login":      # 手机丢了：清掉验证器绑定，回到本机管理台重新绑定
            settings.totp_clear()
            settings.rotate_console_token()
            print("已清除验证器绑定。重启服务后，远程登录全部失效；请在本机管理台「设置 → 系统 → 远程登录」重新绑定。")
        print(f"http://127.0.0.1:{port}/    （本机打开不用登录；其他电脑用验证器动态码登录，"
              f"{'已绑定验证器' if settings.totp_bound() else '还没绑定验证器，远程暂时不能登录'}）")
    elif cmd == "name" and len(args) == 3:
        c = db()
        # 允许只填"未知(xxxxxx…)"里显示的前几位
        ids = {r[0] for r in c.execute("SELECT from_userid FROM messages UNION SELECT chatid FROM messages") if r[0]}
        hit = [i for i in ids if i.startswith(args[1])]
        if len(hit) != 1:
            sys.exit(f"匹配到 {len(hit)} 个 ID，请多填几位")
        c.execute("INSERT OR REPLACE INTO names VALUES(?,?)", (hit[0], args[2]))
        c.commit()
        for d in {r[0][:10] for r in c.execute("SELECT received_at FROM messages")}:
            write_day_md(c, d)
        print("已更新")
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
