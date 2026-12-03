"""管理台的会话回复、已读状态、导出与运行工具。"""
import asyncio, csv, io, json, os, re, shutil, time, uuid
from contextlib import closing
from pathlib import Path

import settings

SCHEMA = """
CREATE TABLE IF NOT EXISTS console_reads(kind TEXT, target TEXT, last_rowid INTEGER NOT NULL,
  PRIMARY KEY(kind,target));
CREATE TABLE IF NOT EXISTS console_drafts(id TEXT PRIMARY KEY, kind TEXT, target TEXT, text TEXT,
  instruction TEXT, created REAL, status TEXT);
CREATE TABLE IF NOT EXISTS console_sends(id TEXT PRIMARY KEY, kind TEXT, target TEXT, text TEXT,
  draft_id TEXT, created REAL, status TEXT, error TEXT);
"""


def initialize(app):
    with closing(app.db()) as c:
        c.executescript(SCHEMA)
        c.execute("UPDATE console_sends SET status='unknown', error='服务重启，发送结果待确认' WHERE status='pending'")
        c.execute("UPDATE console_drafts SET status='unknown' WHERE status='sending'")
        c.commit()


def target_info(app, c, body):
    kind, target = body.get("kind"), body.get("target")
    if kind not in ("single", "group") or not isinstance(target, str) or not target or len(target) > 256:
        raise ValueError("请选择有效的成员或群会话")
    col = "from_userid" if kind == "single" else "chatid"
    if not c.execute(f"SELECT 1 FROM messages WHERE chattype=? AND {col}=? AND msgtype!='reply' LIMIT 1",
                     (kind, target)).fetchone():
        raise ValueError("这个会话尚未给机器人发过消息")
    return kind, target, app.name_of(c, target)



def validate_text(text):
    if not isinstance(text, str) or not text.strip():
        raise ValueError("发送内容不能为空")
    if len(text.encode("utf-8")) > 4096:
        raise ValueError("回复内容超过 4096 字节，请缩短后发送")


def send_reply(app, body):
    if body.get("confirm") is not True:
        raise ValueError("请先确认收件人和完整回复内容")
    rid = body.get("request_id", "")
    if not isinstance(rid, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{16,80}", rid):
        raise ValueError("缺少有效的发送标识，请重新打开确认框")
    draft_id = body.get("draft_id") or None
    with closing(app.db()) as c:
        c.execute("BEGIN IMMEDIATE")
        kind,target,name = target_info(app,c,body)
        existing = c.execute("SELECT kind,target,text,draft_id,status,error FROM console_sends WHERE id=?",(rid,)).fetchone()
        if existing:
            if (kind,target,draft_id) != (existing[0],existing[1],existing[3]) or (not draft_id and body.get("text") != existing[2]):
                raise ValueError("发送标识与内容不匹配")
            return {"ok":existing[4]=="sent","status":existing[4],"error":existing[5],"duplicate":True}
        if draft_id:
            row = c.execute("SELECT text,created,status FROM console_drafts WHERE id=? AND kind=? AND target=?",
                            (draft_id,kind,target)).fetchone()
            if not row or row[2] != "ready" or time.time()-row[1] > app.PENDING_TTL:
                raise ValueError("草稿已发送、过期或失效，请重新起草")
            text = row[0]
            c.execute("UPDATE console_drafts SET status='sending' WHERE id=?",(draft_id,))
        else:
            text = body.get("text")
        validate_text(text)
        c.execute("INSERT INTO console_sends VALUES(?,?,?,?,?,?,?,?)",(rid,kind,target,text,draft_id,time.time(),"pending","发送处理中，请勿重复发送"))
        c.commit()

    async def deliver():
        conn = app._conn
        if not conn:
            return {"errcode":-2,"errmsg":"机器人未连接，未发送"}
        return await conn.push(target,text,kind)

    status, error = "unknown", "发送结果未知，请先在企业微信确认，勿重复发送"
    try:
        if not app._loop or not app._loop.is_running():
            status,error = "failed","机器人服务未就绪，未发送"
        else:
            future = asyncio.run_coroutine_threadsafe(deliver(),app._loop)
            result = future.result(25)
            if result.get("errcode") == 0:
                status,error = "sent",""
            elif result.get("errcode") not in (None,-1):
                status,error = "failed",f"企业微信拒绝发送：{result.get('errmsg','未知错误')}（{result.get('errcode')}）"
    except Exception:
        # A missing acknowledgement must never trigger an automatic resend.
        pass
    with closing(app.db()) as c:
        if status == "sent":
            app.record_out(c,name,text,target,kind,rid)
        c.execute("UPDATE console_sends SET status=?,error=? WHERE id=?",(status,error,rid))
        if draft_id:
            c.execute("UPDATE console_drafts SET status=? WHERE id=?",("sent" if status=="sent" else "ready" if status=="failed" else "unknown",draft_id))
        c.commit()
    return {"ok":status=="sent","status":status,"error":error,"name":name}


def read_mark(app, body):
    with closing(app.db()) as c, c:
        kind,target,_ = target_info(app,c,body)
        upto = int(body.get("upto") or 0)
        col = "from_userid" if kind=="single" else "chatid"
        rowid = c.execute(f"SELECT MAX(rowid) FROM messages WHERE chattype=? AND {col}=? AND msgtype!='reply' AND rowid<=?",
                          (kind,target,upto)).fetchone()[0] or 0
        c.execute("INSERT INTO console_reads VALUES(?,?,?) ON CONFLICT(kind,target) DO UPDATE "
                  "SET last_rowid=MAX(last_rowid,excluded.last_rowid)",(kind,target,rowid))
    return {"ok":True,"upto":rowid}


def overview(app, c):
    unread = c.execute("SELECT COUNT(*) FROM messages m LEFT JOIN console_reads r ON r.kind=m.chattype AND "
                       "r.target=CASE WHEN m.chattype='single' THEN m.from_userid ELSE m.chatid END "
                       "WHERE m.msgtype!='reply' AND m.rowid>COALESCE(r.last_rowid,0)").fetchone()[0]
    today = app.now().strftime("%Y-%m-%d")
    result = {"unread":unread}
    if c.execute("SELECT 1 FROM sqlite_master WHERE name='tasks'").fetchone():
        result["tasks_today"] = dict(c.execute("SELECT status,COUNT(*) FROM tasks WHERE substr(finished_at,1,10)=? GROUP BY status",(today,)).fetchall())
    else:
        result["tasks_today"] = {}
    return result


def export_csv(app, kind=None, target=None):
    """Export all matching message text/metadata; attachments remain links, not a data backup."""
    with closing(app.db()) as c:
        if kind and kind != "replies":
            target_info(app,c,{"kind":kind,"target":target})
        out = io.StringIO(newline=""); writer = csv.writer(out)
        writer.writerow(["时间","会话类型","会话","发送人","方向","内容","附件路径"])
        for at,chat_type,chatid,uid,msgtype,content,media,raw in c.execute(
                "SELECT received_at,chattype,chatid,from_userid,msgtype,content,media_path,raw FROM messages ORDER BY received_at"):
            meta = json.loads(raw or "{}") if msgtype == "reply" else {}
            content = meta.get("reply_text", content)
            recipient = meta.get("recipient_id")
            row_kind = "replies" if msgtype=="reply" and not recipient else chat_type
            row_target = recipient or (uid if chat_type=="single" else chatid)
            if kind and (row_kind != kind or (kind != "replies" and target != row_target)):
                continue
            files = []
            for p in (media or "").split(";"):
                if p:
                    try: files.append(str(Path(p).resolve().relative_to(app.MEDIA.resolve())))
                    except ValueError: pass
            values = [at,"历史代回复" if row_kind=="replies" else "私聊" if row_kind=="single" else "群聊",
                      "机器人回复记录" if row_kind=="replies" else app.name_of(c,row_target),
                      "机器人" if msgtype=="reply" else app.name_of(c,uid),"发出" if msgtype=="reply" else "收到",content,";".join(files)]
            # Excel must treat user-supplied strings as text, not formulas.
            writer.writerow(["'"+str(v) if str(v).lstrip().startswith(("=","+","-","@")) else v for v in values])
    return out.getvalue().encode("utf-8-sig")


def redact(app, text):
    values = [settings.console_token()]
    for key in settings.SECRET_KEYS:
        value,_ = settings.secret(key,app.CONFIG)
        if value: values.append(value)
    for value in sorted(set(values),key=len,reverse=True):
        text = text.replace(value,"[已隐藏]")
    text = re.sub(r"(?i)(bearer\s+)[^\s\"']+",r"\1[已隐藏]",text)
    text = re.sub(r'''(?i)((?:[?&]|["']?)(?:token|api_key|secret|authorization)["']?\s*[:=]\s*["']?)[^\s,"'&}]+''',r"\1[已隐藏]",text)
    return text


def logs(app):
    path = app.HOME/"inbox.log"
    if not path.is_file(): return {"text":"尚无运行日志","truncated":False}
    with path.open("rb") as f:
        f.seek(0,2); size=f.tell(); f.seek(max(0,size-256_000)); data=f.read()
    lines=data.decode("utf-8",errors="replace").splitlines()
    if size>256_000: lines=lines[1:]
    return {"text":redact(app,"\n".join(lines[-500:])),"truncated":size>256_000 or len(lines)>500}


def check_command(body):
    cmd = body.get("command")
    if isinstance(cmd,str): cmd=[x.strip() for x in cmd.splitlines() if x.strip()]
    if not isinstance(cmd,list) or not cmd or not all(isinstance(x,str) for x in cmd):
        raise ValueError("请先填写命令，每行一个参数")
    executable = shutil.which(os.path.expanduser(cmd[0]))
    return {"ok":bool(executable),"executable":executable,"message":f"已找到可执行文件：{executable}" if executable else f"找不到命令：{cmd[0]}",
            "detail":"仅检查可执行文件是否存在；未运行任务，也未验证账号登录状态。"}


def reconnect(app):
    if not app._loop or not app._reconnect:
        raise ValueError("连接服务尚未就绪")
    app._loop.call_soon_threadsafe(app._reconnect.set)
    return {"ok":True,"message":"已请求重连，请稍后查看连接状态"}
