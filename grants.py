"""常设授权：主人说「以后某某的某类事直接办，不用问我」，记成一条授权；那位同事再提这类事，主智能体对照授权直接派任务。

- 只有主人（和管理员）的话能产生授权，而且要主人回「确认授权 #编号」（或点卡片上的「生效」）才生效。
- 授权写明：给谁、什么事、交给哪台电脑的哪个目录做。主智能体只判断「这次的事在不在范围内」，不能改范围、不能换地方。
- 随时能撤：企业微信里说「撤销授权 #编号」或让主智能体撤，管理台「成员与权限」里也能删。
"""
import re
from contextlib import closing

PENDING_HOURS = 24          # 待确认的授权这么久没确认就作废
SCOPE_MAX = 300

SCHEMA = """CREATE TABLE IF NOT EXISTS grants(
  id INTEGER PRIMARY KEY, userid TEXT NOT NULL, name TEXT, scope TEXT NOT NULL, target TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending', created_at TEXT, created_by TEXT, confirmed_at TEXT,
  uses INTEGER NOT NULL DEFAULT 0, last_task INTEGER, last_used TEXT)"""

CMD_CONFIRM = re.compile(r"^(确认授权|授权生效|生效)\s*#?(\d+)$")
CMD_REVOKE = re.compile(r"^(撤销授权|取消授权|删除授权|不要)\s*#?(\d+)$")
CMD_LIST = re.compile(r"^(授权列表|常设授权|授权)$")


def _db(app):
    c = app.db()
    c.execute(SCHEMA)
    return c


def _row(r) -> dict:
    keys = ("id", "userid", "name", "scope", "target", "status", "created_at", "created_by", "confirmed_at",
            "uses", "last_task", "last_used")
    return dict(zip(keys, r))


def _expired(app, g: dict) -> bool:
    from datetime import datetime
    try:
        return g["status"] == "pending" and (app.now() - datetime.fromisoformat(g["created_at"])).total_seconds() > PENDING_HOURS * 3600
    except (TypeError, ValueError):
        return False


def get(app, gid: int) -> dict | None:
    with closing(_db(app)) as c:
        r = c.execute("SELECT * FROM grants WHERE id=?", (int(gid),)).fetchone()
    return _row(r) if r else None


def all_grants(app, include_revoked: bool = False) -> list[dict]:
    with closing(_db(app)) as c:
        rows = [_row(r) for r in c.execute("SELECT * FROM grants ORDER BY id DESC")]
    return [g for g in rows if (include_revoked or g["status"] != "revoked") and not _expired(app, g)]


def active_for(app, userid: str) -> list[dict]:
    with closing(_db(app)) as c:
        return [_row(r) for r in c.execute("SELECT * FROM grants WHERE userid=? AND status='active' ORDER BY id", (userid,))]


def valid(app, gid, userid: str | None) -> dict | None:
    """这条授权现在能不能给这个人用。"""
    try:
        g = get(app, int(gid))
    except (TypeError, ValueError):
        return None
    return g if g and g["status"] == "active" and g["userid"] == userid else None


def check_target(app, target: str) -> str:
    """授权里写的地方现在认不认得；认不得抛 ValueError。"""
    import nodes
    target = (target or "").strip()
    if not target:
        raise ValueError("没说交给哪里做")
    alias = target.split("/", 1)[1] if target.startswith("本机/") else target
    if nodes.resolve(app, alias):
        return target
    if app._agents:
        app._agents.resolve_dir(alias)             # 本机目录：认不得会抛 ValueError
        return target
    raise ValueError(f"不认识「{target}」这个地方")


def propose(app, userid: str, name: str, scope: str, target: str, by: str | None) -> int:
    """主智能体听出主人要授权：先记成待确认。"""
    scope = re.sub(r"\s+", " ", (scope or "").strip())[:SCOPE_MAX]
    if not scope:
        raise ValueError("没说清授权办什么事")
    target = check_target(app, target)
    with closing(_db(app)) as c, c:
        cur = c.execute("INSERT INTO grants(userid,name,scope,target,status,created_at,created_by) VALUES(?,?,?,?,?,?,?)",
                        (userid, name, scope, target, "pending", app.now().isoformat(), by or ""))
        return cur.lastrowid


def confirm(app, gid: int) -> dict:
    g = get(app, gid)
    if not g or g["status"] == "revoked" or _expired(app, g):
        raise ValueError(f"没有待确认的授权 #{gid}（可能已过期，请重新说一遍）")
    if g["status"] != "active":
        with closing(_db(app)) as c, c:
            c.execute("UPDATE grants SET status='active', confirmed_at=? WHERE id=?", (app.now().isoformat(), int(gid)))
        g["status"] = "active"
    return g


def revoke(app, gid: int) -> dict:
    g = get(app, gid)
    if not g or g["status"] == "revoked":
        raise ValueError(f"没有授权 #{gid}")
    with closing(_db(app)) as c, c:
        c.execute("UPDATE grants SET status='revoked' WHERE id=?", (int(gid),))
    return g


def used(app, gid: int, tid: int) -> None:
    with closing(_db(app)) as c, c:
        c.execute("UPDATE grants SET uses=uses+1, last_task=?, last_used=? WHERE id=?", (tid, app.now().isoformat(), int(gid)))


def describe(g: dict) -> str:
    return f"授权 #{g['id']}：**{g['name']}** 提到「{g['scope']}」时直接办，交给 {g['target']}"


def owner_section(app) -> str:
    """主智能体判断主人的话时看到的：已生效的授权（他说「取消某某的授权」时要用编号）。"""
    items = [g for g in all_grants(app) if g["status"] == "active"]
    if not items:
        return ""
    return "## 已生效的常设授权\n" + "\n".join(
        f"- #{g['id']}：{g['name']}｜{g['scope']}｜交给 {g['target']}" for g in items) + "\n"


def colleague_section(app, userid: str, name: str, owner_name: str) -> str:
    """同事来消息时给主智能体看的：主人给他的授权，以及怎么用。没有授权返回空。"""
    items = active_for(app, userid)
    if not items:
        return ""
    lines = "\n".join(f"- 授权 #{g['id']}：{g['scope']}（交给 {g['target']}）" for g in items)
    return f"""
## {owner_name}给「{name}」的常设授权（{owner_name}本人确认过）
{lines}
如果{name}这次要办的事**明确落在**上面某条授权范围内，就选这个做法（只输出这个 JSON）：
{{"action":"task","grant":<授权编号>,"prompt":"<交给智能体的完整任务描述：要做什么、做完要汇报什么>"}}
- 系统会直接交给授权里写的地方去做，结果发给{name}，{owner_name}会收到通知。你不用、也不能指定别的地方。
- 只是沾边、要做的比授权多、或者你拿不准算不算在范围内：不要选这个，照常选别的做法。
"""


async def handle(app, text: str, tell, requester: str | None = None) -> bool:
    """主人（或管理员）的固定指令：确认授权 #编号 / 撤销授权 #编号 / 授权列表。认出来就处理并返回 True。"""
    t = (text or "").strip()
    m = CMD_CONFIRM.match(t)
    if m:
        try:
            g = confirm(app, int(m.group(2)))
            await tell(f"✅ 已生效：{describe(g)}。\n以后 {g['name']} 再提这类事，我直接派任务，结果发给他，同时通知你；"
                       f"不想要了回「撤销授权 #{g['id']}」。")
        except ValueError as e:
            await tell(f"❌ {e}")
        return True
    m = CMD_REVOKE.match(t)
    if m:
        gid = int(m.group(2))
        g = get(app, gid)
        if m.group(1) == "不要" and not (g and g["status"] == "pending"):
            return False                            # 「不要 #3」只用来拒绝待确认的授权，别的情况不当指令
        try:
            g = revoke(app, gid)
            await tell(("已作废" if g["status"] == "pending" else "已撤销") + f"：{describe(g)}")
        except ValueError as e:
            await tell(f"❌ {e}")
        return True
    if CMD_LIST.match(t):
        items = all_grants(app)
        if not items:
            await tell("还没有常设授权。想让某位同事的某类事以后直接办，直接跟我说，比如「以后张三要部署官网，直接给他部署，不用问我」。")
        else:
            await tell("常设授权：\n" + "\n".join(
                f"- {describe(g)}" + ("（待你确认）" if g["status"] == "pending" else f"，用过 {g['uses']} 次")
                for g in items) + "\n撤销：回「撤销授权 #编号」")
        return True
    return False
