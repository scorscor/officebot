"""持续会话：主人的话接着发到主智能体的同一个会话里，它记得前面说过、做过的事；以及上一句还没处理完又来一句时怎么办。

- 每人一个会话（现在只有主人私聊用），记在 sessions 表里：会话在哪个节点、哪个目录、智能体那边的会话编号。
  节点跑完一轮把会话编号报上来，下一句话带着它去续接；续接不上（记录没了）节点会新开一个并告诉总机。
- 同一个会话一次只处理一句：节点领任务时，前一句还在跑的会话，后面的先不发（见 nodes.poll）。
- 上一句还在处理时又来一句：固定指令照常；大白话先让主智能体快速判断一次（不占用正在干活的会话），结论四选一：
  补充（停下上一句，合起来重做）、叫停、另一件事（另开一个一次性的同时处理）、拿不准（排在后面）。
  每种都回一句话并带一张改正用的卡片。
- 「新对话」重开会话；「另开 #编号」「补充 #编号」是卡片按钮替他发的改正指令。
只支持主智能体在节点上、用 codex 应用服务方式（逐字回传）运行的情况；其他情况照旧每句话新开一次。
"""
import json, re
from contextlib import closing

OWNER = "owner"
SCHEMA = """CREATE TABLE IF NOT EXISTS sessions(
  key TEXT PRIMARY KEY, node TEXT, dir TEXT, thread TEXT, gen INTEGER NOT NULL DEFAULT 0,
  turns INTEGER NOT NULL DEFAULT 0, started_at TEXT, last_at REAL, last_task INTEGER)"""

CMD_NEW = re.compile(r"^(新对话|新会话|开始新对话|重新开始对话|清空对话)$")
CMD_APART = re.compile(r"^另开\s*#?(\d+)$")
CMD_MERGE = re.compile(r"^补充\s*#?(\d+)$")
KEEP_GOING = "我没让你停，接着把刚才那件事做完"


def _db(app):
    c = app.db()
    c.execute(SCHEMA)
    return c


def _row(r) -> dict:
    return dict(zip(("key", "node", "dir", "thread", "gen", "turns", "started_at", "last_at", "last_task"), r))


def enabled(app) -> bool:
    return bool(app.CONFIG.get("agent", {}).get("session", True))


def key_for(app, requester: str | None, chat: str | None, target) -> str | None:
    """这句话该不该走持续会话：只有主人私聊、主智能体在节点上时才走。返回会话的名字，或 None（照旧新开一次）。"""
    return OWNER if enabled(app) and not requester and not chat and target and target[0] else None


def get(app, key: str) -> dict | None:
    with closing(_db(app)) as c:
        r = c.execute("SELECT * FROM sessions WHERE key=?", (key,)).fetchone()
    return _row(r) if r else None


def all_sessions(app) -> list[dict]:
    with closing(_db(app)) as c:
        return [_row(r) for r in c.execute("SELECT * FROM sessions ORDER BY key")]


def begin(app, key: str, node: str, d: str) -> dict:
    """开始这个会话的新一轮。主智能体换了地方就算新会话。返回 {key, gen, turn, since}：
    turn 是第几句（从 1 起），since 是上一句交出去的时间（第一句为 None）。"""
    now = app.now()
    with closing(_db(app)) as c, c:
        r = c.execute("SELECT * FROM sessions WHERE key=?", (key,)).fetchone()
        s = _row(r) if r else None
        if not s or s["node"] != node or s["dir"] != d:
            gen = (s["gen"] + 1) if s else 1
            c.execute("INSERT OR REPLACE INTO sessions(key,node,dir,thread,gen,turns,started_at,last_at) VALUES(?,?,?,?,?,?,?,?)",
                      (key, node, d, None, gen, 0, now.isoformat(), None))
            s = {"gen": gen, "turns": 0, "last_at": None}
        c.execute("UPDATE sessions SET turns=turns+1, last_at=? WHERE key=?", (now.timestamp(), key))
    return {"key": key, "gen": s["gen"], "turn": s["turns"] + 1, "since": s["last_at"] if s["turns"] else None}


def saved(app, key: str, gen, thread: str, tid: int) -> None:
    """节点跑完一轮报上来的会话编号。期间会话被重开过（gen 对不上）就不记。"""
    with closing(_db(app)) as c, c:
        c.execute("UPDATE sessions SET thread=?, last_task=? WHERE key=? AND gen=?", (str(thread), tid, key, gen))


def reset(app, key: str) -> bool:
    """重开会话：之前的上下文不再带入。返回之前有没有会话。"""
    with closing(_db(app)) as c, c:
        cur = c.execute("UPDATE sessions SET thread=NULL, turns=0, gen=gen+1, started_at=?, last_at=NULL WHERE key=?",
                        (app.now().isoformat(), key))
        return cur.rowcount > 0


def thread_for(app, key: str, gen) -> str | None:
    """节点来领这个会话的任务时，带上现在的会话编号（上一句刚报上来的）。"""
    s = get(app, key)
    return s["thread"] if s and s["gen"] == gen else None


def busy(app, key: str) -> dict | None:
    """这个会话里还没处理完的那一句（正在跑的优先，其次是排着的），没有返回 None。"""
    ag = app._agents
    with closing(_db(app)) as c:
        if not c.execute("SELECT 1 FROM sqlite_master WHERE name='tasks'").fetchone():
            return None
        r = c.execute("SELECT id FROM tasks WHERE status IN ('queued','running') AND json_extract(message_input,'$.session.key')=? "
                      "ORDER BY status='running' DESC, id LIMIT 1", (key,)).fetchone()
    return ag.get(r[0]) if r else None


def _meta(t: dict) -> dict:
    return json.loads(t.get("message_input") or "{}")


def _inputs(meta: dict) -> dict:
    return {k: meta[k] for k in ("files", "context", "recent") if meta.get(k)}


async def halt(app, tid: int, text: str) -> None:
    """悄悄停下一句正在处理的话：不当成出错汇报，那条「处理中」的提示换成 text。"""
    ag = app._agents
    t = ag.get(tid)
    if not t or t["status"] not in ("queued", "running"):
        return
    ag._update(tid, message_input=json.dumps({**_meta(t), "quiet": text}, ensure_ascii=False))
    ag.stop(tid)
    if ag.get(tid)["status"] != "running":      # 还没开始的直接取消了，不会再有人来收尾
        await app.end_thinking(tid, text)


def merged_text(text: str, earlier: str) -> str:
    return (f"{text}\n\n（说明：这句话是在你处理他上一句「{earlier[:300]}」的过程中发来的，是对那一句的补充或纠正；"
            f"上一句的处理已经被打断。请把两句合起来理解，按最新的意思处理。）")


# ---------- 上一句还没处理完，又来一句 ----------
def judge_prompt(app, busy_task: dict, text: str) -> str:
    said = _meta(busy_task).get("said") or ""
    steps = app._steps.get(busy_task["id"]) or []
    did = "\n".join(f"- {app.STEP_PLAIN.get(s.get('k'), s.get('k'))}{('：' + s['t'][:120]) if s.get('t') else ''}" for s in steps[-8:]) \
        or ("- （还在排队，没开始）" if busy_task["status"] == "queued" else "- （刚开始，还没有动作）")
    with closing(app.db()) as c:
        owner_name = app.owner_name(c)
        talk = app.recent_dialog(c, 6)
    past = "\n".join(f"- {'他' if role == 'owner' else '机器人'}：{t[:200]}" for role, t in talk) or "- （没有）"
    return f"""你是{owner_name}的主智能体。他上一句话还在处理中，现在又发来一句。请只判断新这一句和正在处理的那件事是什么关系，
**只输出一个 JSON 对象**，不要输出任何别的文字，不要动手做任何事，不要回答他的问题。

四选一：
{{"action":"merge"}}   新这一句是对正在处理的事的补充、纠正、改要求（比如「要 2026 版的」「不对，是另一个文件」）
{{"action":"stop"}}    他明确要停下正在处理的事（「别做了」「停」「算了」「取消」）。只是「等等」「我想想」这类含糊的话不算
{{"action":"new"}}     是另一件不相关的事，可以和正在处理的事同时进行
{{"action":"unsure"}}  拿不准

叫停要慎重：没有明确说不做了，就不要选 stop。

## 正在处理的那一句（任务 #{busy_task['id']}）
{said[:1500]}

## 它做到哪了
{did}

## 最近的对话（从旧到新）
{past}

## 他新发来的这一句
{text[:3000]}
"""


async def followup(app, busy_task: dict, text: str, tell, quote, inputs, requester, req_id, chat, held=None) -> bool:
    """会话里上一句还没处理完时又来一句：先让主智能体判断关系（一次性的短调用，不占用会话）。"""
    import router, nodes
    ag, node, d = app._agents, busy_task["node"], busy_task["dir"]
    online = any(n["id"] == node and n["online"] for n in nodes.list_nodes(app)[0])
    if not online:                              # 节点不在线：判断不了，直接排在后面
        tid, _, name = router.start(app, text, quote, inputs, requester, chat, meta={"raw": text})
        await tell(f"⏳ 主智能体所在的节点「{name}」现在离线，这句话排在上一句（#{busy_task['id']}）后面（任务 #{tid}），它上线后处理。")
        return True
    try:
        tid = ag.submit(judge_prompt(app, busy_task, text), source="route", target=(node, d), inputs=inputs, requester=requester)
    except ValueError as e:
        await tell(f"❌ 主智能体无法处理：{e}")
        return True
    ag._update(tid, message_input=json.dumps({**_meta(ag.get(tid)), "judge": {"busy": busy_task["id"], "text": text, "quote": quote}},
                                             ensure_ascii=False))
    if not app.adopt_thinking(held, tid, f"{app.LATER}（任务 #{tid}）") and not app.start_thinking(
            tid, req_id, requester, chat=chat, stages=app.STAGES_JUDGE, bye=f"{app.LATER}（任务 #{tid}）"):
        await tell("🧭 收到，主智能体正在判断这句和上一句是什么关系…")
    return True


async def _carry(app, old: int, new: int, head: str, tell) -> None:
    """判断完了：他那句话下面的「处理中」接着显示新任务的进度；显示不了就另发一句。"""
    if app.move_thinking(old, new, head, stages=app.STAGES_JUDGE, bye=f"{app.LATER}（任务 #{new}，回「停止 #{new}」可以中止）"):
        st = app._thinking.get(new)
        if st:
            st["show"] = "answer"               # 它直接回答时照常边写边显示
    else:
        await tell(head)


async def judged(app, t: dict, meta: dict) -> None:
    """主智能体判断完新这句和上一句的关系，照着办。判断失败按拿不准处理。"""
    import router
    ag, tell = app._agents, app.notify_owner
    j, tid = meta["judge"], t["id"]
    kid, text, quote, inputs, who = j["busy"], j["text"], j.get("quote"), _inputs(meta), t.get("requester")
    d = router.parse_decision(t["result"] or "") if t["status"] == "done" else None
    act = d.get("action") if d and d.get("action") in ("merge", "stop", "new", "unsure") else "unsure"
    kt = ag.get(kid)
    if t["status"] == "stopped":                # 这句话自己被叫停了
        await app.end_thinking(tid, "已停止")
        return
    if not kt or kt["status"] not in ("queued", "running"):
        act = "idle"                            # 判断期间上一句已经处理完了：照常接着处理这句
    earlier = _meta(kt).get("said") or "" if kt else ""
    try:
        if act == "stop":
            await halt(app, kid, "⏹ 已按你后面那句话停下")
            head = f"⏹ 已停止上一句（任务 #{kid}）"
            if not await app.end_thinking(tid, head):
                await tell(head)
            await app.send_card(who, "停对了吗", [("我没让停，继续", KEEP_GOING)], desc="停对了就不用管")
            return
        if act == "merge":
            await halt(app, kid, "🔀 被你后面那句补充打断，合起来重新处理")
            new, _, _ = router.start(app, merged_text(text, earlier), quote, inputs, who, None,
                                     meta={"raw": text, "merged_from": kid, "earlier": earlier})
            await _carry(app, tid, new, f"🔀 当作对上一句的补充，合起来重新处理（任务 #{new}）。不是补充就回「另开 #{new}」", tell)
        elif act == "new":
            new, _, _ = router.start(app, text, quote, inputs, who, None, plain=True, meta={"raw": text, "beside": kid})
            await _carry(app, tid, new, f"🆕 当作另一件事同时处理（任务 #{new}），上一句（#{kid}）继续。其实是补充就回「补充 #{new}」", tell)
        elif act == "unsure":
            new, _, _ = router.start(app, text, quote, inputs, who, None, meta={"raw": text})
            await _carry(app, tid, new, f"⏳ 这句排在上一句（#{kid}）后面处理（任务 #{new}）。不想等就回「另开 #{new}」", tell)
        else:
            new, _, _ = router.start(app, text, quote, inputs, who, None, meta={"raw": text})
            await _carry(app, tid, new, "🧭 上一句已经处理完，接着处理这句", tell)
    except ValueError as e:
        if not await app.end_thinking(tid, f"❌ 主智能体无法处理：{e}"):
            await tell(f"❌ 主智能体无法处理：{e}")


# ---------- 固定指令 ----------
async def handle(app, text: str, tell, requester: str | None = None) -> bool:
    """新对话 / 另开 #编号 / 补充 #编号。认出来就处理并返回 True。现在只有主人的私聊有持续会话，别人发的不认。"""
    import router
    t = (text or "").strip()
    if requester or not app._agents:
        return False
    ag = app._agents
    if CMD_NEW.match(t):
        if not enabled(app) or not key_for(app, None, None, router.main_target(app)):
            await tell("现在没有持续会话（管理台里关掉了，或主智能体不在节点上）：每句话本来就是重新开始的。")
        else:
            reset(app, OWNER)
            await tell("🆕 已开始新对话：之前聊的内容不再带入（任务记录、记忆库都还在）。")
        return True
    m = CMD_APART.match(t) or CMD_MERGE.match(t)
    if not m:
        return False
    apart, tid = bool(CMD_APART.match(t)), int(m.group(1))
    task = ag.get(tid)
    meta = _meta(task) if task else {}
    raw = meta.get("raw")
    if not task or task["source"] != "route" or not raw or (not apart and not meta.get("beside")):
        await tell(f"#{tid} 不是一句可以{'另开' if apart else '并入上一句'}的话（可能已经处理完了）。直接把要求再说一遍就行。")
        return True
    if task["status"] not in ("queued", "running"):
        await tell(f"#{tid} 已经处理完了，改不了了。还要调整的话直接说。")
        return True
    quote, inputs = None, _inputs(meta)
    try:
        if apart:
            await halt(app, tid, "↪️ 改为另开处理")
            new, _, _ = router.start(app, raw, quote, inputs, None, None, plain=True, meta={"raw": raw})
            msg = f"↪️ 这句已另开处理（任务 #{new}）"
            if meta.get("merged_from"):         # 之前把它当补充、打断了上一句：让上一句接着做完
                again, _, _ = router.start(app, f"刚才打断错了：我后面那句不是补充，已经另外处理。请接着把之前这件事做完：{meta.get('earlier') or ''}",
                                           None, None, None, None)
                msg += f"；被打断的上一句重新接着做（任务 #{again}）"
        else:
            kid = meta["beside"]
            kt = ag.get(kid)
            alive = bool(kt) and kt["status"] in ("queued", "running")
            await halt(app, tid, "🔀 改为并入上一句")
            if alive:
                await halt(app, kid, "🔀 被你后面那句补充打断，合起来重新处理")
            earlier = _meta(kt).get("said") or "" if kt else ""
            new, _, _ = router.start(app, merged_text(raw, earlier) if alive else raw, quote, inputs, None, None,
                                     meta={"raw": raw, **({"merged_from": kid, "earlier": earlier} if alive else {})})
            msg = f"🔀 已并入上一句，合起来重新处理（任务 #{new}）" if alive else f"上一句已经处理完了，这句接着在同一个对话里处理（任务 #{new}）"
        await tell(msg)
    except ValueError as e:
        await tell(f"❌ 主智能体无法处理：{e}")
    return True
