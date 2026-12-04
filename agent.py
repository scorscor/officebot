"""智能体任务执行：在企业微信 / 管理台下指令，让本机的 Codex（或其他命令行智能体）干活。

- 任务排队执行，同时运行数可配；任务和输出存数据库，服务重启后可查
- 工作目录只能在管理台配置的白名单里选；沙盒级别只能在管理台改，企业微信里改不了
- 企业微信发起的任务：10 分钟内用流式消息原地刷新进度，超时后改为完成时另行推送
"""
import asyncio, json, os, re, shutil, sqlite3, time
from datetime import datetime
from pathlib import Path

import message_input
import nodes
import outputs
import grants
import router
import sysenv

DEFAULT_COMMAND = ["codex", "exec", "--skip-git-repo-check", "--sandbox", "{sandbox}", "--cd", "{dir}", "-"]
SANDBOXES = ("read-only", "workspace-write", "danger-full-access")
OUTPUT_CAP = 200_000          # 每个任务最多存这么多字符的日志
STREAM_WINDOW = 9 * 60 + 30   # 企业微信流式消息 10 分钟上限，留点余量
STREAM_EVERY = 5              # 流式刷新间隔（秒）

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks(
  id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT, started_at TEXT, finished_at TEXT,
  status TEXT, dir TEXT, prompt TEXT, source TEXT, parent_id INTEGER,
  exit_code INTEGER, result TEXT, log TEXT);
"""
STATUS_LABEL = {"queued": "排队中", "running": "运行中", "done": "完成", "failed": "失败",
                "stopped": "已停止", "interrupted": "中断（服务重启）", "timeout": "超时"}


# 每张任务单前面都加的说明。干活的智能体只有一个出口：把文字结果交回总机，由总机用机器人发出去。
TASK_RULES = """【执行须知】你是通过企业微信服务接到这项任务的。你只负责把事情做完，把结果用文字写出来交回即可，总机会把结果转给发起人。
- 可以调用企业微信的接口查资料、办事：微盘、文档、表格、智能表格、日程、会议、待办、邮件、通讯录都行。电脑上装了
  wecom-cli 的（运行 `wecom-cli --help` 看有没有），用它以主人本人的身份调用，具体用法见公共记忆库「企业微信接口（wecom-cli）」。
- 但不要自己往企业微信发聊天消息：不要用 wecom-cli 的 message 发消息，也不要操作这台电脑上的企业微信客户端
  （不要用模拟点击、辅助功能、截图去操作它）。要发给谁，按下面「代发给」的格式写，由总机发。
  也不要去读、去改这个服务自己的代码、数据库和令牌。
- 任务里如果要求做完后「通知某人」「发给某人」：把要发给他的话写好，放在结果的最后，严格按下面的格式（每个人一段）：
  【代发给 他的名字】
  要发给他的原话，以主人本人的口吻写，不要带「主人」这类称呼
  【代发结束】
  总机看到这一段会替你发给他。发没发出去由总机告诉主人，
  你并不知道结果，所以不要写「已通知」「已交总机转发」「等待送达回执」这类话。事情没做成就不要写这一段。
- 要把文件交给发起人（图片、文档、表格、压缩包、音频、视频……什么类型都可以）：在结果里单独写一行
  【附件 文件的完整路径】
  每个文件一行，最多 20 个，单个不超过 20MB。总机会把它发给发起人：图片、mp4 视频、amr 语音在聊天里直接显示和播放，
  其余的作为文件发过去。新生成的文件请存在这次任务的工作目录里。
  发没发出去由总机告诉对方，你并不知道结果，所以不要写「已发送」「请查收」这类话。
- 你听不了声音：不要把音频（或视频里的声音）直接读给自己，那样任务会直接失败。要检查音频，用 ffprobe、ffmpeg 等工具看时长、
  音量、节拍这类数据；要看视频画面，先截几帧成图片再看。也不要把大文件的原始内容（base64、二进制）打印出来。
- 要发起人在几个明确的选项里拿主意才能往下做时：先把不用等他的部分做完，然后在结果的最后写
  【请选择 一句话说明要他选什么】
  第一个选项
  第二个选项
  【选择结束】
  每行一个选项，最多 6 个，每个尽量不超过 10 个字（各选项的利弊写在正文里）。总机会给他发一张带按钮的卡片；
  他点了哪个、或者没点而是自己打字说了别的想法，都会作为这个任务的「继续」交回给你。不需要他选的时候不要写这一段。

"""


READONLY_RULES = """【只读任务】发起这项任务的人只有查看权限。你可以查看文件、运行只读的命令，把看到的情况写出来；
不许新建、修改、删除、移动任何文件或目录，不许运行会改变这台电脑状态的命令（安装、提交、推送、部署、改配置、重启服务等）。
任务要求里如果包含这些操作，不要做，在结果里说明「发起人没有修改权限，这一步需要主人或管理员来下达」。

"""


CRED_RULE = """【账号密码】结果是发给主人以外的人的。不管是在历史会话记录、文件还是别处看到的，结果里都不要写出任何账号、用户名、
密码、密钥、令牌、验证码的具体内容。可以说「这里需要用到某某系统的账号密码」，但具体内容写成「（已隐去，请找主人本人要）」。
另外，不要用 wecom-cli 等企业微信接口去查主人的微盘、文档、日程、邮件、通讯录：那是以主人本人身份看到的内容，发起人没有这个权限。

"""


HISTORY_HINT = """【先想一下要不要翻以前的记录】开始前判断一下：这件事在这台电脑上以前是不是做过、聊过？如果像是接着以前的工作
（提到某个项目、某次改动、「上次」「之前」「继续」），先看看你自己在这台电脑上保存的历史会话记录里有没有相关内容，再动手，免得重复劳动或和之前的结论矛盾。
和以前无关的新问题就不用翻。翻到的内容可能已经过时，要以现在的实际情况为准；用到了以前的记录，在结果里提一句依据的是哪次。

"""


CHOICE_BLOCK = re.compile(r"【请选择[ \t]*([^】\n]{0,60})】[ \t]*\n(.*?)\n?[ \t]*【选择结束】", re.S)
NOTIFY_BLOCK = re.compile(r"【代发给\s*([^】\n]{1,30})】[ \t]*\n(.*?)\n?[ \t]*【代发结束】", re.S)


def for_agent(prompt: str, source: str, context="", readonly: bool = False, cred: bool | None = None) -> str:
    """真正交给智能体的内容。主智能体的判断任务有自己的完整提示，不加这段。
    翻历史会话的提示所有任务都有；readonly = 只许查看；cred = 结果里不许出现账号密码（发起人不是主人或管理员时）。
    cred 不传时跟着 readonly 走。别人在群里发起的任务不是只读的，但账号密码这条照旧。"""
    cred = readonly if cred is None else cred
    prompt = prompt if source in router.SOURCES else (TASK_RULES + (READONLY_RULES if readonly else "") + (CRED_RULE if cred else "")
                                                      + HISTORY_HINT + prompt)
    return message_input.append_context(prompt, context)


def defaults(cfg: dict) -> dict:
    return {
        "enabled": cfg.get("enabled", False),
        "trigger": cfg.get("trigger", "codex"),
        "command": cfg.get("command") or DEFAULT_COMMAND,
        "dirs": cfg.get("dirs", []),
        "default_dir": cfg.get("default_dir", ""),
        "sandbox": cfg.get("sandbox", "workspace-write"),
        "auto_propose": cfg.get("auto_propose", True),   # 同事来消息时，让主智能体先给主人出处理方案
        "main": cfg.get("main", ""),                     # 主智能体：空 = 不用；"local" = 本机；否则是节点名
        "group_reply": cfg.get("group_reply", True),     # 群里被 @ 时，主智能体直接回复（不看发的人是谁）
        "admin_users": cfg.get("admin_users", []),       # 管理员：和主人一样的权利
        "stream": cfg.get("stream", True),               # 主智能体的回答边生成边显示（节点上的智能体支持时）
        "progress": cfg.get("progress", True),           # 主智能体直接回复同事时，对方等待期间显示处理到哪了
        "group_command": cfg.get("group_command", True),   # 主人、管理员在群里 @ 机器人：和私聊一样按指令处理，结果发回群里
        "cards": cfg.get("cards", True),                 # 需要对方做选择时发带按钮的卡片（打字照样可以）
        "private_direct": cfg.get("private_direct", False),   # 普通成员私聊时：True = 主智能体直接回答，False = 先给主人出方案
        "allowed_users": cfg.get("allowed_users", []),   # 主人之外还允许谁指挥；空 = 只听主人
        "confirm_send": cfg.get("confirm_send", False),  # 替你发给同事的话（代你回复、做完通知）：True = 先存草稿等你回「发」，False = 直接发
        "commander_readonly": cfg.get("commander_readonly", False),  # 指挥者私聊发起的任务只许查看（附件也不直接给他）；默认可以改文件
        "group_task": cfg.get("group_task", True),       # 别人在群里 @ 机器人时也能派任务，结果和文件发回群里
        "node_alert": cfg.get("node_alert", True),       # 节点掉线 5 分钟提醒主人，恢复时再说一声
        "max_concurrent": cfg.get("max_concurrent", 5),  # 本机和每个节点各自最多同时跑几个任务
        "timeout_minutes": cfg.get("timeout_minutes", 60),
    }


def within(path: str, roots: list[str]) -> bool:
    p = Path(path).expanduser().resolve()
    for r in roots:
        rr = Path(r).expanduser().resolve()
        if p == rr or rr in p.parents:
            return True
    return False


def ensure_schema(c) -> None:
    c.executescript(SCHEMA)
    columns = {r[1] for r in c.execute("PRAGMA table_info(tasks)")}
    if "requester" not in columns:
        c.execute("ALTER TABLE tasks ADD COLUMN requester TEXT")  # 发起人 userid；空 = 主人 / 管理台
        c.commit()
    if "message_input" not in columns:
        c.execute("ALTER TABLE tasks ADD COLUMN message_input TEXT")
    if "outputs" not in columns:
        c.execute("ALTER TABLE tasks ADD COLUMN outputs TEXT")    # 结果里带的附件：[{name, path, error, sent}]
    nodes.ensure_schema(c)


class Agents:
    def __init__(self, app):
        self.app = app
        self.procs: dict[int, asyncio.subprocess.Process] = {}
        self.stop_requested: set[int] = set()
        self.queue: asyncio.Queue[int] = asyncio.Queue()
        self.streams: dict[int, str] = {}   # task_id → 发起消息的 req_id
        self._drafted: dict[int, list] = {}  # task_id → 结果里存成草稿的代发通知 [(userid, 名字)]，汇报后各发一张确认卡片
        self.wake = asyncio.Event()
        self._started = False
        self._seen_online: set[str] = set()   # 本次启动后见过在线的节点（启动前就离线的不提醒，免得老节点天天报）
        self._alerted: set[str] = set()       # 已经报过掉线、还没恢复的节点

    # ---------- 配置 ----------
    @property
    def cfg(self) -> dict:
        return defaults(self.app.CONFIG.get("agent", {}))

    def resolve_dir(self, alias: str | None) -> str:
        cfg = self.cfg
        if not cfg["dirs"]:
            raise ValueError("还没有配置允许的工作目录（管理台 → 设置 → 智能体）")
        if not alias:
            d = cfg["default_dir"] or cfg["dirs"][0]
        else:
            hits = [d for d in cfg["dirs"] if Path(d).name == alias or d == alias]
            if len(hits) != 1:
                names = "、".join(Path(d).name for d in cfg["dirs"])
                raise ValueError(f"没有叫「{alias}」的工作目录。可选：{names}")
            d = hits[0]
        if not within(d, cfg["dirs"]) or not Path(d).expanduser().is_dir():
            raise ValueError(f"工作目录不可用：{d}")
        return str(Path(d).expanduser().resolve())

    # ---------- 生命周期 ----------
    def start(self) -> None:
        """服务启动时调用一次：上次没跑完的标记为中断，排队的重新入队。"""
        if self._started:
            return
        self._started = True
        nodes.seed_commands(self.app)               # 默认指令（/pic 等）放进指令表，只放一次
        c = self.app.db()
        ensure_schema(c)
        now = self.app.now().isoformat()
        # 只处理总机本机的任务；节点上的任务不受总机重启影响，节点会继续跑完并上报
        interrupted = [r[0] for r in c.execute("SELECT id FROM tasks WHERE status='running' AND node IS NULL")]
        c.execute("UPDATE tasks SET status='interrupted', finished_at=? WHERE status='running' AND node IS NULL", (now,))
        c.commit()
        for (tid,) in c.execute("SELECT id FROM tasks WHERE status='queued' AND node IS NULL ORDER BY id"):
            self.queue.put_nowait(tid)
        c.close()
        if interrupted:
            ids = "、".join(f"#{i}" for i in interrupted)
            asyncio.create_task(self.app.notify_owner(f"⚠️ 服务重启，运行中的任务 {ids} 被中断。需要的话回「继续 #编号：…」重新开始"))
        asyncio.create_task(self._dispatcher())
        asyncio.create_task(self._sweeper())

    async def _sweeper(self) -> None:
        """节点失联太久时，把它名下运行中的任务标记为中断并通知。"""
        while True:
            await asyncio.sleep(30)
            try:
                for tid in nodes.sweep(self.app):
                    t = self.get(tid)
                    await self.app.notify_owner(f"⚠️ 节点「{nodes.node_name(self.app, t['node'])}」失联，任务 #{tid} 标记为中断")
                await self._watch_nodes()
            except Exception as e:
                self.app.log(f"节点巡检出错：{e!r}")

    NODE_ALERT_AFTER = 300                  # 节点掉线这么久（秒）才提醒，短暂断网、重启不打扰

    async def _watch_nodes(self) -> None:
        """节点掉线 5 分钟提醒主人一次，恢复时再说一声。管理台「设置 → 智能体」里可以关（agent.node_alert）。"""
        if self.app.CONFIG.get("agent", {}).get("node_alert", True) is False:
            return
        main = (self.app.CONFIG.get("agent", {}).get("main") or "").split("/")[0]
        for n in nodes.list_nodes(self.app)[0]:
            nid, name = n["id"], n["name"]
            if n["online"]:
                self._seen_online.add(nid)
                if nid in self._alerted:
                    self._alerted.discard(nid)
                    wait = f"，排队的 {n['queued']} 个任务开始处理" if n["queued"] else ""
                    await self.app.notify_owner(f"✅ 节点「{name}」恢复在线{wait}")
            elif nid in self._seen_online and nid not in self._alerted and (n["last_seen_ago"] or 0) >= self.NODE_ALERT_AFTER:
                self._alerted.add(nid)
                is_main = main in (name, nid, *n.get("aliases", []))
                await self.app.notify_owner(
                    f"⚠️ 节点「{name}」已经 {n['last_seen_ago'] // 60} 分钟没连上总机。"
                    f"派给它的任务会排队，等它回来再做{'；它是主智能体，你发的话也会排队' if is_main else ''}。\n"
                    f"常见原因：那台电脑休眠、关机、断网，或节点程序退出了。在那台电脑上运行 "
                    f"`node_client.py service install` 装成服务后，程序退出会自动拉起。")

    def where(self, t: dict) -> str:
        """任务在哪跑：「目录名」或「节点名/目录名」。"""
        base = nodes.directory_name(t["dir"]) if t.get("node") else Path(t["dir"]).name
        return f"{nodes.node_name(self.app, t['node'])}/{base}" if t.get("node") else base

    def report_remote(self, tid: int) -> None:
        """节点上报任务结束（在管理台线程里被调用）→ 到主循环里发通知。"""
        t = self.get(tid)
        try:
            used = (datetime.fromisoformat(t["finished_at"]) - datetime.fromisoformat(t["started_at"])).total_seconds()
        except (TypeError, ValueError):
            used = 0
        loop = getattr(self.app, "_loop", None)
        if loop and loop.is_running():
            coro = router.on_done(self.app, tid) if t["source"] in router.SOURCES else self._report(tid, None, "", time.monotonic() - used)
            asyncio.run_coroutine_threadsafe(coro, loop)

    async def _dispatcher(self) -> None:
        while True:
            tid = await self.queue.get()
            while len(self.procs) >= max(1, int(self.cfg["max_concurrent"])):
                self.wake.clear()
                await self.wake.wait()
            asyncio.create_task(self._run(tid))
            await asyncio.sleep(0.2)  # 让 _run 先登记进程

    # ---------- 任务 ----------
    def submit(self, prompt: str, alias: str | None = None, source: str = "console",
               parent_id: int | None = None, req_id: str | None = None, dir_path: str | None = None,
               requester: str | None = None, target: tuple | None = None, inputs=None) -> int:
        if not self.cfg["enabled"]:
            raise ValueError("智能体功能没有开启（管理台 → 设置 → 智能体）")
        prompt = (prompt or "").strip()
        if not prompt:
            raise ValueError("任务内容不能为空")
        node = None
        parent = self.get(parent_id) if parent_id else None
        prior = json.loads(parent.get("message_input") or "{}") if parent else {}
        current = inputs or {}
        refs = list(dict.fromkeys([*prior.get("files", []), *current.get("files", [])]))
        context = "\n\n".join(x for x in (prior.get("context"), current.get("context")) if x)[-24_000:]
        chat = current.get("chat")                        # 这句话是在哪个群里说的：结果发回那个群（续作不继承，看这一次在哪说）
        grant = current.get("grant") or prior.get("grant")    # 按常设授权派的任务：续作也还算在这条授权里
        session = current.get("session")                  # 持续会话里的一句（见 sessions.py）
        recent = current.get("recent")                    # context 里「近期消息」那一段的原文（续接会话时去掉它）
        payload = json.dumps({"files": refs, "context": context, **({"chat": chat} if chat else {}), **({"grant": grant} if grant else {}),
                              **({"session": session} if session else {}), **({"recent": recent} if recent else {})},
                             ensure_ascii=False) if refs or context or chat or grant or session else None
        if target:                                        # 调用方已经定好在哪跑（主智能体判断用）
            node, d = target
        elif parent and parent.get("node"):               # 续作：留在原来的节点和目录
            node, d = parent["node"], parent["dir"]
        elif dir_path:
            if not within(dir_path, self.cfg["dirs"]) or not Path(dir_path).is_dir():
                raise ValueError("工作目录不在白名单里")
            d = str(Path(dir_path).resolve())
        else:
            target = nodes.resolve(self.app, alias) or (None if alias or self.cfg["dirs"] else nodes.only_node(self.app))
            if target:
                node, d = target
            else:
                d = self.resolve_dir(alias)
        c = self.app.db()
        ensure_schema(c)
        cur = c.execute("INSERT INTO tasks(created_at,status,dir,prompt,source,parent_id,log,requester,node,message_input) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (self.app.now().isoformat(), "queued", d, prompt, source, parent_id, "", requester, node, payload))
        c.commit()
        tid = cur.lastrowid
        c.close()
        if node:            # 节点任务：等节点来领，不进本机队列
            return tid
        if req_id:
            self.streams[tid] = req_id
        self.queue.put_nowait(tid)
        return tid

    def get(self, tid: int) -> dict | None:
        c = self.app.db()
        ensure_schema(c)
        c.row_factory = sqlite3.Row
        r = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        c.close()
        return dict(r) if r else None

    def recent(self, n: int = 20, requester: str | None = None, include_route: bool = True) -> list[dict]:
        c = self.app.db()
        ensure_schema(c)
        c.row_factory = sqlite3.Row
        rows = [dict(r) for r in c.execute(
            "SELECT id,created_at,started_at,finished_at,status,dir,prompt,source,parent_id,exit_code,requester,node,message_input,"
            "substr(result,1,300) AS result FROM tasks WHERE (? IS NULL OR requester=?) AND (? OR source NOT IN ('route','propose','direct','peer')) ORDER BY id DESC LIMIT ?",
            (requester, requester, include_route, n))]
        c.close()
        return rows

    def stop(self, tid: int) -> str:
        t = self.get(tid)
        if not t:
            raise ValueError(f"没有任务 #{tid}")
        if t["status"] == "queued":
            self._update(tid, status="stopped", finished_at=self.app.now().isoformat())
            return f"#{tid} 还没开始，已取消"
        if t["status"] == "running" and t.get("node"):
            nodes.request_stop(self.app, tid)
            return f"已通知节点停止 #{tid}"
        if t["status"] != "running" or tid not in self.procs:
            return f"#{tid} 当前状态是「{STATUS_LABEL.get(t['status'], t['status'])}」，不用停止"
        self.stop_requested.add(tid)
        _kill(self.procs[tid])
        return f"正在停止 #{tid}"

    def continue_prompt(self, tid: int, more: str) -> tuple[str, str]:
        t = self.get(tid)
        if not t:
            raise ValueError(f"没有任务 #{tid}")
        prompt = (f"这是之前任务 #{tid} 的延续。\n之前的要求：{t['prompt']}\n"
                  f"之前的结果：{(t['result'] or '（无）')[-3000:]}\n\n现在的要求：{more}")
        return prompt, t["dir"]

    def _update(self, tid: int, **kw) -> None:
        c = self.app.db()
        c.execute(f"UPDATE tasks SET {', '.join(k + '=?' for k in kw)} WHERE id=?", (*kw.values(), tid))
        c.commit()
        c.close()

    def _argv(self, d: str, readonly: bool = False) -> list[str]:
        cfg = self.cfg
        sandbox = "read-only" if readonly else cfg["sandbox"]
        return [a.replace("{dir}", d).replace("{sandbox}", sandbox) for a in cfg["command"]]

    async def _run(self, tid: int) -> None:
        t = self.get(tid)
        if not t or t["status"] != "queued":
            self.wake.set()
            return
        started = time.monotonic()
        self._update(tid, status="running", started_at=self.app.now().isoformat())
        log_parts: list[str] = []
        out_parts: list[str] = []
        req_id = self.streams.pop(tid, None)
        stream_id = f"task{tid}_{int(time.time())}"
        status, code = "failed", None
        inputs = json.loads(t.get("message_input") or "{}")
        refs = inputs.get("files", [])
        files = message_input.archived_files(self.app, refs) if refs else []
        readonly, who = self.readonly(t.get("requester"), inputs), t.get("requester")
        shown = (lambda s: self.app.redact(s)[0]) if who and not self.is_admin(who) else (lambda s: s)     # 进度里的日志也要隐去账号密码
        argv = message_input.image_args(self._argv(t["dir"], readonly), files)
        notes = nodes.notes_prompt(self.app) if t["source"] not in ("route", "propose", "direct") else ""
        prompt = message_input.attachment_prompt(self.app.time_note(t["source"], t.get("requester")) + notes + for_agent(t["prompt"], t["source"], inputs.get("context", ""), readonly=readonly, cred=bool(who) and not self.is_admin(who)), files)
        if len(files) != len(refs):
            prompt += "\n\n部分归档附件已不可用。请明确说明读不到的内容。"
        argv = [sysenv.which(argv[0]) or argv[0]] + argv[1:]     # Windows 上 codex.cmd 这类必须给完整路径才启动得了
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv, cwd=t["dir"], stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, start_new_session=True,
                env=sysenv.agent_env(proxy=self.cfg.get("proxy", "auto")))      # 后台服务没有代理变量：按系统代理补上
        except FileNotFoundError:
            self._finish(tid, "failed", None, "", f"找不到命令：{self.cfg['command'][0]}（管理台 → 设置 → 智能体 检查命令）")
            await self._report(tid, req_id, stream_id, started)
            self.wake.set()
            return
        self.procs[tid] = proc
        proc.stdin.write(prompt.encode())
        await proc.stdin.drain()
        proc.stdin.close()

        async def pump(stream, parts):
            async for line in stream:
                parts.append(line.decode(errors="replace"))
                if sum(map(len, parts)) > OUTPUT_CAP:
                    del parts[: len(parts) // 4]

        pumps = asyncio.gather(pump(proc.stdout, out_parts), pump(proc.stderr, log_parts))
        deadline = started + float(self.cfg["timeout_minutes"]) * 60
        streaming = bool(req_id)
        try:
            while True:
                try:
                    await asyncio.wait_for(asyncio.shield(pumps), STREAM_EVERY)
                    break
                except asyncio.TimeoutError:
                    pass
                self._update(tid, log="".join(log_parts + out_parts)[-OUTPUT_CAP:])  # 管理台能看到实时日志
                elapsed = time.monotonic() - started
                if time.monotonic() > deadline:
                    status = "timeout"
                    _kill(proc)
                    break
                if streaming:
                    if elapsed < STREAM_WINDOW:
                        await self.app.stream_reply(req_id, stream_id, shown(self._progress(tid, t, elapsed, log_parts + out_parts)), False)
                    else:
                        await self.app.stream_reply(req_id, stream_id, shown(self._progress(tid, t, elapsed, log_parts + out_parts))
                                                    + "\n\n⏳ 任务还在运行，完成后另行通知", True)
                        streaming = False
            await pumps
            code = await proc.wait()
            if status != "timeout":
                status = "stopped" if tid in self.stop_requested else ("done" if code == 0 else "failed")
        finally:
            self.procs.pop(tid, None)
            self.stop_requested.discard(tid)
            out, log = "".join(out_parts).strip(), "".join(log_parts)
            self._finish(tid, status, code, out, log)
            self.wake.set()
        if t["source"] in router.SOURCES:                  # 主智能体的判断：不当普通任务汇报，交给分派模块执行
            await router.on_done(self.app, tid)
            return
        await self._report(tid, req_id if streaming else None, stream_id, started)

    def _finish(self, tid, status, code, result, log) -> None:
        self._update(tid, status=status, exit_code=code, result=result, log=log[-OUTPUT_CAP:],
                     finished_at=self.app.now().isoformat())

    def _progress(self, tid, t, elapsed, parts) -> str:
        tail = "".join(parts)[-1200:].strip().splitlines()[-12:]
        body = "\n".join(tail) if tail else "（等待输出…）"
        return f"🤖 任务 #{tid} 运行中 · {self.where(t)} · 已用 {_dur(elapsed)}\n```\n{body}\n```"

    def authorize_notify(self, tid: int, uids: list[str]) -> None:
        """派单时主人明确说了「做完通知某人」：记在任务上，做完后给这些人的通知不用再确认。"""
        d = json.loads(self.get(tid).get("message_input") or "{}")
        d["notify"] = uids
        self._update(tid, message_input=json.dumps(d, ensure_ascii=False))

    async def _deliver(self, t: dict, res: str) -> str:
        """处理结果里的【代发给 某人】段落，返回给发起人看的结果（标记换成引用，末尾写明每条通知的去向）。
        只处理主人、管理员发起且做完了的任务。默认直接发给对方；名字对不上现有的人（只能猜是谁）、发送失败、
        或管理台打开了「发给同事前先让我确认」时，存成草稿等主人回「发」。发了什么都在结果里原样给主人看。"""
        who = t.get("requester")
        if t["status"] != "done" or (who and not self.is_admin(who)) or not NOTIFY_BLOCK.search(res):
            return res
        app, ok_uids, lines = self.app, json.loads(t.get("message_input") or "{}").get("notify") or [], []
        for hint, body in NOTIFY_BLOCK.findall(res):
            hint, body = hint.strip(), body.strip()
            c = app.db()
            try:
                p = app.match_person(c, hint) if body else None
                sure = bool(p) and app.match_person(c, hint, strict=True) == p      # 名字对得上，不是靠猜的
                own = app.owner(c)
            finally:
                c.close()
            if not p:
                lines.append(f"⚠️ 给「{hint}」的通知**没有发出**：" + ("找不到这个人（他要先给机器人发过消息）" if body else "内容是空的"))
                continue
            uid, name = p
            if uid in ok_uids or (sure and not self.cfg["confirm_send"]):
                text, hidden = (body, 0) if uid == own or self.is_admin(uid) else app.redact(body)
                if await app.send_colleague(uid, text):
                    c = app.db()
                    try:
                        app.drop_draft(c, uid)          # 之前给他留的草稿作废，免得之后一句「好」又发一遍
                    finally:
                        c.close()
                    lines.append(f"📨 已于 {app.now():%H:%M} 发给 **{name}**"
                                 + ("（派任务时你已同意通知他）" if uid in ok_uids else "")
                                 + (f"，其中 {hidden} 处账号密码类内容已隐去" if hidden else ""))
                    continue
                why = "发送失败"
            else:
                why = "派任务时没有说要通知他" if self.cfg["confirm_send"] else f"「{hint}」和现有的人名对不上，怕发错人"
            c = app.db()
            try:
                app.set_draft(c, uid, name, body)
            finally:
                c.close()
            lines.append(f"📝 给 **{name}** 的通知**还没发出**（{why}），已存成草稿：回「发 {name}」发出，回「取消 {name}」放弃")
            self._drafted.setdefault(t["id"], []).append((uid, name))
        res = NOTIFY_BLOCK.sub(lambda m: f"给 {m.group(1).strip()} 的通知：\n" + "\n".join("> " + x for x in m.group(2).strip().splitlines()), res)
        return res + "\n\n" + "\n".join(lines)

    def _outputs(self, t: dict) -> list[dict]:
        """结果里写的「【附件 路径】」→ [{name, path, error}]。本机任务在这里把文件复制到 media/out/ 留底；
        节点任务的文件由节点传上来，清单在节点上报结束时已经记下。"""
        if t.get("outputs"):
            return json.loads(t["outputs"])
        items = []
        for i, mark in enumerate(outputs.marks(t["result"])):
            src = Path(mark).expanduser()
            src = src if src.is_absolute() else Path(t["dir"]) / src
            item = {"name": outputs.safe_name(mark), "path": None, "error": None}
            if i >= outputs.MAX_FILES:
                item["error"] = f"一次最多发 {outputs.MAX_FILES} 个附件"
            elif t.get("node"):
                item["error"] = "节点没有把文件传上来（节点程序可能还没更新）"
            else:
                item["error"] = outputs.check(src)
                if not item["error"]:
                    dest = outputs.stored(self.app, t["id"], i, src.name)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(src, dest)
                    item["path"] = str(dest)
            items.append(item)
        return items

    async def _send_outputs(self, t: dict, res: str) -> tuple[str, list[str]]:
        """把结果里的附件发给发起人。返回（去掉标记、写明每个附件去向的结果，没有给发起人的附件名）。
        主人和管理员的直接发；群里派出的任务发到那个群里；指挥者私聊的任务直接发给他（打开「指挥者只许查看」时留在管理台由主人决定）。"""
        who, items, lines, held = t.get("requester"), self._outputs(t), [], []
        meta = json.loads(t.get("message_input") or "{}")
        chat = meta.get("chat")
        for it in items:
            if it["error"]:
                lines.append(f"⚠️ 附件 {it['name']} 没发出：{it['error']}")
            elif self.readonly(who, meta):                   # 只读任务（管理台打开了限制）：附件不直接给他
                it["error"] = "这个任务是只读的，附件要主人确认后才给发起人"
                held.append(it["name"])
                lines.append(f"📎 附件 {it['name']} 没有直接发给你，需要主人确认后转给你")
            else:
                it["sent"], it["error"] = await self.app.send_file(who, it["path"], **({"chat": chat} if chat else {}))
                lines.append(f"📎 已发送{outputs.LABEL.get(it['sent'], '文件')}：{it['name']}" if it["sent"] else
                             f"⚠️ 附件 {it['name']} 没发出：{it['error']}（文件留在管理台任务 #{t['id']} 里）")
        self._update(t["id"], outputs=json.dumps(items, ensure_ascii=False))
        return outputs.strip(res) + "\n\n" + "\n".join(lines), held

    def _choice(self, t: dict, res: str) -> tuple[str, str, list[str]]:
        """结果末尾的「【请选择 …】」段落 → (给发起人看的文字, 问的是什么, 选项)。没有这一段时选项为空。"""
        m = CHOICE_BLOCK.search(res) if t["status"] == "done" else None
        options = list(dict.fromkeys(o for o in (re.sub(r"^\s*(?:[-*·•]|\d+[.、)）])\s*", "", x).strip()
                                                 for x in m.group(2).splitlines()) if o))[:self.app.CARD_MAX] if m else []
        if not options:
            return res, "", []
        ask = m.group(1).strip() or "请选择"
        shown = "\n".join(f"{i}. {o}" for i, o in enumerate(options, 1))
        how = f"（点下面卡片上的按钮；或者不点，回「继续 #{t['id']}：你的想法」）"
        return CHOICE_BLOCK.sub(lambda _: f"❓ {ask}\n{shown}\n{how}", res, count=1), ask, options

    async def _report(self, tid, req_id, stream_id, started) -> None:
        t = self.get(tid)
        if t["source"] in router.SOURCES:      # 主智能体的判断任务：结果只给主人，绝不发给触发它的同事
            return await router.on_done(self.app, tid)
        icon = {"done": "✅", "stopped": "⏹", "timeout": "⏰"}.get(t["status"], "❌")
        res = (t["result"] or "").strip() or log_summary(t["log"]) or "（没有输出）"
        if (t["result"] or "").strip():         # 只认结果里的代发段落：日志尾巴可能回显任务须知里的示例
            res = await self._deliver(t, res)
        held = []
        if t["status"] == "done" and (t.get("outputs") or outputs.marks(t["result"])):
            res, held = await self._send_outputs(t, res)
        res, ask, options = self._choice(t, res)
        if len(res) > 3000:
            res = "…" + res[-3000:]
        place = nodes.node_name(self.app, t["node"]) if t.get("node") else "本机"      # 只说在哪台跑的，不带目录
        text = (f"{icon} 任务 #{tid} {STATUS_LABEL.get(t['status'], t['status'])} · {place} · "
                f"用时 {_dur(time.monotonic() - started)}\n\n{res}")
        who = t.get("requester")
        chat = json.loads(t.get("message_input") or "{}").get("chat")
        hidden = 0
        if who and not self.is_admin(who):      # 发给主人、管理员以外的人：账号密码类内容先隐去
            text, hidden = self.app.redact(text)
        if hidden:
            await self.app.notify_owner(f"🔒 {self.app.display_name(who)} 的任务 #{tid} 结果里有 {hidden} 处账号密码类内容，发给他时已隐去，并让他直接找你要。")
        if await self.app.end_thinking(tid, text):      # 正在他那条消息下面显示进度：结果换进同一条消息
            pass
        elif req_id:
            await self.app.stream_reply(req_id, stream_id, text, True, who)
        elif chat:                              # 他是在群里 @ 机器人下的指令：结果发回那个群
            await self.app.notify_chat(chat, text, who)
        elif who:
            await self.app.notify_user(who, text)
        else:
            await self.app.notify_owner(text)
        in_chat = {"chat": chat} if chat else {}          # 在群里下的指令：卡片也发到那个群里，只有下指令的人点才算
        if options:
            await self.app.send_card(who, ask, [(o, f"继续 #{tid}：我选「{o}」") for o in options],
                                     desc=f"任务 #{tid}，也可以不点、直接打字", **in_chat)
        for uid, name in self._drafted.pop(tid, []):      # 结果里要代发、还没发出的通知：给一张「发送 / 取消」的卡片
            cmd = name if not re.search(r"\s", name) else ""
            await self.app.send_card(who if chat else None, f"给 {name} 的通知", [("发送", f"发 {cmd}".strip()), ("取消", f"取消 {cmd}".strip())],
                                     desc="也可以直接打字说怎么改", **in_chat)
        if who:  # 别人发起的任务，结束时给主人留个底
            await self.app.notify_owner(f"{icon} {self.app.display_name(who)} 发起的任务 #{tid} "
                                        f"{STATUS_LABEL.get(t['status'], t['status'])} · {self.where(t)}"
                                        + (f"\n📎 结果里带了附件 {'、'.join(held)}，没有发给他；文件在管理台任务 #{tid} 里，要给他请你转发" if held else ""))

    # ---------- 企业微信指令 ----------
    CMD_LIST = re.compile(r"^(任务列表|任务|tasks?)$", re.I)
    CMD_SHOW = re.compile(r"^#(\d+)$")
    CMD_STOP = re.compile(r"^(停止|取消|stop)\s*#?(\d+)$", re.I)
    CMD_CONT = re.compile(r"^继续\s*#?(\d+)\s*[：:，,]?\s*(.+)$", re.S)

    def parse_new(self, text: str) -> tuple[str | None, str] | None:
        """「codex：任务」或「codex@目录：任务」→ (目录别名, 任务)。"""
        trig = re.escape(self.cfg["trigger"])
        m = re.match(rf"^{trig}(?:\s*@\s*([^\s：:，,]+))?\s*[：:，,\s]\s*(.+)$", text, re.S | re.I)
        return (m.group(1), m.group(2).strip()) if m else None

    def allowed(self, userid: str) -> bool:
        """能不能指挥智能体：指挥者和管理员都可以。"""
        return userid in self.cfg["allowed_users"] or self.is_admin(userid)

    def is_admin(self, userid: str | None) -> bool:
        return bool(userid) and userid in self.cfg["admin_users"]

    def readonly(self, requester: str | None, inputs: dict | None = None) -> bool:
        """这个人发起的任务是不是只读。主人（requester 为空）和管理员不受限。
        别人在群里 @ 机器人派出的任务（带着群号）看「别人在群里也能派任务」开关；指挥者私聊发起的看「指挥者只许查看」开关，
        两个都默认可以改文件。"""
        if not requester or self.is_admin(requester):
            return False
        if (inputs or {}).get("grant") and grants.valid(self.app, inputs["grant"], requester):
            return False                        # 主人给过常设授权的事：按授权办，可以改文件
        if (inputs or {}).get("chat"):
            return not self.cfg["group_task"]
        if self.allowed(requester):             # 指挥者私聊派的任务
            return bool(self.cfg["commander_readonly"])
        return True                             # 其余（比如普通成员的消息触发的主智能体判断）只许查看

    def _mine(self, tid: int, requester: str | None) -> dict:
        """主人（requester=None）和管理员能看全部；其他人只能看、停、续自己发起的普通任务。
        他的消息触发的主智能体判断（propose / direct）不算他的任务：那张任务单里带着主人的私有内容。"""
        r = self.get(tid)
        if not r or (requester and not self.is_admin(requester)
                     and (r.get("requester") != requester or r["source"] in router.SOURCES)):
            raise ValueError(f"没有任务 #{tid}")
        return r

    async def handle(self, text: str, tell, req_id: str | None, requester: str | None = None, inputs=None) -> bool:
        """处理智能体指令；不是智能体指令返回 False。requester=None 表示主人。"""
        if not self.cfg["enabled"]:
            return False
        t = text.strip()
        try:
            if self.CMD_LIST.match(t):
                rows = self.recent(10, None if self.is_admin(requester) else requester, include_route=False)
                if not rows:
                    await tell("还没有任务。发「" + self.cfg["trigger"] + "：要做的事」开始")
                else:
                    await tell("最近的任务：\n" + "\n".join(
                        f"#{r['id']} {STATUS_LABEL.get(r['status'], r['status'])} · {self.where(r)} · {r['prompt'][:30]}"
                        for r in rows))
                return True
            m = self.CMD_SHOW.match(t)
            if m:
                r = self._mine(int(m.group(1)), requester)
                if True:
                    res = (r["result"] or "").strip()[-2500:] or log_summary(r["log"], 2500) or "（还没有输出）"
                    if requester and not self.is_admin(requester):      # 和任务结果一样：账号密码类内容先隐去
                        res = self.app.redact(res)[0]
                    await tell(f"任务 #{r['id']} · {STATUS_LABEL.get(r['status'], r['status'])} · {self.where(r)}\n"
                               f"要求：{r['prompt'][:200]}\n\n{res}")
                return True
            m = self.CMD_STOP.match(t)
            if m:
                self._mine(int(m.group(2)), requester)
                await tell(self.stop(int(m.group(2))))
                return True
            m = self.CMD_CONT.match(t)
            if m:
                self._mine(int(m.group(1)), requester)
                prompt, d = self.continue_prompt(int(m.group(1)), m.group(2).strip())
                tid = self.submit(prompt, source="wecom", parent_id=int(m.group(1)), req_id=req_id, dir_path=d,
                                  requester=requester, inputs=inputs)
                await self._ack(tid, tell, req_id)
                return True
            p = self.parse_new(t)
            if p:
                tid = self.submit(p[1], alias=p[0], source="wecom", req_id=req_id, requester=requester, inputs=inputs)
                await self._ack(tid, tell, req_id)
                return True
        except ValueError as e:
            await tell(f"❌ {e}")
            return True
        return False

    async def _ack(self, tid, tell, req_id) -> None:
        t = self.get(tid)
        if t.get("node"):
            online = any(n["id"] == t["node"] and n["online"] for n in nodes.list_nodes(self.app)[0])
            text = f"🤖 任务 #{tid} 已派给节点 {self.where(t)}" + ("" if online else "（节点当前离线，上线后开始）")
            # 节点上的任务没有实时日志可刷：在他那条消息下面显示等待 / 执行和用时，做完后换成结果
            if not self.app.start_thinking(tid, req_id, t.get("requester"), json.loads(t.get("message_input") or "{}").get("chat"),
                                           head=text, stages=self.app.STAGES_TASK, bye=self.app.LATER):
                await tell(text)
            return
        ahead = max(0, self.queue.qsize() + len(self.procs) - max(1, int(self.cfg["max_concurrent"])))
        wait = f"，前面还有 {ahead} 个任务" if ahead > 0 else ""
        if not req_id:  # 有 req_id 时进度会用流式消息刷新，这里不重复发
            await tell(f"🤖 已收到，任务 #{tid} · {self.where(t)}{wait}")
        elif wait:
            await tell(f"🤖 任务 #{tid} 已排队{wait}")


def _kill(proc) -> None:
    """先礼后兵：先请整棵进程树退出，5 秒后还在就强制结束。"""
    sysenv.kill_tree(proc.pid)
    asyncio.get_running_loop().call_later(5, lambda: proc.returncode is None and sysenv.kill_tree(proc.pid, force=True))


LOG_ERROR = re.compile(r'"message"\s*:\s*"([^"]{1,300})"|^(?:ERROR|Error|error|错误|出错)[:：]\s*([^\s{\[].{0,300})$', re.M)


def log_summary(log: str | None, limit: int = 1200) -> str:
    """任务没有交回结果时，从日志里挑给人看的部分：先列出里面的报错，再附上最后几行可读的输出。
    日志里常有智能体读文件时吐出来的大段 base64、二进制内容，这些一律去掉，不发到企业微信。"""
    log = (log or "").strip()
    if not log:
        return ""
    errors = list(dict.fromkeys(a or b for a, b in LOG_ERROR.findall(log)))[-3:]
    readable = []
    for line in log.splitlines():
        line = line.strip()
        if not line or re.search(r"[A-Za-z0-9+/=]{60,}", line) or (len(line) > 40 and len(set(line)) < 8):
            continue                            # 大段 base64 / 一长串重复字符：看不懂的内容不要
        readable.append(line[:300])
    tail = "\n".join(readable[-8:])
    parts = ([f"没做成，报错：{'；'.join(errors)}"] if errors else []) + ([f"最后的输出：\n{tail}"] if tail else [])
    text = "\n\n".join(parts) or "没做成，也没有留下可读的输出"
    return (text[:limit] + "…") if len(text) > limit else text


def _dur(sec: float) -> str:
    sec = int(sec)
    return f"{sec // 60} 分 {sec % 60} 秒" if sec >= 60 else f"{sec} 秒"
