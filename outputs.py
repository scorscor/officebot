"""任务结果里的附件：智能体在结果里写一行「【附件 路径】」，总机把那个文件作为图片或文件消息发给发起人。

文件一律先复制（节点上的则由节点传上来）到 media/out/task编号/ 下留底，再发出去：
发没发成、发的是什么，之后在管理台的任务页和消息页都找得到。
"""
import re
from pathlib import Path

MAX_FILES = 20                      # 一个任务最多带几个附件（企业微信限制同一会话每分钟 30 条，留出余量）
MAX_BYTES = 20 * 1024 * 1024        # 单个附件上限（企业微信对文件的规定）
LABEL = {"image": "图片", "voice": "语音", "video": "视频", "file": "文件"}      # 发出去的消息类型
MARK = re.compile(r"^[ \t]*【附件[ \t]+([^】\n]+?)[ \t]*】[ \t]*$", re.M)


def marks(text: str) -> list[str]:
    """结果里写到的附件路径：去重、保持顺序。超出 MAX_FILES 的也返回，由调用方说明没发。"""
    return list(dict.fromkeys(m.strip() for m in MARK.findall(text or "")))


def strip(text: str) -> str:
    """去掉标记行（它们会换成总机写的发送结果）。"""
    return re.sub(r"\n{3,}", "\n\n", MARK.sub("", text or "")).strip()


def safe_name(name: str) -> str:
    name = re.sub(r'[<>:"/\\|?*;,\x00-\x1f]', "_", Path(str(name)).name).strip(" .")
    return name[-150:] or "file"


def stored(app, tid: int, index: int, name: str) -> Path:
    """第 index 个附件在总机上的留底位置。"""
    return app.MEDIA / "out" / f"task{int(tid)}" / f"{index + 1}-{safe_name(name)}"


def check(path: Path) -> str | None:
    """这个文件能不能当附件发；不能则返回原因。"""
    if not path.is_file():
        return "找不到这个文件"
    size = path.stat().st_size
    if size < 5:
        return "文件是空的"
    if size > MAX_BYTES:
        return f"文件有 {size / 1024 / 1024:.1f}MB，超过 {MAX_BYTES // 1024 // 1024}MB 上限"
    return None
