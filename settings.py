"""配置与密钥的读写。

普通配置在 config.toml；管理台保存的密钥在 secrets.json（权限 600，不进 git）。
密钥读取顺序：环境变量 → secrets.json → config.toml → macOS 钥匙串（service=wecom-inbox，只在 macOS 上有；Windows 在管理台填即可）。
"""
import base64, hashlib, hmac, json, os, secrets as _secrets, shutil, struct, subprocess, time, tomllib
from pathlib import Path

HOME = Path(__file__).resolve().parent
CONFIG_PATH = Path(os.environ.get("WECOM_INBOX_CONFIG", HOME / "config.toml"))
SECRETS_PATH = HOME / "secrets.json"
TOKEN_PATH = HOME / "console_token"
KEYCHAIN_SERVICE = "wecom-inbox"

# 密钥名 → (环境变量, config.toml 里的位置)
SECRET_KEYS = {
    "bot_id": ("WECOM_BOT_ID", ("bot", "bot_id")),
    "secret": ("WECOM_BOT_SECRET", ("bot", "secret")),
}


def _write_private(path: Path, text: str) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)
    os.chmod(path, 0o600)


# ---------- config.toml ----------
def load_config() -> dict:
    return tomllib.loads(CONFIG_PATH.read_text(encoding="utf-8")) if CONFIG_PATH.exists() else {}


def _toml_value(v) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, list):
        return "[" + ", ".join(_toml_value(x) for x in v) + "]"
    return json.dumps(str(v), ensure_ascii=False)  # JSON 字符串转义与 TOML 基本字符串兼容


def dump_toml(cfg: dict) -> str:
    lines = ["# 由管理台生成，也可手动编辑；字段说明见 config.example.toml", ""]
    for k, v in cfg.items():
        if not isinstance(v, dict) and v is not None:
            lines.append(f"{k} = {_toml_value(v)}")
    for k, v in cfg.items():
        if isinstance(v, dict):
            lines += ["", f"[{k}]"] + [f"{kk} = {_toml_value(vv)}" for kk, vv in v.items() if vv is not None]
    return "\n".join(lines) + "\n"


def save_config(cfg: dict) -> None:
    _write_private(CONFIG_PATH, dump_toml(cfg))


# ---------- 密钥 ----------
def load_secrets() -> dict:
    try:
        return json.loads(SECRETS_PATH.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return {}


def save_secret(name: str, value: str | None) -> None:
    """value 为空表示删除管理台保存的这项。"""
    assert name in SECRET_KEYS
    s = load_secrets()
    if value:
        s[name] = value
    else:
        s.pop(name, None)
    _write_private(SECRETS_PATH, json.dumps(s, ensure_ascii=False, indent=1))


def _keychain(name: str) -> str | None:
    if not shutil.which("security"):
        return None
    r = subprocess.run(["security", "find-generic-password", "-s", KEYCHAIN_SERVICE, "-a", name, "-w"],
                       capture_output=True, text=True)
    return r.stdout.strip() or None if r.returncode == 0 else None


def secret(name: str, cfg: dict | None = None) -> tuple[str | None, str]:
    """返回 (值, 来源)。来源：env / console / config / keychain / none。"""
    env, (sec, key) = SECRET_KEYS[name]
    if os.environ.get(env):
        return os.environ[env], "env"
    v = load_secrets().get(name)
    if v:
        return v, "console"
    v = (cfg if cfg is not None else load_config()).get(sec, {}).get(key)
    if v:
        return v, "config"
    v = _keychain(name)
    if v:
        return v, "keychain"
    return None, "none"


SOURCE_LABEL = {"env": "环境变量", "console": "管理台", "config": "config.toml", "keychain": "macOS 钥匙串", "none": "未设置"}


def secret_info(name: str, cfg: dict | None = None) -> dict:
    """给管理台展示用，绝不返回明文。"""
    v, src = secret(name, cfg)
    hint = ""
    if v:
        hint = v if name == "bot_id" and len(v) <= 8 else f"…{v[-4:]}" if len(v) > 8 else "已设置"
    return {"set": bool(v), "source": src, "source_label": SOURCE_LABEL[src], "hint": hint,
            "env_locked": src == "env"}


# ---------- 管理台远程登录：验证器动态码（TOTP，RFC 6238，和 Google Authenticator 通用） ----------
# 文件内容：{"secret": 已生效的密钥, "pending": 正在绑定、还没确认的密钥, "last": 上次用过的时间片（同一个码不能用两次）}
TOTP_ISSUER = "QiWeiAgent"


def _totp_path() -> Path:
    return TOKEN_PATH.with_name("console_totp")


def _totp_load() -> dict:
    try:
        return json.loads(_totp_path().read_text())
    except (FileNotFoundError, ValueError):
        return {}


def totp_code(secret: str, step: int) -> str:
    h = hmac.new(base64.b32decode(secret), struct.pack(">Q", step), hashlib.sha1).digest()
    o = h[-1] & 15
    return f"{(struct.unpack('>I', h[o:o + 4])[0] & 0x7FFFFFFF) % 1_000_000:06d}"


def totp_bound() -> bool:
    return bool(_totp_load().get("secret"))


def totp_begin() -> dict:
    """开始绑定：生成一把新密钥，先放在 pending 里；输对一次动态码才生效，原来的绑定在那之前照常可用。"""
    d = _totp_load()
    d["pending"] = base64.b32encode(_secrets.token_bytes(10)).decode()
    _write_private(_totp_path(), json.dumps(d))
    return {"secret": d["pending"], "uri": f"otpauth://totp/{TOTP_ISSUER}?secret={d['pending']}&issuer={TOTP_ISSUER}"}


def totp_check(code: str, key: str = "secret") -> bool:
    """校验 6 位动态码（前后各容许 30 秒误差）。key="pending" 是确认绑定：通过后新密钥生效。"""
    d, code = _totp_load(), "".join(ch for ch in str(code or "") if ch.isdigit())
    secret, now = d.get(key), int(time.time() // 30)
    if not secret or len(code) != 6:
        return False
    for step in (now - 1, now, now + 1):
        if (key == "pending" or step > d.get("last", 0)) and hmac.compare_digest(totp_code(secret, step), code):
            d = {"secret": secret, "last": step}
            _write_private(_totp_path(), json.dumps(d))
            return True
    return False


def totp_clear() -> None:
    _totp_path().unlink(missing_ok=True)


# ---------- 管理台登录状态 ----------
# 这串随机字符只当作浏览器登录后的 Cookie 用，不再出现在任何链接里；重置它 = 让所有已登录的远程浏览器退出。
def console_token() -> str:
    try:
        t = TOKEN_PATH.read_text().strip()
        if t:
            return t
    except FileNotFoundError:
        pass
    t = _secrets.token_urlsafe(24)
    _write_private(TOKEN_PATH, t)
    return t


def rotate_console_token() -> str:
    token = _secrets.token_urlsafe(24)
    _write_private(TOKEN_PATH, token)
    return token
