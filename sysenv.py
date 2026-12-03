"""跨平台的小工具：补全命令搜索路径、找命令、结束整棵进程树。

后台服务（macOS launchd、Windows 计划任务）拿到的 PATH 往往比终端里少，
用户装服务之后才装的 codex / claude 也不在里面。所以找不到命令时先补一遍常见安装位置再找。
"""
import glob, os, re, shutil, signal, subprocess, sys
from pathlib import Path

WINDOWS = sys.platform == "win32"


def _candidates() -> list[str]:
    home = Path.home()
    if WINDOWS:
        env = os.environ
        dirs = [Path(env.get("APPDATA", "")) / "npm", Path(env.get("LOCALAPPDATA", "")) / "pnpm",
                home / ".local" / "bin", home / ".bun" / "bin", home / ".cargo" / "bin",
                Path(env.get("ProgramFiles", r"C:\Program Files")) / "nodejs"]
        dirs = [str(d) for d in dirs] + _registry_path()
    else:
        dirs = [str(home / p) for p in (".local/bin", ".npm-global/bin", ".bun/bin", ".cargo/bin",
                                        "Library/pnpm", ".volta/bin", "bin")]
        dirs += ["/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin"]
        dirs += sorted(glob.glob(str(home / ".nvm/versions/node/*/bin")), reverse=True)
        dirs += _login_shell_path()
    return dirs


def _registry_path() -> list[str]:
    """Windows：重新读一遍注册表里的 PATH（服务启动后新装的程序会写到这里）。"""
    try:
        import winreg
    except ImportError:
        return []
    out = []
    for root, key in ((winreg.HKEY_CURRENT_USER, "Environment"),
                      (winreg.HKEY_LOCAL_MACHINE, r"SYSTEM\CurrentControlSet\Control\Session Manager\Environment")):
        try:
            with winreg.OpenKey(root, key) as k:
                out += os.path.expandvars(winreg.QueryValueEx(k, "Path")[0]).split(os.pathsep)
        except OSError:
            pass
    return out


def _login_shell_path() -> list[str]:
    """macOS / Linux：问一下用户的登录 shell 里 PATH 是什么（终端里能用的命令服务也能找到）。"""
    sh = os.environ.get("SHELL") or "/bin/zsh"
    try:
        r = subprocess.run([sh, "-lc", "printf %s \"$PATH\""], capture_output=True, text=True, timeout=10,
                           stdin=subprocess.DEVNULL)
        return r.stdout.strip().split(os.pathsep) if r.returncode == 0 else []
    except Exception:
        return []


def extend_path() -> None:
    """把常见安装位置补进 PATH（只补存在且还没有的目录）。"""
    have = os.environ.get("PATH", "").split(os.pathsep)
    seen = {os.path.normcase(p) for p in have if p}
    add = []
    for d in _candidates():
        if d and os.path.normcase(d) not in seen and os.path.isdir(d):
            seen.add(os.path.normcase(d))
            add.append(d)
    if add:
        os.environ["PATH"] = os.pathsep.join([p for p in have if p] + add)


def which(cmd: str) -> str | None:
    """找命令的完整路径；找不到就补一遍 PATH 再找。
    Windows 上 npm 装的 codex 是 codex.cmd，直接用 "codex" 启动会失败，必须先换成完整路径。"""
    cmd = os.path.expanduser(cmd)
    return shutil.which(cmd) or (extend_path() or shutil.which(cmd))


def kill_tree(pid: int, force: bool = False) -> None:
    """结束整棵进程树：POSIX 发信号给进程组（启动时要 start_new_session=True），Windows 用 taskkill /T。"""
    try:
        if WINDOWS:
            subprocess.run(["taskkill", "/T", "/PID", str(pid)] + (["/F"] if force else []),
                           capture_output=True, timeout=15)
        else:
            os.killpg(pid, signal.SIGKILL if force else signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError, subprocess.SubprocessError):
        pass


# ---------- 系统代理 ----------
# 后台服务（launchd、计划任务、nohup）拿不到终端里的代理环境变量。智能体（codex 等）连不上自己的服务器时，
# 表现是一直「Reconnecting… / 等待网络」直到超时。所以启动智能体前，把系统设置里的代理作为环境变量传给它。
def system_proxy() -> dict:
    """系统设置里的代理：{"http": url, "https": url, "all": socks url, "no": [例外]}，没有就是空的。"""
    out: dict = {}
    try:
        if sys.platform == "darwin":
            txt = subprocess.run(["/usr/sbin/scutil", "--proxy"], capture_output=True, text=True, timeout=5).stdout
            kv = dict(re.findall(r"^\s*(\w+)\s*:\s*(\S+)\s*$", txt, re.M))
            for key, scheme in (("HTTP", "http"), ("HTTPS", "https")):
                if kv.get(f"{key}Enable") == "1" and kv.get(f"{key}Proxy"):
                    out[scheme] = f"http://{kv[key + 'Proxy']}:{kv.get(key + 'Port', '80')}"
            if kv.get("SOCKSEnable") == "1" and kv.get("SOCKSProxy"):
                out["all"] = f"socks5h://{kv['SOCKSProxy']}:{kv.get('SOCKSPort', '1080')}"
            out["no"] = re.findall(r"^\s*\d+\s*:\s*(\S+)\s*$", txt, re.M)
        elif WINDOWS:
            import winreg
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, r"Software\Microsoft\Windows\CurrentVersion\Internet Settings") as k:
                def get(name):
                    try:
                        return winreg.QueryValueEx(k, name)[0]
                    except OSError:
                        return None
                if get("ProxyEnable") and get("ProxyServer"):
                    server = str(get("ProxyServer"))
                    if "=" in server:           # 「http=h:p;https=h:p;socks=h:p」
                        parts = dict(p.split("=", 1) for p in server.split(";") if "=" in p)
                        for scheme in ("http", "https"):
                            if parts.get(scheme):
                                out[scheme] = "http://" + parts[scheme].split("://")[-1]
                        if parts.get("socks"):
                            out["all"] = "socks5h://" + parts["socks"].split("://")[-1]
                    else:
                        out["http"] = out["https"] = "http://" + server.split("://")[-1]
                    out["no"] = [x for x in str(get("ProxyOverride") or "").split(";") if x and x != "<local>"]
    except Exception:
        return {}
    if out.get("http") and not out.get("https"):
        out["https"] = out["http"]
    return out


def agent_env(extra_no_proxy: list[str] | tuple = (), proxy: str | bool | None = "auto") -> dict:
    """给智能体子进程用的环境变量：已经有代理变量就照用；没有就按系统代理补上。
    proxy：auto 按系统设置；False 不补；字符串就用这个地址。无论哪种，总机和本机地址都不走代理。"""
    env = os.environ.copy()
    has = any(env.get(k) for k in ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"))
    sp = {}
    if isinstance(proxy, str) and proxy not in ("", "auto"):
        sp = {"http": proxy, "https": proxy}
    elif proxy == "auto" and not has:
        sp = system_proxy()
    for scheme, names in (("https", ("HTTPS_PROXY", "https_proxy")), ("http", ("HTTP_PROXY", "http_proxy")),
                          ("all", ("ALL_PROXY", "all_proxy"))):
        if sp.get(scheme):
            for n in names:
                env[n] = sp[scheme]
    no = [x for x in (env.get("NO_PROXY") or env.get("no_proxy") or "").split(",") if x.strip()]
    for x in [*sp.get("no", []), "localhost", "127.0.0.1", "::1", *extra_no_proxy]:
        x = str(x).strip()
        x = "." + x[2:] if x.startswith("*.") else x
        if x and x not in no:
            no.append(x)
    env["NO_PROXY"] = env["no_proxy"] = ",".join(no)
    return env
