#!/bin/bash
# macOS 一键安装：装成后台服务（开机自启、崩溃自动拉起），装完自动打开管理台。
#   bash install.sh             安装 / 升级后重装（可以反复运行，数据和设置都保留）
#   bash install.sh uninstall   卸载后台服务（消息存档等数据仍留在本目录）
# Windows 双击 install.cmd；Linux 用 systemd，见 README。
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
LABEL="com.wecom-inbox"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"

[ "$(uname)" = "Darwin" ] || { echo "这个脚本只用于 macOS。Windows 请双击 install.cmd，Linux 见 README。"; exit 1; }

if [ "${1:-}" = "uninstall" ]; then
  launchctl unload "$PLIST" 2>/dev/null || true
  rm -f "$PLIST"
  echo "已卸载后台服务（消息存档等数据仍在 $DIR）"
  exit 0
fi

# 1. uv（管 Python 和依赖，会自动下载合适的 Python，不用另装）
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"
UV="$(command -v uv || true)"
if [ -z "$UV" ]; then
  echo "正在安装 uv（Python 环境管理工具）…"
  curl -LsSf https://astral.sh/uv/install.sh | sh
  UV="$(command -v uv || echo "$HOME/.local/bin/uv")"
  [ -x "$UV" ] || { echo "uv 安装失败，请检查网络后重试，或手动安装：https://docs.astral.sh/uv/"; exit 1; }
fi

echo "正在准备运行环境（第一次会下载 Python 和依赖，约 1 分钟）…"
(cd "$DIR" && "$UV" sync -q)

# 2. 重装时保留之前手动加的 WECOM_* 环境变量（比如局域网访问管理台的设置）
KEEP_ENV=""
if [ -f "$PLIST" ]; then
  KEEP_ENV="$(cd "$DIR" && "$UV" run -q python - "$PLIST" <<'PY'
import plistlib, sys
from xml.sax.saxutils import escape
try:
    env = plistlib.load(open(sys.argv[1], "rb")).get("EnvironmentVariables", {})
except Exception:
    env = {}
for k, v in env.items():
    if k.startswith("WECOM_"):
        print(f"    <key>{escape(k)}</key><string>{escape(str(v))}</string>")
PY
)"
fi

# 3. 写 launchd 配置。PATH 带上当前终端的，服务启动后还会自己补常见安装位置（后装的 codex / claude 也找得到）
mkdir -p "$HOME/Library/LaunchAgents"
cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key>
  <array>
    <string>$UV</string><string>run</string><string>--project</string><string>$DIR</string>
    <string>$DIR/inbox.py</string><string>run</string>
  </array>
  <key>WorkingDirectory</key><string>$DIR</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key><string>$PATH</string>
$KEEP_ENV
  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>60</integer>
  <key>StandardOutPath</key><string>$DIR/inbox.log</string>
  <key>StandardErrorPath</key><string>$DIR/inbox.log</string>
</dict>
</plist>
EOF
plutil -lint -s "$PLIST"
launchctl unload "$PLIST" 2>/dev/null || true
launchctl load "$PLIST"

# 4. 等管理台起来，自动打开
URL="$(cd "$DIR" && "$UV" run -q inbox.py console | awk '{print $1; exit}')"
for _ in $(seq 1 20); do
  curl -s --noproxy '*' -o /dev/null --max-time 2 "$URL" && break
  sleep 1
done
echo ""
echo "✅ 已安装并启动（开机会自动运行）。"
echo "   管理台：$URL"
echo "   在管理台里填机器人的 Bot ID 和 Secret，按「总览」页的接入清单一步步做完即可。"
echo "   日志：$DIR/inbox.log    卸载：bash install.sh uninstall"
open "$URL" 2>/dev/null || true
