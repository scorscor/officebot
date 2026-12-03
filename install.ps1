# Windows 一键安装：装成登录后自动运行的后台程序（没有窗口），装完自动打开管理台。
#   双击 install.cmd            安装 / 升级后重装（可以反复运行，数据和设置都保留）
#   install.cmd uninstall       卸载后台程序（消息存档等数据仍留在本目录）
# 本文件必须保存为“UTF-8 带 BOM”，否则中文版 Windows PowerShell 5.1 会把中文读乱。
param([string]$Action = "install")
$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [Text.Encoding]::UTF8
$Dir = $PSScriptRoot
$TaskName = "wecom-inbox"
$Startup = Join-Path ([Environment]::GetFolderPath("Startup")) "wecom-inbox.lnk"

function Stop-Inbox {
    # 停掉计划任务和本目录下正在跑的 inbox.py（升级重装时换成新代码）
    Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    $script = (Join-Path $Dir "inbox.py").ToLower()
    Get-CimInstance Win32_Process -Filter "Name='pythonw.exe' OR Name='python.exe'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -and $_.CommandLine.ToLower().Contains($script) -and $_.CommandLine -match '\brun\b' } |
        ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
}

if ($Action -eq "uninstall") {
    Stop-Inbox
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    Remove-Item $Startup -ErrorAction SilentlyContinue
    Write-Host "已卸载后台程序（消息存档等数据仍在 $Dir）"
    exit 0
}

# 1. uv（管 Python 和依赖，会自动下载合适的 Python，不用另装）
$env:Path = "$env:USERPROFILE\.local\bin;$env:USERPROFILE\.cargo\bin;$env:Path"
if (-not (Get-Command uv -ErrorAction SilentlyContinue)) {
    Write-Host "正在安装 uv（Python 环境管理工具）…"
    powershell -NoProfile -ExecutionPolicy Bypass -Command "irm https://astral.sh/uv/install.ps1 | iex"
    $env:Path = "$env:USERPROFILE\.local\bin;$env:Path"
    if (-not (Get-Command uv -ErrorAction SilentlyContinue)) {
        throw "uv 安装失败，请检查网络后重试，或手动安装：https://docs.astral.sh/uv/"
    }
}

Write-Host "正在准备运行环境（第一次会下载 Python 和依赖，约 1 分钟）…"
Push-Location $Dir
try { uv sync -q; if ($LASTEXITCODE -ne 0) { throw "uv sync 失败（见上面的报错）" } } finally { Pop-Location }

$Pythonw = Join-Path $Dir ".venv\Scripts\pythonw.exe"
$Python = Join-Path $Dir ".venv\Scripts\python.exe"
$Inbox = Join-Path $Dir "inbox.py"
# -X utf8：中文 Windows 默认按 GBK 读写文件，统一改成 UTF-8
$RunArgs = "-X utf8 `"$Inbox`" run"

# 2. 登录后自动运行：优先用计划任务（可设失败重启、不限运行时长）；没权限就退到“启动”文件夹
Stop-Inbox
$mode = "计划任务"
try {
    $act = New-ScheduledTaskAction -Execute $Pythonw -Argument $RunArgs -WorkingDirectory $Dir
    $trg = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
    $set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
        -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew
    $pri = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive -RunLevel Limited
    Register-ScheduledTask -TaskName $TaskName -Action $act -Trigger $trg -Settings $set -Principal $pri -Force | Out-Null
    Remove-Item $Startup -ErrorAction SilentlyContinue
    Start-ScheduledTask -TaskName $TaskName
} catch {
    $mode = "启动文件夹"
    $sh = New-Object -ComObject WScript.Shell
    $lnk = $sh.CreateShortcut($Startup)
    $lnk.TargetPath = $Pythonw; $lnk.Arguments = $RunArgs; $lnk.WorkingDirectory = $Dir
    $lnk.Save()
    Start-Process -FilePath $Pythonw -ArgumentList $RunArgs -WorkingDirectory $Dir -WindowStyle Hidden
}

# 3. 等管理台起来，自动打开
$Url = ((& $Python -X utf8 $Inbox console) -split '\s+')[0]
$Port = ([Uri]$Url).Port
for ($i = 0; $i -lt 20; $i++) {
    $tcp = New-Object Net.Sockets.TcpClient
    try { $tcp.Connect("127.0.0.1", $Port); break } catch { Start-Sleep -Seconds 1 } finally { $tcp.Close() }
}
Write-Host ""
Write-Host "✅ 已安装并启动（登录 Windows 后会自动运行，方式：$mode）。"
Write-Host "   管理台：$Url"
Write-Host "   在管理台里填机器人的 Bot ID 和 Secret，按「总览」页的接入清单一步步做完即可。"
Write-Host "   日志：$Dir\inbox.log    卸载：install.cmd uninstall"
Start-Process $Url
