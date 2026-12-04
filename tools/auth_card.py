"""把 wecom-cli 生成的授权二维码排成一张带步骤的卡片图（公共技能「企业微信授权（扫码）」用）。
用法：uv run --with pillow python -I auth_card.py --qr 二维码.png --out 卡片.png --owner 主人名字 [--expire 15:52] [--resume 被打断的事]
只用 macOS 自带的冬青黑体；--expire 不知道有效期就别填。"""
import argparse
from datetime import datetime
from zoneinfo import ZoneInfo
from PIL import Image, ImageDraw, ImageFont

FONT = "/System/Library/Fonts/Hiragino Sans GB.ttc"     # 0 = 常规（W3），2 = 粗体（W6）
S = 1.5                                                # 整体放大，手机上看更清楚
ACCENT, ACCENT2 = (59, 91, 219), (92, 124, 250)
FG, MUTED, FAINT, LINE = (28, 32, 38), (108, 116, 128), (154, 161, 173), (230, 232, 236)
WARN, WARN_BG, TIP_BG = (183, 121, 31), (253, 244, 227), (244, 246, 250)


def px(v): return int(round(v * S))
def font(size, bold=False): return ImageFont.truetype(FONT, px(size), index=2 if bold else 0)


def wrap(draw, text, f, width):
    lines, cur = [], ""
    for ch in text:
        if draw.textlength(cur + ch, font=f) > width and cur:
            lines.append(cur); cur = ch
        else:
            cur += ch
    return lines + [cur] if cur else lines


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--qr", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--owner", required=True); ap.add_argument("--expire", default="")
    ap.add_argument("--resume", default="")
    a = ap.parse_args()

    W, M, PAD = px(750), px(28), px(44)                # 画布宽、卡片外边距、卡片内边距
    inner = W - 2 * M - 2 * PAD
    steps = [
        ("扫码", "用手机企业微信「扫一扫」扫上面的二维码。正在手机上看这张图，就长按图片，选「识别图中的二维码」。"),
        ("选「绑定现有机器人」", "扫码后会问「创建机器人」还是「绑定现有机器人」：选绑定现有机器人，再选你平时对话的这个机器人。不要选创建。"),
        ("确认授权", "出现授权页后，点「确认授权」。"),
        ("完成", "授权成功就可以用了。要接着做刚才的事" + (f"（{a.resume}）" if a.resume else "") + "，回复「好了」。"),
    ]
    tip = f"必须用 {a.owner} 本人的企业微信扫。二维码失效了，回复「重新授权」再要一张。"

    img = Image.new("RGB", (W, px(2400)), (244, 245, 247))
    d = ImageDraw.Draw(img)
    f_title, f_sub, f_h, f_step, f_body, f_small = font(42, True), font(23), font(28, True), font(27, True), font(23), font(19)

    # 卡片底和顶部色带（先画到很长，最后按内容裁）
    top = M
    head_h = px(200)
    card = Image.new("RGB", (W - 2 * M, px(2400)), (255, 255, 255))
    band = Image.new("RGB", (W - 2 * M, head_h))
    for x in range(band.width):                         # 左深右浅的渐变
        t = x / band.width
        c = tuple(int(ACCENT[i] + (ACCENT2[i] - ACCENT[i]) * t) for i in range(3))
        ImageDraw.Draw(band).line([(x, 0), (x, head_h)], fill=c)
    card.paste(band, (0, 0))
    cd = ImageDraw.Draw(card)
    cd.rounded_rectangle([PAD, px(36), PAD + px(118), px(36) + px(34)], radius=px(17), fill=(255, 255, 255))
    cd.text((PAD + px(59), px(36) + px(17)), "OfficeBot", font=font(17, True), fill=ACCENT, anchor="mm")
    cd.text((PAD, px(88)), "企业微信重新授权", font=f_title, fill=(255, 255, 255))
    cd.text((PAD, px(146)), "授权已过期，扫码后机器人才能继续以你的身份办事", font=f_sub, fill=(222, 229, 255))

    # 二维码：整数倍放大，保证扫得出
    y = head_h + px(40)
    qr = Image.open(a.qr).convert("L")
    box = px(440)
    k = max(1, (box - px(40)) // qr.width)
    qr = qr.resize((qr.width * k, qr.height * k), Image.NEAREST) if k > 1 else qr.resize((box - px(40),) * 2, Image.NEAREST)
    bx = (card.width - box) // 2
    cd.rounded_rectangle([bx, y, bx + box, y + box], radius=px(20), fill=(255, 255, 255), outline=LINE, width=px(2))
    card.paste(qr, (bx + (box - qr.width) // 2, y + (box - qr.height) // 2))
    y += box + px(22)
    if a.expire:
        txt = f"请在 {a.expire} 前扫码（北京时间）"
        tw = cd.textlength(txt, font=f_body)
        cd.rounded_rectangle([(card.width - tw) / 2 - px(20), y, (card.width + tw) / 2 + px(20), y + px(44)], radius=px(22), fill=WARN_BG)
        cd.text((card.width / 2, y + px(22)), txt, font=f_body, fill=WARN, anchor="mm")
        y += px(44)
    y += px(40)

    # 步骤
    cd.line([(PAD, y), (card.width - PAD, y)], fill=LINE, width=px(1))
    y += px(34)
    cd.text((PAD, y), "操作步骤", font=f_h, fill=FG)
    y += px(58)
    dot, gap = px(44), px(18)
    for i, (title, body) in enumerate(steps, 1):
        cd.ellipse([PAD, y, PAD + dot, y + dot], fill=ACCENT)
        cd.text((PAD + dot / 2, y + dot / 2), str(i), font=font(22, True), fill=(255, 255, 255), anchor="mm")
        tx = PAD + dot + gap
        cd.text((tx, y + px(5)), title, font=f_step, fill=FG)
        yy = y + px(46)
        for line in wrap(cd, body, f_body, inner - dot - gap):
            cd.text((tx, yy), line, font=f_body, fill=MUTED); yy += px(36)
        if i < len(steps):                              # 步骤之间的竖线
            cd.line([(PAD + dot / 2, y + dot + px(6)), (PAD + dot / 2, yy + px(14))], fill=(208, 216, 245), width=px(2))
        y = yy + px(26)

    # 提示框
    lines = wrap(cd, tip, f_body, inner - px(48))
    h = px(30) + len(lines) * px(36)
    cd.rounded_rectangle([PAD, y, card.width - PAD, y + h], radius=px(14), fill=TIP_BG)
    yy = y + px(16)
    for line in lines:
        cd.text((PAD + px(24), yy), line, font=f_body, fill=MUTED); yy += px(36)
    y += h + px(30)
    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    cd.text((card.width / 2, y), f"OfficeBot · {now:%Y-%m-%d %H:%M} 生成", font=f_small, fill=FAINT, anchor="mm")
    y += px(40)

    # 圆角卡片贴到底色上，按内容高度裁掉多余部分
    card = card.crop((0, 0, card.width, y))
    mask = Image.new("L", card.size, 0)
    ImageDraw.Draw(mask).rounded_rectangle([0, 0, card.width - 1, card.height - 1], radius=px(28), fill=255)
    img.paste(card, (M, top), mask)
    img.crop((0, 0, W, top + y + M)).save(a.out, optimize=True)
    print(a.out)


if __name__ == "__main__":
    main()
