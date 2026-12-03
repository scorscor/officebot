"""极简二维码：只用来把验证器绑定地址（不超过 78 字节）画成 SVG。固定版本 4、纠错级别 L、掩码 0，不引入任何第三方库。"""
SIZE = 33                       # 版本 4：33×33
DATA, EC = 80, 20               # 4-L：80 个数据码字 + 20 个纠错码字，只有一个分块
FORMAT = 0b111011111000100      # 纠错级别 L + 掩码 0 的格式信息


def _mul(x: int, y: int) -> int:
    z = 0
    for i in reversed(range(8)):
        z = (z << 1) ^ ((z >> 7) * 0x11D)
        z ^= ((y >> i) & 1) * x
    return z


def _ec(data: list[int]) -> list[int]:
    div, root = [0] * (EC - 1) + [1], 1
    for _ in range(EC):
        for j in range(EC):
            div[j] = _mul(div[j], root)
            if j + 1 < EC:
                div[j] ^= div[j + 1]
        root = _mul(root, 2)
    rem = [0] * EC
    for b in data:
        f = b ^ rem.pop(0)
        rem.append(0)
        for i, coef in enumerate(div):
            rem[i] ^= _mul(coef, f)
    return rem


def matrix(text: str) -> list[list[bool]]:
    raw = text.encode()
    if len(raw) > DATA - 2:
        raise ValueError("内容太长，画不进二维码")
    bits = [0, 1, 0, 0] + [(len(raw) >> i) & 1 for i in range(7, -1, -1)]
    for b in raw:
        bits += [(b >> i) & 1 for i in range(7, -1, -1)]
    bits += [0] * min(4, DATA * 8 - len(bits))
    bits += [0] * (-len(bits) % 8)
    words = [int("".join(map(str, bits[i:i + 8])), 2) for i in range(0, len(bits), 8)]
    words += [(0xEC, 0x11)[i % 2] for i in range(DATA - len(words))]
    words += _ec(words)

    m = [[False] * SIZE for _ in range(SIZE)]
    fn = [[False] * SIZE for _ in range(SIZE)]

    def put(x, y, dark):
        if 0 <= x < SIZE and 0 <= y < SIZE:
            m[y][x], fn[y][x] = bool(dark), True

    for i in range(SIZE):                                   # 定时图形
        put(6, i, i % 2 == 0)
        put(i, 6, i % 2 == 0)
    for cx, cy in ((3, 3), (SIZE - 4, 3), (3, SIZE - 4)):    # 三个定位图形（含一圈白边）
        for dy in range(-4, 5):
            for dx in range(-4, 5):
                put(cx + dx, cy + dy, max(abs(dx), abs(dy)) not in (2, 4))
    for dy in range(-2, 3):                                 # 校正图形
        for dx in range(-2, 3):
            put(26 + dx, 26 + dy, max(abs(dx), abs(dy)) != 1)
    bit = lambda i: (FORMAT >> i) & 1                        # 格式信息，两份
    for i in range(6):
        put(8, i, bit(i))
    put(8, 7, bit(6)); put(8, 8, bit(7)); put(7, 8, bit(8))
    for i in range(9, 15):
        put(14 - i, 8, bit(i))
    for i in range(8):
        put(SIZE - 1 - i, 8, bit(i))
    for i in range(8, 15):
        put(8, SIZE - 15 + i, bit(i))
    put(8, SIZE - 8, True)

    i, right = 0, SIZE - 1                                  # 之字形填数据，同时套掩码 0
    while right >= 1:
        if right == 6:
            right = 5
        for vert in range(SIZE):
            for j in range(2):
                x = right - j
                y = SIZE - 1 - vert if ((right + 1) & 2) == 0 else vert
                if not fn[y][x]:
                    d = (words[i >> 3] >> (7 - (i & 7))) & 1 if i < len(words) * 8 else 0
                    m[y][x] = bool(d) ^ ((x + y) % 2 == 0)
                    i += 1
        right -= 2
    return m


def svg(text: str, scale: int = 6) -> str:
    m, q = matrix(text), 4
    n = (SIZE + q * 2) * scale
    d = "".join(f"M{(x + q) * scale},{(y + q) * scale}h{scale}v{scale}h-{scale}z" for y, row in enumerate(m) for x, v in enumerate(row) if v)
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{n}" height="{n}" viewBox="0 0 {n} {n}" shape-rendering="crispEdges">'
            f'<rect width="{n}" height="{n}" fill="#fff"/><path d="{d}" fill="#000"/></svg>')
