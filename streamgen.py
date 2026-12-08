"""种子 7139 的 RQ01 测试流造数器。

流结构（帧长均指载荷长度）：
  A   小好帧（64B 载荷）
  B   8MiB 坏尾帧（CRC 被破坏）
  C   大跨尾好帧：起点相对 B 起点为 4MiB-1。
      载荷受硬约束（2..8388608 且为偶数）取最大合法值 8MiB；
      C 与 B 重叠 4MiB+1 字节，故越过 B 尾 4MiB-1 字节。
      （精确 8MiB 跨尾需要奇载荷，与“偶数/上限 8MiB”两条硬规则冲突，
      8MiB 载荷是可行的最大合法选择。）
  D   8MiB 好帧，载荷偏移 64 处内嵌一个完整合法小帧（扫描应排除）
  E   小好帧（80B 载荷）
C 覆盖 B 的重叠区域（坏帧盖住好帧/好帧盖坏帧均由复收器裁决）。

生成方式为纯流式：源对象可在 CRC 计算与喂数两轮间 re-seed 重启，
全程不缓存整段 24MiB 级别的流。
"""

import random
import struct
import zlib

SEED = 7139
MAGIC = b"RQ01"
HEADER_LEN = 8
CRC_LEN = 4
IO_BLOCK = 32 * 1024


class PayloadSource:
    """确定性 i16 风格载荷源；固定 32KiB 块产出，重启后字节序列一致。"""

    def __init__(self, seed, length):
        self._seed = seed
        self.length = length
        self.restart()

    def restart(self):
        self._rng = random.Random(self._seed)
        self._pos = 0
        self._buf = b""

    def read(self, n):
        out = bytearray()
        while len(out) < n:
            if not self._buf:
                take = min(IO_BLOCK, self.length - self._pos)
                if take <= 0:
                    break
                self._buf = self._rng.randbytes(take)
            part = self._buf[: n - len(out)]
            out.extend(part)
            self._buf = self._buf[len(part):]
            self._pos += len(part)
        return bytes(out)


class ConstSource:
    def __init__(self, data):
        self._data = data
        self.restart()

    def restart(self):
        self._pos = 0

    def read(self, n):
        part = self._data[self._pos: self._pos + n]
        self._pos += len(part)
        return part


class DPayloadSource:
    """8MiB 载荷，[64, 64+inner_size) 处替换为完整内嵌帧字节。"""

    INNER_OFFSET = 64

    def __init__(self, seed, length, inner_frame):
        self._base = PayloadSource(seed, length)
        self.length = length
        self._inner = inner_frame
        self._inner_end = self.INNER_OFFSET + len(inner_frame)
        self.restart()

    def restart(self):
        self._base.restart()
        self._pos = 0

    def read(self, n):
        out = bytearray()
        while len(out) < n:
            cur = self._pos
            if cur >= self._inner_end or cur + (n - len(out)) <= self.INNER_OFFSET:
                part = self._base.read(n - len(out))
            elif cur >= self.INNER_OFFSET:
                part = self._inner[cur - self.INNER_OFFSET:
                                   cur - self.INNER_OFFSET + n - len(out)]
            else:
                part = self._base.read(self.INNER_OFFSET - cur)
            if not part:
                break
            out.extend(part)
            self._pos += len(part)
        return bytes(out)


class Piece:
    """全局绝对区间 [start, end) 到某个源 local 偏移的映射。"""

    __slots__ = ("start", "end", "source", "local", "priority")

    def __init__(self, start, end, source, local, priority):
        self.start = start
        self.end = end
        self.source = source
        self.local = local
        self.priority = priority


def _frame_crc(header, payload_source):
    crc = zlib.crc32(header)
    payload_source.restart()
    remaining = payload_source.length
    while remaining:
        block = payload_source.read(min(IO_BLOCK, remaining))
        crc = zlib.crc32(block, crc)
        remaining -= len(block)
    payload_source.restart()
    return crc & 0xFFFFFFFF


def build_pieces():
    """返回 (pieces, specs)；specs 记录各好帧 (起点, 载荷长, 源) 供核验。"""
    rng_seed = SEED
    pieces = []
    specs = []
    cursor = 0

    def add_frame(priority, payload_source, bad_crc=False, record=True):
        nonlocal cursor
        start = cursor
        payload_len = payload_source.length
        header = MAGIC + struct.pack("<I", payload_len)
        crc = _frame_crc(header, payload_source)
        if bad_crc:
            crc ^= 0x000000FF
        crc_bytes = struct.pack("<I", crc)
        pieces.append(Piece(start, start + HEADER_LEN,
                            ConstSource(header), 0, priority))
        pieces.append(Piece(start + HEADER_LEN,
                            start + HEADER_LEN + payload_len,
                            payload_source, 0, priority))
        pieces.append(Piece(start + HEADER_LEN + payload_len,
                            start + HEADER_LEN + payload_len + CRC_LEN,
                            ConstSource(crc_bytes), 0, priority))
        cursor = start + HEADER_LEN + payload_len + CRC_LEN
        if record:
            payload_source.restart()
            specs.append((start, payload_len, payload_source))
        return start

    # A：小好帧，64B
    add_frame(1, PayloadSource(rng_seed, 64)); rng_seed += 1
    # B：8MiB 坏 CRC 帧
    b_start = add_frame(2, PayloadSource(rng_seed, 8 * 1024 * 1024),
                        bad_crc=True, record=False)
    rng_seed += 1

    # C：起点相对 B 为 4MiB-1 的跨尾好帧；载荷取最大合法偶值 8MiB
    c_payload = 8 * 1024 * 1024
    c_start = b_start + 4 * 1024 * 1024 - 1
    c_src = PayloadSource(rng_seed, c_payload); rng_seed += 1
    c_header = MAGIC + struct.pack("<I", c_payload)
    c_crc = struct.pack("<I", _frame_crc(c_header, c_src))
    c_prio = 3
    pieces.append(Piece(c_start, c_start + HEADER_LEN,
                        ConstSource(c_header), 0, c_prio))
    pieces.append(Piece(c_start + HEADER_LEN,
                        c_start + HEADER_LEN + c_payload,
                        c_src, 0, c_prio))
    pieces.append(Piece(c_start + HEADER_LEN + c_payload,
                        c_start + HEADER_LEN + c_payload + CRC_LEN,
                        ConstSource(c_crc), 0, c_prio))
    c_end = c_start + HEADER_LEN + c_payload + CRC_LEN
    c_src.restart()
    specs.append((c_start, c_payload, c_src))
    cursor = max(cursor, c_end)

    # D：8MiB 好帧，内嵌完整小帧（内载荷 64B，位于载荷偏移 64）
    d_start = cursor
    inner_payload = PayloadSource(rng_seed, 64); rng_seed += 1
    inner_header = MAGIC + struct.pack("<I", 64)
    inner_crc = struct.pack("<I", _frame_crc(inner_header, inner_payload))
    # 完整内嵌帧 = 头 + 载荷 + CRC，整体替换 D 载荷内 76 字节
    inner_full = (inner_header
                  + _drain(inner_payload)
                  + inner_crc)
    d_src = DPayloadSource(rng_seed, 8 * 1024 * 1024, inner_full)
    rng_seed += 1
    add_frame(4, d_src)

    # E：小好帧，80B
    add_frame(5, PayloadSource(rng_seed, 80))

    pieces = _overlay_merge(pieces)
    for p in pieces:
        p.source.restart()
    return pieces, specs


def _drain(source):
    out = bytearray()
    remaining = source.length
    while remaining:
        block = source.read(min(IO_BLOCK, remaining))
        out.extend(block)
        remaining -= len(block)
    return bytes(out)


def _overlay_merge(pieces):
    """在所有区间端点处做原子切分；每段取 priority 最高的覆盖者。"""
    bounds = sorted({p.start for p in pieces} | {p.end for p in pieces})
    out = []
    for l, r in zip(bounds, bounds[1:]):
        if l >= r:
            continue
        winner = None
        for p in pieces:
            if p.start <= l and r <= p.end:
                if winner is None or p.priority > winner.priority:
                    winner = p
        if winner is None:
            raise RuntimeError("uncovered stream region [%d,%d)" % (l, r))
        out.append(Piece(l, r, winner.source,
                         winner.local + (l - winner.start), winner.priority))
    return out


def stream_chunks(pieces, min_chunk=4096, max_chunk=32 * 1024):
    rng = random.Random(SEED ^ 0x5EED)
    total = pieces[-1].end
    pos = 0
    idx = 0
    while pos < total:
        n = min(rng.randint(min_chunk, max_chunk), total - pos)
        want = n
        out = bytearray()
        while want:
            while pieces[idx].end <= pos:
                idx += 1
            p = pieces[idx]
            avail = p.end - pos
            take = min(want, avail)
            local = pos - p.start + p.local
            data = p.source.read(take)
            if len(data) != take:
                raise RuntimeError("piece source underrun")
            out.extend(data)
            pos += take
            want -= take
        yield bytes(out)


def expected_layout():
    """供核验使用的确定性布局（不经过 merge，直接按构造参数计算）。"""
    a_payload = 64
    a_start = 0
    b_start = a_start + HEADER_LEN + a_payload + CRC_LEN
    c_start = b_start + 4 * 1024 * 1024 - 1
    c_payload = 8 * 1024 * 1024
    d_start = c_start + HEADER_LEN + c_payload + CRC_LEN
    inner_abs = d_start + HEADER_LEN + DPayloadSource.INNER_OFFSET
    e_start = d_start + HEADER_LEN + 8 * 1024 * 1024 + CRC_LEN
    e_payload = 80
    return {
        "A": (a_start, a_payload),
        "B": (b_start, 8 * 1024 * 1024),
        "C": (c_start, c_payload),
        "D": (d_start, 8 * 1024 * 1024),
        "inner": (inner_abs, 64),
        "E": (e_start, e_payload),
    }
