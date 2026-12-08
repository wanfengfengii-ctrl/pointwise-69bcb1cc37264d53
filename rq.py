"""RQ01 帧流在线复收器。

设计要点：
- feed 的每个分片原样写入会话目录下 spool/ 的独立小文件（内存盘），
  Python 进程内任何时刻只持有 <=32KiB 的读取视图，不缓存整流。
- 扫描器按 32KiB 块在 spool 上推进，块间保留 3 字节重叠以跨块找魔数；
  候选帧未定资格前，其起点之前的 spool 予以保留，定资格后立即释放。
- 定资格的好帧把载荷转存到 frames/（题目允许的“正式可读原载荷”一份），
  spool 中对应字节随即归入可回收范围。
"""

import os
import sys
import array
import struct
import zlib
from bisect import bisect_left
from collections import deque

MAGIC = b"RQ01"
MAGIC_LEN = 4
LEN_FIELD_LEN = 4
HEADER_LEN = MAGIC_LEN + LEN_FIELD_LEN          # 8
CRC_LEN = 4
MIN_PAYLOAD = 2
MAX_PAYLOAD = 8 * 1024 * 1024                    # 8 MiB
MAX_CHUNK = 32 * 1024                            # feed 分片上限 32 KiB
IO_BLOCK = 32 * 1024                             # 所有回读块 <=32 KiB
OVERLAP = MAGIC_LEN - 1                          # 块间重叠 3 字节


class _Record:
    __slots__ = ("start", "end", "samples", "ptp", "payload_name")

    def __init__(self, start, end, samples, ptp, payload_name):
        self.start = start
        self.end = end
        self.samples = samples
        self.ptp = ptp
        self.payload_name = payload_name


class Session:
    def __init__(self, directory):
        self._dir = os.path.abspath(directory)
        self._spool_dir = os.path.join(self._dir, "spool")
        self._frame_dir = os.path.join(self._dir, "frames")
        os.makedirs(self._spool_dir, exist_ok=True)
        os.makedirs(self._frame_dir, exist_ok=True)

        self._written = 0                 # 原流已接收字节总数
        self._finished = False
        self._seg_seq = 0
        self._frame_seq = 0
        # deque 项: (绝对起点, 路径, 长度)
        self._segments = deque()
        # 候选帧: start -> 载荷长度
        self._pending = {}
        # 已定资格好帧，按 start 升序、互不重叠
        self._records = []
        self._scan_pos = 0

    # ------------------------------------------------------------------ 入流
    def feed(self, chunk):
        if self._finished:
            raise ValueError("session already finished")
        if not isinstance(chunk, (bytes, bytearray)):
            raise TypeError("chunk must be bytes or bytearray")
        if len(chunk) > MAX_CHUNK:
            raise ValueError("chunk exceeds 32 KiB")
        if len(chunk) == 0:
            return                        # 空片忽略
        path = os.path.join(self._spool_dir, "s%08d" % self._seg_seq)
        self._seg_seq += 1
        with open(path, "wb") as f:
            f.write(chunk)
        self._segments.append((self._written, path, len(chunk)))
        self._written += len(chunk)
        self._process()

    def finish(self):
        if self._finished:
            return                       # 重复调用无效
        self._finished = True
        self._process()

    # ------------------------------------------------------------------ 查询
    def records(self):
        """升序返回 (start, end, 样点数, 峰峰值) 元组列表。"""
        return [(r.start, r.end, r.samples, r.ptp) for r in self._records]

    def read(self, start, offset, n):
        if not isinstance(start, int) or not isinstance(offset, int) \
                or not isinstance(n, int):
            raise ValueError("start/offset/n must be integers")
        if offset < 0 or n < 0 or n > MAX_CHUNK:
            raise ValueError("bad offset or n")
        idx = bisect_left(self._records, start, key=lambda r: r.start)
        if idx >= len(self._records) or self._records[idx].start != start:
            raise ValueError("unknown frame start")
        rec = self._records[idx]
        payload_len = rec.end - rec.start - HEADER_LEN - CRC_LEN
        if offset > payload_len or offset + n > payload_len:
            raise ValueError("read out of payload range")
        if n == 0:
            return b""
        path = os.path.join(self._frame_dir, rec.payload_name)
        with open(path, "rb") as f:
            f.seek(offset)
            data = f.read(n)
        if len(data) != n:
            raise ValueError("short read")
        return data

    # ------------------------------------------------------------ spool 回读
    def _read(self, pos, n):
        """从 spool 读取原流 [pos, pos+n)，可跨分片，块 <=32KiB。

        deque 长度受 spool 预算（约 8MiB/分片）约束，线性定位即可；
        各调用方均为顺序前向读取。
        """
        if n <= 0:
            return b""
        out = bytearray()
        cur = pos
        while len(out) < n:
            seg = None
            for entry in self._segments:
                s_start, _p, s_size = entry
                if s_start <= cur < s_start + s_size:
                    seg = entry
                    break
                if s_start > cur:
                    break
            if seg is None:
                raise RuntimeError("spool byte %d no longer available" % cur)
            s_start, s_path, s_size = seg
            want = min(n - len(out), s_start + s_size - cur)
            with open(s_path, "rb") as f:
                f.seek(cur - s_start)
                chunk = f.read(want)
            if len(chunk) != want:
                raise RuntimeError("short spool read")
            out.extend(chunk)
            cur += want
        return bytes(out)

    def _prune(self):
        """释放 retain 之前的完整 spool 分片；拒收帧不占字节。

        retain = 仍需读取的最左字节（扫描前沿与最早未决候选起点的较小者）。
        只有整段都位于 retain 左侧（seg_end <= retain）才可删除；
        跨在 retain 上及其右侧的分片一律保留。
        """
        retain = self._scan_pos
        if self._pending:
            retain = min(retain, min(self._pending))
        while self._segments:
            s_start, s_path, s_size = self._segments[0]
            if s_start + s_size <= retain:
                self._segments.popleft()
                try:
                    os.unlink(s_path)
                except FileNotFoundError:
                    pass
            else:
                break

    # ------------------------------------------------------------ 主处理循环
    def _process(self):
        # 先把当前可见的全部候选扫描入 pending，再按起点顺序裁决：
        # 这样“早起重叠候选未决则后帧不入档”与“流末截断后后帧可收”都成立。
        while self._scan_block():
            pass
        while True:
            changed = self._decide_pending()
            self._prune()
            # 裁决可能释放跨度/推进保留点，继续扫描新暴露区域
            progressed = False
            while self._scan_block():
                progressed = True
            self._prune()
            if not changed and not progressed:
                return

    def _scan_block(self):
        pos = self._scan_pos
        stop = self._written
        if pos >= stop:
            return False
        if stop - pos < MAGIC_LEN and not self._finished:
            return False
        n = min(IO_BLOCK, stop - pos)
        view = self._read(pos, n)
        # pos 可能较上一块前移 OVERLAP 字节；搜索绝对位置不得回退
        min_abs = max(self._scan_pos, pos)
        search_from = max(0, min_abs - pos)
        added = False
        while True:
            i = view.find(MAGIC, search_from)
            if i < 0:
                break
            abs_start = pos + i
            if abs_start + HEADER_LEN > self._written:
                # 头部不完整（含跨块魔数）
                if self._finished:
                    # 流末截断：不可能再有后续字节，魔数按无效处理继续向后
                    search_from = i + 1
                    continue
                if abs_start > pos:
                    self._scan_pos = abs_start
                    return True
                return added
            (payload_len,) = struct.unpack_from(
                "<I", view, i + MAGIC_LEN)
            if (payload_len < MIN_PAYLOAD
                    or payload_len > MAX_PAYLOAD
                    or payload_len % 2 != 0):
                search_from = i + 1      # 错长拒收，从魔数后一字节续收
                continue
            if abs_start not in self._pending:
                self._pending[abs_start] = payload_len
                added = True
            search_from = i + 1
        # 流已结束时没有“后续分片”，扫描到最后一个字节（无重叠盲区）；
        # 未结束时保留 OVERLAP 字节，防止魔数跨块。
        if self._finished:
            self._scan_pos = pos + n
        else:
            new_pos = pos + n - OVERLAP
            if new_pos <= pos and not added:
                return False
            self._scan_pos = new_pos
        return True

    def _decide_pending(self):
        changed = False
        rejected_now = set()   # 本轮已拒收的起点，不再阻塞重叠的后序候选
        for start in sorted(self._pending):
            payload_len = self._pending.get(start)
            if payload_len is None:
                continue
            end = start + HEADER_LEN + payload_len + CRC_LEN
            if end > self._written:
                if self._finished:
                    # 流末截断：拒收，不占字节，后续候选继续裁决
                    del self._pending[start]
                    rejected_now.add(start)
                    changed = True
                    continue
                # 未到齐：跳过，但不阻碍无冲突的后序候选
                continue
            kind = self._conflict_kind(start, end, rejected_now)
            if kind == "accepted":
                # 起头/跨度落入已定好帧：该候选永远不可能入档，删除
                del self._pending[start]
                rejected_now.add(start)
                changed = True
                continue
            if kind == "earlier-pending":
                if self._finished:
                    # 更早候选在流末同样会被截断拒收；本帧保留到它被处理后
                    # 再裁决，故这里仅跳过
                    continue
                # 早起重叠候选未决：后帧不入档，但保持候选资格等待
                continue
            if not self._crc_ok(start, end):
                del self._pending[start]
                rejected_now.add(start)
                changed = True
                continue
            self._accept(start, end, payload_len)
            del self._pending[start]
            changed = True
            # 新好帧独占跨度：剔除所有与之重叠的在途候选
            for t in list(self._pending):
                t_end = t + HEADER_LEN + self._pending[t] + CRC_LEN
                if not (t_end <= start or t >= end):
                    del self._pending[t]
        return changed

    def _conflict_kind(self, start, end, rejected_now):
        """返回 'accepted'（与好帧重叠）/ 'earlier-pending'（与更早未决重叠）/ None。"""
        for rec in self._records:
            if not (end <= rec.start or start >= rec.end):
                return "accepted"
        for t in sorted(self._pending):
            if t >= start:
                break
            if t in rejected_now:
                continue                 # 本轮已拒，不再构成阻塞
            t_len = self._pending[t]
            t_end = t + HEADER_LEN + t_len + CRC_LEN
            if not (end <= t or start >= t_end):
                return "earlier-pending"
        return None

    def _crc_ok(self, start, end):
        crc = 0
        pos = start
        body_end = end - CRC_LEN
        while pos < body_end:
            block = self._read(pos, min(IO_BLOCK, body_end - pos))
            crc = zlib.crc32(block, crc)
            pos += len(block)
        (stored,) = struct.unpack("<I", self._read(end - CRC_LEN, CRC_LEN))
        return (crc & 0xFFFFFFFF) == stored

    def _accept(self, start, end, payload_len):
        name = "f%08d.bin" % self._frame_seq
        self._frame_seq += 1
        path = os.path.join(self._frame_dir, name)
        lo = 32767
        hi = -32768
        samples = 0
        pos = start + HEADER_LEN
        payload_end = end - CRC_LEN
        need_bswap = sys.byteorder != "little"   # 样点为小端 i16
        with open(path, "wb") as out:
            while pos < payload_end:
                block = self._read(pos, min(IO_BLOCK, payload_end - pos))
                out.write(block)
                arr = array.array("h")
                arr.frombytes(block)
                if need_bswap:
                    arr.byteswap()
                b_lo = min(arr)
                b_hi = max(arr)
                if b_lo < lo:
                    lo = b_lo
                if b_hi > hi:
                    hi = b_hi
                samples += len(arr)
                pos += len(block)
        if samples == 0:
            lo = hi = 0
        rec = _Record(start, end, samples, hi - lo, name)
        idx = bisect_left(self._records, start, key=lambda r: r.start)
        self._records.insert(idx, rec)


def open_session(directory):
    """在（内存盘上的）空目录开班。"""
    return Session(directory)
