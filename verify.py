"""RQ01 复收器全量核验：契约、场景、内存/磁盘预算。失败一律非零退出。"""

import os
import shutil
import struct
import sys
import tempfile
import tracemalloc
import array

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rq
import streamgen as sg

SPOOL_BUDGET = 8 * 1024 * 1024 + 128 * 1024
MAGIC = b"RQ01"
HEADER_LEN = 8
CRC_LEN = 4
MAX_CHUNK = 32 * 1024

_failures = []


def check(cond, msg):
    if cond:
        print("  ok:", msg)
    else:
        _failures.append(msg)
        print("FAIL:", msg)


def fresh_session(root):
    d = tempfile.mkdtemp(prefix="rq_", dir=root)
    return rq.open_session(d), d


def spool_bytes(session_dir):
    total = 0
    spool = os.path.join(session_dir, "spool")
    for name in os.listdir(spool):
        total += os.path.getsize(os.path.join(spool, name))
    return total


def expected_ptp(source, payload_len):
    source.restart()
    lo, hi = 32767, -32768
    remaining = payload_len
    while remaining:
        block = source.read(min(MAX_CHUNK, remaining))
        arr = array.array("h")
        arr.frombytes(block)
        lo = min(lo, min(arr))
        hi = max(hi, max(arr))
        remaining -= len(block)
    return hi - lo, payload_len // 2


def make_frame(payload, bad_crc=False, bad_magic=False, bad_len=None):
    magic = b"XXXX" if bad_magic else MAGIC
    length = bad_len if bad_len is not None else len(payload)
    header = magic + struct.pack("<I", length)
    import zlib
    crc = zlib.crc32(header + payload) & 0xFFFFFFFF
    if bad_crc:
        crc ^= 0xDEADBEEF
    return header + payload + struct.pack("<I", crc)


def main():
    root = tempfile.mkdtemp(prefix="rq_root_", dir="/dev/shm")
    print("work root:", root)

    # ------------------------------------------------------------- 主场景
    print("[main] 种子 7139 主场景（含坏尾/跨尾/内嵌/小帧）")
    pieces, specs = sg.build_pieces()
    layout = sg.expected_layout()
    sess, sdir = fresh_session(root)

    tracemalloc.start()
    tracemalloc.reset_peak()
    peak_spool = 0
    # 空片忽略（开班即试）
    sess.feed(b"")
    for chunk in sg.stream_chunks(pieces):
        sess.feed(chunk)
        peak_spool = max(peak_spool, spool_bytes(sdir))
        if peak_spool > SPOOL_BUDGET:
            check(False, "spool 峰值超过 8MiB+128KiB: %d" % peak_spool)
            break
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    sess.finish()

    check(peak <= 2 * 1024 * 1024,
          "tracemalloc 备料后峰值增量 %.1f KiB <= 2 MiB" % (peak / 1024))
    check(peak_spool <= SPOOL_BUDGET,
          "spool 逻辑峰值 %.2f MiB <= 8 MiB+128 KiB" % (peak_spool / 2**20))
    check(spool_bytes(sdir) == 0, "定资格后 spool 全部释放")

    recs = sess.records()
    check(len(recs) == 4, "好帧恰好 4 帧（坏 CRC 帧 B 与内嵌帧均不入档）")
    check([r[0] for r in recs] == sorted(r[0] for r in recs),
          "records 按 start 升序")

    names = ["A", "C", "D", "E"]
    for (start, payload_len, source), name in zip(specs, names):
        exp_start, exp_len = layout[name]
        check(start == exp_start and payload_len == exp_len,
              "%s 起点/载荷长 = (%d, %d)" % (name, start, payload_len))
        rec = next((r for r in recs if r[0] == start), None)
        check(rec is not None, "%s 在 records 中" % name)
        if rec is None:
            continue
        check(rec[1] == start + HEADER_LEN + payload_len + CRC_LEN,
              "%s end 正确" % name)
        eptp, esamples = expected_ptp(source, payload_len)
        check(rec[2] == esamples and rec[3] == eptp,
              "%s 样点数 %d、峰峰值 %d" % (name, esamples, eptp))

        # 原载荷回读：<=32KiB/片，流式逐片与源对比
        source.restart()
        off = 0
        while off < payload_len:
            n = min(MAX_CHUNK, payload_len - off)
            got = sess.read(start, off, n)
            want = source.read(n)
            check(got == want, "%s 载荷回读 @%d (%dB)" % (name, off, n))
            off += n
        check(sess.read(start, payload_len, 0) == b"", "%s 零长度回读" % name)

    # C 相对 B 的位置关系与跨尾体量
    b_start, b_len = layout["B"]
    c_start, c_len = layout["C"]
    c_end = c_start + HEADER_LEN + c_len + CRC_LEN
    b_end = b_start + HEADER_LEN + b_len + CRC_LEN
    check(c_start == b_start + 4 * 1024 * 1024 - 1,
          "C 起点相对 B 起点为 4MiB-1")
    check(c_end - b_end == 4 * 1024 * 1024 - 1,
          "C 越过 B 尾 4MiB-1（8MiB 最大合法偶载荷下的跨尾量；"
          "精确 8MiB 跨尾与偶数/上限硬约束冲突）")

    # read 错误契约
    a_start = layout["A"][0]
    a_len = layout["A"][1]
    def expect_value_error(fn, label):
        try:
            fn()
        except ValueError:
            check(True, label + " 抛 ValueError")
        else:
            check(False, label + " 应抛 ValueError")

    expect_value_error(lambda: sess.read(123456789, 0, 4), "未知帧 read")
    expect_value_error(lambda: sess.read(a_start, -1, 4), "负 offset")
    expect_value_error(lambda: sess.read(a_start, 0, -1), "负 n")
    expect_value_error(lambda: sess.read(a_start, 0, MAX_CHUNK + 1),
                       "n>32KiB")
    expect_value_error(lambda: sess.read(a_start, a_len, 1), "越界 read")

    # finish 重复无效；之后 feed 抛 ValueError
    try:
        sess.finish()
        check(True, "重复 finish 无效但不报错")
    except ValueError:
        check(False, "重复 finish 应被忽略而非抛错")
    expect_value_error(lambda: sess.feed(b"0"), "finish 后 feed 抛 ValueError")
    expect_value_error(lambda: sess.feed(b""), "finish 后空 feed 同样拒绝")

    # 查询不推进、坏件不改旧档：再开一个会话中途查询
    s2, d2 = fresh_session(root)
    good = make_frame(os.urandom(16))
    s2.feed(good)
    mid_recs = s2.records()
    # 截断帧（流末不完整）
    s2.feed(b"RQ01" + struct.pack("<I", 100) + b"\x00" * 10)
    check(s2.records() == mid_recs, "截断拒收且不改旧档")
    s2.finish()
    check(s2.records() == mid_recs, "finish 后截断仍不归档")

    # ------------------------------------------------------------- 小组件
    print("[mini] 坏魔数/错长/坏CRC/重叠/分片边界")
    s3, _ = fresh_session(root)
    p1 = os.urandom(8)
    p2 = os.urandom(8)
    f_good = make_frame(p1)
    f_bad_magic = make_frame(p2, bad_magic=True)
    f_bad_crc = make_frame(p2, bad_crc=True)
    f_bad_len = make_frame(b"\x00" * 4, bad_len=3)   # 奇数长度
    stream = f_bad_magic + f_good + f_bad_crc + f_bad_len
    # 以非整帧的 13 字节分片喂入，强制跨片
    for i in range(0, len(stream), 13):
        s3.feed(stream[i:i + 13])
    s3.finish()
    check(len(s3.records()) == 1, "仅 1 个好帧入档")
    (rs, re_, rn, rptp) = s3.records()[0]
    check(rs == len(f_bad_magic)
          and re_ == rs + len(f_good), "好帧独占原流跨度")
    check(rn == 4, "样点数 = 载荷/2")

    # 超长分片
    try:
        s3.feed(b"x" * (MAX_CHUNK + 1))
        check(False, "超 32KiB 分片应拒绝")
    except ValueError:
        check(True, "超 32KiB 分片抛 ValueError")

    # 重叠候选：后帧起头落在前未决帧跨度内，前帧坏 CRC 后后帧仍可入档
    s4, _ = fresh_session(root)
    pa = os.urandom(32)
    frame_a_bad = make_frame(pa, bad_crc=True)
    pb = os.urandom(16)
    frame_b = make_frame(pb)
    # frame_b 的魔数嵌入 frame_a_bad 载荷第 4 字节位置
    merged = (frame_a_bad[: HEADER_LEN + 4] + frame_b
              + frame_a_bad[HEADER_LEN + 4 + len(frame_b):])
    s4.feed(merged)
    s4.finish()
    recs4 = s4.records()
    check(len(recs4) == 1 and recs4[0][0] == HEADER_LEN + 4,
          "重叠候选：前帧坏 CRC 后，后帧正常入档且保留原跨度")
    # 回读内容与 pb 一致
    check(s4.read(recs4[0][0], 0, len(pb)) == pb, "重叠好帧载荷可回读")

    # 截断的合法头：feed 阶段未决、finish 后拒收不占字节
    s5, d5 = fresh_session(root)
    s5.feed(make_frame(os.urandom(10))[: 12])
    check(s5.records() == [], "未到齐帧不可查")
    s5.finish()
    check(s5.records() == [], "流末截断拒收")
    check(spool_bytes(d5) == 0, "截断帧 spool 已释放")

    # frames 目录总量 = 各好帧载荷之和（正式一份）
    frame_total = 0
    fdir = os.path.join(sdir, "frames")
    for name in os.listdir(fdir):
        frame_total += os.path.getsize(os.path.join(fdir, name))
    check(frame_total == sum(p for _, p, _ in specs),
          "frames 仅保留正式载荷一份，共 %d 字节" % frame_total)

    shutil.rmtree(root)
    print()
    if _failures:
        print("核验失败 %d 项:" % len(_failures))
        for m in _failures:
            print(" -", m)
        return 1
    print("全部核验通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
