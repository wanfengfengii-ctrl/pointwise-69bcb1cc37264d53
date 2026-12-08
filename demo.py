"""业务演示：种子 7139 全场景在线复收，打印入档结果与预算占用。"""

import os
import shutil
import sys
import tempfile
import tracemalloc

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rq
import streamgen as sg

SPOOL_BUDGET = 8 * 1024 * 1024 + 128 * 1024


def human(n):
    for unit in ("B", "KiB", "MiB"):
        if n < 1024 or unit == "MiB":
            return "%.2f%s" % (n, unit)
        n /= 1024.0


def main():
    root = tempfile.mkdtemp(prefix="rq_demo_", dir="/dev/shm")
    try:
        pieces, specs = sg.build_pieces()
        layout = sg.expected_layout()
        session_dir = os.path.join(root, "session")
        os.makedirs(session_dir)
        sess = rq.open_session(session_dir)

        tracemalloc.start()
        tracemalloc.reset_peak()
        peak_spool = 0
        chunks = 0
        for chunk in sg.stream_chunks(pieces):
            assert len(chunk) <= 32 * 1024
            sess.feed(chunk)
            chunks += 1
            peak_spool = max(
                peak_spool,
                sum(os.path.getsize(os.path.join(session_dir, "spool", f))
                    for f in os.listdir(os.path.join(session_dir, "spool"))))
        _, heap_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        sess.finish()

        print("种子 %d 流复收完成：%d 个 <=32KiB 分片" % (sg.SEED, chunks))
        print("tracemalloc 备料后峰值增量: %s（预算 2MiB）"
              % human(heap_peak))
        print("spool 逻辑峰值: %s（预算 8MiB+128KiB）" % human(peak_spool))
        print()
        print("%-6s %12s %12s %10s %8s" %
              ("帧", "start", "end", "样点数", "峰峰值"))
        names = ["A", "C", "D", "E"]
        for (start, payload_len, _src), name in zip(specs, names):
            rec = next(r for r in sess.records() if r[0] == start)
            print("%-6s %12d %12d %10d %8d" %
                  (name, rec[0], rec[1], rec[2], rec[3]))

        # 坏帧 B 与 D 的内嵌帧均不在档
        accepted = {r[0] for r in sess.records()}
        assert layout["B"][0] not in accepted, "坏 CRC 帧不应入档"
        assert layout["inner"][0] not in accepted, "好帧内嵌帧不应单独入档"
        # 抽查 read 回读
        head = sess.read(specs[0][0], 0, 16)
        assert len(head) == 16
        print()
        print("坏 CRC 帧 B 与 D 内嵌帧均被排除；read 抽查 16B 正常。")
        return 0
    finally:
        shutil.rmtree(root)


if __name__ == "__main__":
    sys.exit(main())
