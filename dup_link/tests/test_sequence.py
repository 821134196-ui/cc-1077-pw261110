"""窗口辨认数学的穷举测试（不依赖仿真场景）。"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sequence import MOD, WINDOW, resolve_wire


def test_each_window_position_has_unique_mapping():
    """对每个 rcv_nxt，窗口内 2W+1 个绝对序号映射到互不相同的 wire。"""
    for rcv_nxt in range(3 * MOD):
        seen_wire = {}
        for x in range(rcv_nxt - WINDOW, rcv_nxt + WINDOW + 1):
            wire = x % MOD
            assert wire not in seen_wire, f"窗口内 wire 冲突 at rcv_nxt={rcv_nxt}"
            seen_wire[wire] = x
            # 还原必须回到自身
            assert resolve_wire(wire, rcv_nxt) == x
        # 窗口只覆盖 2W+1 个编号；其余 wire 必须无法辨认
        for wire in range(MOD):
            if wire not in seen_wire:
                assert resolve_wire(wire, rcv_nxt) is None


def test_wraparound_old_frame_rejected_outside_window():
    """回绕旧帧：一旦与 rcv_nxt 的距离超过 W，窗口内不存在同余候选。"""
    # rcv_nxt=8（刚回绕），旧帧 seq=0，wire=0；新帧 seq=8 的 wire 也是 0
    assert resolve_wire(0, 8) == 8            # 窗口里是新帧 8
    assert (0 - 8) % MOD == 0                 # 旧帧 0 与新帧 8 同 wire
    # 旧帧 0 相对 rcv_nxt 距离为 8 > W，故无法再被窗口辨认（只能解析为新帧）
    assert resolve_wire(0, 8) != 0
    # 回绕初期（rcv_nxt 尚小），滞留旧帧仍在窗口内，可被正确还原为旧序号
    assert resolve_wire(0 % MOD, 2) == 0


def test_forward_overflow_rejected():
    """超出前向窗口的过远帧同样无法辨认。"""
    rcv_nxt = 5
    far = rcv_nxt + WINDOW + 1
    assert resolve_wire(far % MOD, rcv_nxt) is None


def test_in_window_reordering_resolves():
    """乱序窗口内任意位置的帧都能唯一还原，跨越 MOD 边界亦然。"""
    for rcv_nxt in (7, 8, 9):
        for delta in range(-WINDOW, WINDOW + 1):
            x = rcv_nxt + delta
            assert resolve_wire(x % MOD, rcv_nxt) == x


def test_invalid_config_rejected():
    try:
        resolve_wire(0, 0, mod=8, w=4)   # 2W == MOD，编号不唯一
    except ValueError:
        pass
    else:
        raise AssertionError("2W >= MOD 必须被拒绝")


if __name__ == "__main__":
    test_each_window_position_has_unique_mapping()
    test_wraparound_old_frame_rejected_outside_window()
    test_forward_overflow_rejected()
    test_in_window_reordering_resolves()
    test_invalid_config_rejected()
    print("窗口数学穷举测试全部通过")
