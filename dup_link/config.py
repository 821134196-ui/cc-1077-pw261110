"""固定延迟表 / 中断表 / 丢帧表：两个确定性场景。

全部参数集中在此，仿真过程不引入任何随机性，复现结果逐字节一致。
时间单位为任意统一单位（可理解为 ms）。

- healthy   ：短中断 + 另一路可靠，机制正确运转，全部核对项应为 PASS。
- adversarial：单路径长滞留，旧帧寿命突破 MOD-W 的协议寿命边界，
              必然出现“无候选拒绝 / 安全别名重复 / 幻影帧”三类可预测结果。
"""

from sequence import MOD, WINDOW

N_FRAMES = 17          # 发送 0..16，其中 8..16 是回绕后的新帧
FRAME_INTERVAL = 1.0   # 应用每隔 1 个时间单位产生一帧
FLUSH_PERIOD = 2.0     # 接收端每 2 个时间单位压缩一次 ACK
RUN_UNTIL = 60.0

# 两个场景共用的显式 ACK 丢帧表：(ACK 回传路径, 冲刷序号) -> 丢弃。
# 验证 ACK 压缩——后续快照携带完整状态，单次丢失可被下一份快照覆盖。
ACK_DROPS = {
    (0, 1),    # P0 上第 1 次冲刷的 ACK 丢失
    (1, 3),    # P1 上第 3 次冲刷的 ACK 丢失
}

SCENARIOS = {
    "healthy": {
        "desc": "健康场景：短中断、双路互补，全部核对项通过",
        "paths": {
            0: {
                "name": "P0",
                "delay": 4.0,
                # 中断覆盖帧 6..8，恢复后延迟 2 涌出，滞留帧仍在接收窗口内
                "outages": [(6.0, 9.0)],
                "release_delay": 2.0,
                "flush_period": 2.0,
            },
            1: {
                "name": "P1",
                "delay": 3.0,
                "outages": [(10.0, 13.0)],
                "release_delay": 0.0,
                "flush_period": 2.0,
            },
        },
        # 复制窗口覆盖两段中断，中断期帧走双路
        "dup_windows": [(6.0, 13.0)],
        # 少量丢帧：每个丢帧都有另一路副本兜底，不阻塞按序交付
        "data_drops": {(0, 12), (1, 7), (1, 11)},
        "ack_drops": dict(ACK_DROPS),
        "expect_violations": False,
    },

    "adversarial": {
        "desc": "对抗场景：P0 长滞留突破 MOD-W 寿命边界，暴露拒绝/重复/幻影",
        # 放大窗口以容纳 P1 连续交付产生的全部乱序槽位，使 rcv_nxt 干净推进到 17；
        # 2W=10 < MOD=16 的辨认唯一性前提仍然成立
        "mod": 16,
        "window": 5,
        "paths": {
            0: {
                "name": "P0",
                "delay": 4.0,
                # 短中断只覆盖帧 10 的发送时刻，P0 仅滞留帧 10；
                # 其余时间两路健康，rcv_nxt 由双路正常推进到 17
                "outages": [(9.5, 10.5)],
                # 滞留队列（含显式注入帧 14）统一在此刻释放，再走排干延迟
                "release_at": 14.5,
                "release_delay": 13.0,
                "flush_period": 2.0,
            },
            1: {
                "name": "P1",
                "delay": 3.0,
                "outages": [],
                "release_delay": 0.0,
                "flush_period": 2.0,
            },
        },
        # 固定主路径：P0 中断不透明，帧 10（P0 主序号）照常发往 P0 并滞留；
        # 复制窗口提前到中断前，使帧 9..15 双发，帧 10 同时有 P1 副本保交付
        "routing": "fixed-primary",
        "dup_windows": [(9.0, 16.0)],
        # 恢复后 P0 的丢帧，不污染滞留集合
        "data_drops": {(0, 13), (0, 15)},
        "ack_drops": dict(ACK_DROPS),
        # 显式滞留注入：(路径, 帧序号) -> 强制该副本进入恢复队列，与中断滞留同排干。
        # 帧 14 经 P0 的副本被压到 t=31.5，rcv_nxt=17 时其 wire=14 别名到窗口内
        # 已被真帧占用的序号 14 -> 安全别名重复（与拒绝、幻影形成完整三分对照）。
        "forced_hold": {(0, 14)},
        # 帧 10 于 t=10 中断滞留、帧 14 于 t=14 显式滞留；统一在 t=14.5 释放，
        # 经排干 13 + 延迟 4 = t=31.5 涌出，此时 rcv_nxt=17、窗口[12,22]：
        #   旧帧10 wire=10 -> 窗口内无同余候选（10、26 均不在窗内）= 拒绝
        #   旧帧14 wire=14 -> 别名 14，槽位已被真帧占用 = 安全别名重复
        "stale_frames": [10, 14],
        "expect": {
            "stale_frames": [10, 14],
            "reject_wires": [10],
            "alias_dup_wires": [14],
            # 注入旧帧 2(wire=2)，rcv_nxt=17 时窗口[12,22]内同余候选为 18
            "phantom_pairs": [(2, 18)],
        },
        # 幻影注入实验：rcv_nxt=17 时手工注入一个年龄超 MOD-W 的旧帧 2(wire=2)，
        # 其别名 18 落在窗口[12,22]且槽位空闲（真实空间只到 16）-> 必然误认成 18。
        # 这证明纯接收端无法区分“旧帧 2”与“新帧 18”，防御只能在发送端寿命约束。
        "phantom_injection": {"at_time": 30.0, "path": 0, "true_seq": 2},
        "expect_violations": True,
    },
}
