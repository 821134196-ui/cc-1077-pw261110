"""双链路发送 / 确认事件驱动仿真。

角色：
- Sender：按 dup_windows 决定单路发送还是双路复制；依据 ACK 快照里的
  逐路径接收集合估算各路径丢包。
- Receiver：只用线上的有限位编号 + rcv_nxt 做窗口辨认；去重后按序交付
  应用；周期性把完整状态压缩进 ACK 快照，经两条回传路径发出。
- 网络：固定延迟、中断区间（中断期入队，恢复点经 release_delay 后 FIFO 涌出）、
  显式丢帧表。

事件携带真实绝对序号仅用于事后核对与幻影帧检测，接收端辨认逻辑只能读到
wire 字段——这正是有限位编号协议的真实信息边界。
"""

import heapq

from config import N_FRAMES, FRAME_INTERVAL, FLUSH_PERIOD, RUN_UNTIL
from sequence import MOD as DEFAULT_MOD, WINDOW as DEFAULT_W, resolve_wire


def in_any(now, windows):
    return any(lo <= now < hi for lo, hi in windows)


class Path:
    """一条单向路径：数据和 ACK 共用延迟与中断表。"""

    def __init__(self, pid, cfg):
        self.pid = pid
        self.name = cfg["name"]
        self.delay = cfg["delay"]
        self.release_at = cfg.get("release_at")
        self.release_delay = cfg.get("release_delay", 0.0)
        self.outages = cfg["outages"]
        self.held = []          # 中断期滞留的数据帧
        self.held_ack = []      # 中断期滞留的 ACK
        # 地面真值统计
        self.offered = set()
        self.dropped = set()

    def is_down(self, now):
        return in_any(now, self.outages)


class Sender:
    def __init__(self, sim):
        self.sim = sim
        self.acked = set()                       # 已确认的绝对序号
        self.path_sent = {0: set(), 1: set()}   # 逐路径发送集合
        # ACK 学到的“接收端经该路径收下”的集合（压缩快照取并集）
        self.est_path_acked = {0: set(), 1: set()}
        self.ack_received = 0

    def offer_frame(self, seq, now):
        wire = seq % self.sim.mod
        if in_any(now, self.sim.dup_windows):
            paths = [0, 1]
        elif self.sim.routing == "healthy-first":
            # 健康路优先：优先未中断的路径；两路都健康时按奇偶分担。
            # 中断路径在自己的主序号帧上仍会收到流量并产生滞留。
            healthy = [pid for pid, p in self.sim.paths.items()
                       if not p.is_down(now)]
            paths = healthy if len(healthy) == 1 else [seq % 2]
        else:
            # fixed-primary：中断对发送端不透明，固定奇偶主路径，帧在中断路径滞留
            paths = [seq % 2]
        for pid in paths:
            self.path_sent[pid].add(seq)
            self.sim.send_data(pid, seq, wire, now)

    def on_ack(self, snap, now):
        self.ack_received += 1
        before = len(self.acked)
        self.acked.update(snap["acked"])
        for pid in (0, 1):
            self.est_path_acked[pid].update(snap["ingress"][pid])
        return len(self.acked) - before


class Receiver:
    def __init__(self, sim):
        self.sim = sim
        self.rcv_nxt = 0
        self.buffer = {}        # 已收下但尚不能按序交付的绝对序号 -> 载荷
        self.accepted = set()
        self.ingress = {0: set(), 1: set()}   # 每路径首次收下的序号
        self.dup_ingress = {0: set(), 1: set()}
        self.delivered = []
        self.rejects = []                     # (时刻, wire, rcv_nxt, 真实序号)
        self.reject_by_path = {0: set(), 1: set()}
        self.phantoms = []                    # (真实序号, 误认序号)
        self.phantom_by_path = {0: set(), 1: set()}
        self.n_duplicate = 0
        self.flush_count = 0
        self.max_buffer_seen = 0

    def on_data(self, pid, wire, true_seq, payload, now):
        x = resolve_wire(wire, self.rcv_nxt, mod=self.sim.mod, w=self.sim.window)
        if x is None:
            # 窗口内没有同余编号：无法辨认，拒绝（超出声明的最大乱序窗口）
            self.rejects.append((now, wire, self.rcv_nxt, true_seq))
            self.reject_by_path[pid].add(true_seq)
            self.sim.trace(f"t={now:6.2f} {self.sim.paths[pid].name} 拒绝 wire={wire} "
                           f"(真实seq={true_seq}, rcv_nxt={self.rcv_nxt}, 窗口外)")
            return "reject"
        if x in self.accepted:
            self.n_duplicate += 1
            # 与 ingress 互斥：只在“首达发生在另一路径”时计入本路径重复副本
            if x not in self.ingress[pid]:
                self.dup_ingress[pid].add(x)
            self.sim.trace(f"t={now:6.2f} {self.sim.paths[pid].name} 抑制重复 seq={x} "
                           f"(wire={wire}, 首达于另一路径)")
            return "duplicate"
        # 首次收下
        self.accepted.add(x)
        self.ingress[pid].add(x)
        self.buffer[x] = payload
        if x != true_seq:
            self.phantoms.append((true_seq, x))
            self.phantom_by_path[pid].add(true_seq)
            self.sim.trace(f"t={now:6.2f} {self.sim.paths[pid].name} 幻影帧! "
                           f"旧帧seq={true_seq}(wire={wire}) 被误认成新帧 seq={x}")
        self.sim.trace(f"t={now:6.2f} {self.sim.paths[pid].name} 收下 seq={x} (wire={wire})")
        while self.rcv_nxt in self.buffer:
            self.delivered.append(self.buffer.pop(self.rcv_nxt))
            self.rcv_nxt += 1
        self.max_buffer_seen = max(self.max_buffer_seen, len(self.buffer))
        return "accept"

    def flush_ack(self, now):
        """完整状态快照，经两条回传路径发出（ACK 压缩：不做增量）。"""
        self.flush_count += 1
        fid = self.flush_count
        snap = {
            "acked": sorted(self.accepted),
            "ingress": {p: sorted(s) for p, s in self.ingress.items()},
        }
        for pid in (0, 1):
            if (pid, fid) in self.sim.ack_drops:
                self.sim.trace(f"t={now:6.2f} ACK#{fid} 经"
                               f"{self.sim.paths[pid].name} 显式丢失")
                continue
            self.sim.send_ack(pid, fid, snap, now)
        return len(snap["acked"])


class Simulator:
    # 同刻事件次序：应用/恢复 -> 数据 -> ACK -> 冲刷
    RANK = {"app": 0, "recover": 0, "data": 1, "ack": 2, "flush": 3}

    def __init__(self, scenario):
        self.sc = scenario
        self.mod = scenario.get("mod", DEFAULT_MOD)
        self.window = scenario.get("window", DEFAULT_W)
        if 2 * self.window >= self.mod:
            raise ValueError(f"场景 {scenario.get('desc')}: 必须 2W < MOD")
        self.dup_windows = scenario["dup_windows"]
        self.routing = scenario.get("routing", "fixed-primary")
        self.data_drops = scenario["data_drops"]
        self.forced_hold = scenario.get("forced_hold", set())
        self.ack_drops = scenario["ack_drops"]
        self.paths = {pid: Path(pid, cfg) for pid, cfg in scenario["paths"].items()}
        self.sender = Sender(self)
        self.receiver = Receiver(self)
        self.heap = []
        self.now = 0.0
        self.trace_lines = []
        self.ack_snapshots = []
        self.ack_events_sent = 0
        self._tie = 0

    def trace(self, line):
        self.trace_lines.append(line)

    def schedule(self, when, kind, *payload):
        self._tie += 1
        heapq.heappush(self.heap, (when, self.RANK[kind], self._tie, kind, payload))

    # ---- 网络原语 -------------------------------------------------------
    def send_data(self, pid, seq, wire, now):
        path = self.paths[pid]
        path.offered.add(seq)
        if (pid, seq) in self.data_drops:
            path.dropped.add(seq)
            self.trace(f"t={now:6.2f} {path.name} 显式丢帧 seq={seq} (wire={wire})")
            return
        if path.is_down(now) or (pid, seq) in self.forced_hold:
            path.held.append((seq, wire, f"frame-{seq}"))
            reason = "中断滞留" if path.is_down(now) else "显式滞留注入"
            self.trace(f"t={now:6.2f} {path.name} {reason} seq={seq} (wire={wire})")
            return
        self.schedule(now + path.delay, "data", pid, wire, seq, f"frame-{seq}")

    def _release_held(self, pid, now):
        path = self.paths[pid]
        queued, path.held = path.held, []
        if not queued:
            return
        self.trace(f"t={now:6.2f} {path.name} 恢复，涌出 {len(queued)} 个滞留帧"
                   f"（排干延迟 {path.release_delay}）")
        for seq, wire, payload in queued:  # FIFO
            self.schedule(now + path.release_delay + path.delay,
                          "data", pid, wire, seq, payload)

    def send_ack(self, pid, fid, snap, now):
        path = self.paths[pid]
        self.ack_events_sent += 1
        if path.is_down(now):
            path.held_ack.append((fid, snap))
            return
        self.schedule(now + path.delay, "ack", pid, fid, snap)

    def _release_held_ack(self, pid, now):
        path = self.paths[pid]
        queued, path.held_ack = path.held_ack, []
        for fid, snap in queued:
            self.schedule(now + path.release_delay + path.delay, "ack", pid, fid, snap)

    # ---- 主循环 ---------------------------------------------------------
    def run(self):
        for seq in range(N_FRAMES):
            self.schedule(seq * FRAME_INTERVAL, "app", seq)
        for pid, path in self.paths.items():
            ends = {hi for _lo, hi in path.outages}
            for hi in ends:
                self.schedule(hi, "recover", pid)
            if path.release_at is not None and path.release_at not in ends:
                self.schedule(path.release_at, "recover", pid)
        self.schedule(FLUSH_PERIOD, "flush")
        # 幻影注入：以真实数据帧事件送入，但携带一个超寿命旧帧的 wire
        inj = self.sc.get("phantom_injection")
        if inj:
            wire = inj["true_seq"] % self.mod
            self.schedule(inj["at_time"], "data",
                          inj["path"], wire, inj["true_seq"],
                          f"frame-{inj['true_seq']}")

        while self.heap:
            now, _rank, _tie, kind, pl = heapq.heappop(self.heap)
            if now > RUN_UNTIL:
                break
            self.now = now
            if kind == "app":
                self.sender.offer_frame(pl[0], now)
            elif kind == "recover":
                self._release_held(pl[0], now)
                self._release_held_ack(pl[0], now)
            elif kind == "data":
                pid, wire, true_seq, payload = pl
                self.receiver.on_data(pid, wire, true_seq, payload, now)
            elif kind == "flush":
                self.ack_snapshots.append(self.receiver.flush_ack(now))
                self.schedule(now + FLUSH_PERIOD, "flush")
            elif kind == "ack":
                pid, fid, snap = pl
                newly = self.sender.on_ack(snap, now)
                self.trace(f"t={now:6.2f} 收到经{self.paths[pid].name} 的ACK#{fid}，"
                           f"快照{len(snap['acked'])}帧，新增确认{newly}")

    # ---- 核对 -----------------------------------------------------------
    def verify(self):
        r, s = self.receiver, self.sender
        checks = []

        def check(name, ok, detail):
            checks.append((name, ok, detail))

        # 身份正确的首达集合（剔除幻影误认序号）
        phantom_wrong_ids = {b for _a, b in r.phantoms}
        true_ingress = {p: r.ingress[p] - phantom_wrong_ids for p in (0, 1)}

        # 1) 逐路径地面真值恒等式：发送 = 丢 + 首达 + 重复 + 拒绝 + 幻影
        for pid, path in self.paths.items():
            identity = (path.offered ==
                        path.dropped | true_ingress[pid] |
                        r.dup_ingress[pid] | r.reject_by_path[pid] |
                        r.phantom_by_path[pid])
            check(f"{path.name} 发送/丢/收/重/拒/幻影 集合恒等", identity,
                  f"发{len(path.offered)} 丢{len(path.dropped)} "
                  f"首达{len(true_ingress[pid])} 重复{len(r.dup_ingress[pid])} "
                  f"拒绝{len(r.reject_by_path[pid])} 幻影{len(r.phantom_by_path[pid])}")

        # 2) 拒绝帧：窗口内确无同余候选
        stale = all(resolve_wire(wire, rn, mod=self.mod, w=self.window) is None
                    for _, wire, rn, _ in r.rejects)
        check("所有拒绝帧在窗口内均无同余候选", stale,
              f"拒绝 {len(r.rejects)} 帧: " +
              ", ".join(f"wire={w}/真实{ts}@rn{rn}" for _, w, rn, ts in r.rejects))

        # 3) 丢包估算：发送端经 ACK 学到的缺失 == 真值中该路径未首达的集合
        for pid, path in self.paths.items():
            est_loss = s.path_sent[pid] - s.est_path_acked[pid]
            true_loss = path.offered - r.ingress[pid]
            check(f"{path.name} ACK丢包估算与真值一致", est_loss == true_loss,
                  f"估算{sorted(est_loss)} 丢包率 "
                  f"{len(est_loss)}/{len(s.path_sent[pid])} "
                  f"= {len(est_loss)/len(s.path_sent[pid]):.1%}")

        # 4) ACK 压缩语义：快照单调不减
        monotone = all(a <= b for a, b in zip(self.ack_snapshots,
                                              self.ack_snapshots[1:]))
        check("ACK 快照单调增长（压缩语义）", monotone,
              f"{len(self.ack_snapshots)} 次冲刷，序列 {self.ack_snapshots[:14]}...")

        # 5) 复制总量：单路基线 + 复制副本
        dup_frames = sum(1 for seq in range(N_FRAMES)
                         if in_any(seq * FRAME_INTERVAL, self.dup_windows))
        total = sum(len(p.offered) for p in self.paths.values())
        check("复制发送总量可解释", total == N_FRAMES + dup_frames,
              f"基线 {N_FRAMES} + 复制 {dup_frames} = {total}")

        if not self.sc["expect_violations"]:
            # ---- 健康场景专属：协议必须完全正确 ----
            expect = [f"frame-{i}" for i in range(N_FRAMES)]
            check("应用按序且恰好一次交付", r.delivered == expect,
                  f"收到 {len(r.delivered)} 帧，缓冲峰值 {r.max_buffer_seen}")
            check("乱序缓冲从未超过声明窗口 W",
                  r.max_buffer_seen <= self.window,
                  f"峰值={r.max_buffer_seen} <= W={self.window}")
            check("无幻影帧", not r.phantoms, f"{len(r.phantoms)} 起")
            check("ACK 有丢失仍完成全部确认",
                  s.acked == set(range(N_FRAMES)),
                  f"送达 ACK {s.ack_received}/{self.ack_events_sent}，"
                  f"未确认 {sorted(set(range(N_FRAMES)) - s.acked)}")
        else:
            # ---- 对抗场景专属：三类结果必须与窗口数学预测逐项吻合 ----
            exp = self.sc["expect"]
            got_reject = sorted(w for _t, w, _rn, _ts in r.rejects)
            check("拒绝帧 wire 集合与预测一致", got_reject == exp["reject_wires"],
                  f"实测 {got_reject} 预测 {exp['reject_wires']}")
            # 安全别名重复：仅统计“滞留旧帧”里别名到已占用槽位的那些，
            # 普通双发副本（年龄 < MOD-W）不属于回绕歧义范畴
            stale_set = set(exp.get("stale_frames", []))
            got_dup_wire = sorted(true_seq % self.mod
                                  for pid in (0, 1)
                                  for true_seq in r.dup_ingress[pid]
                                  if true_seq in stale_set)
            check("滞留旧帧的安全别名重复 wire 与预测一致",
                  got_dup_wire == exp["alias_dup_wires"],
                  f"实测 {got_dup_wire} 预测 {exp['alias_dup_wires']}")
            check("幻影帧 (真实->误认) 与预测一致",
                  sorted(r.phantoms) == sorted(exp["phantom_pairs"]),
                  f"实测 {sorted(r.phantoms)} 预测 {sorted(exp['phantom_pairs'])}")
            # 寿命违例的证据：拒绝（无候选）或幻影（别名到空槽）至少出现一类
            violated = bool(r.rejects) or bool(r.phantoms)
            check("寿命违例被如实暴露（出现拒绝或幻影）", violated,
                  f"拒绝 {len(r.rejects)} 起、幻影 {len(r.phantoms)} 起；"
                  f"纯接收端对别名到空槽的旧帧无任何防御手段")
        return checks
