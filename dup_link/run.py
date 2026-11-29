"""运行两个场景并打印/落盘事件轨迹与核对报告。"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import N_FRAMES, SCENARIOS
from simulator import Simulator

OUT_DIR = os.path.join(os.path.dirname(__file__), "out")


def run_one(name, sc):
    sim = Simulator(sc)
    sim.run()
    checks = sim.verify()
    r, s = sim.receiver, sim.sender
    mod, window = sim.mod, sim.window

    with open(os.path.join(OUT_DIR, f"trace_{name}.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(sim.trace_lines) + "\n")

    L = []
    L.append("=" * 74)
    L.append(f"场景 {name}: {sc['desc']}")
    L.append("=" * 74)
    L.append(f"MOD={mod}（0..{mod-1} 回绕）, W={window}, 必要条件 2W<MOD: "
             f"{2*window}<{mod} 成立；共 {N_FRAMES} 帧"
             f"（{max(0, N_FRAMES-mod)} 帧回绕）")
    for pid, cfg in sc["paths"].items():
        L.append(f"{cfg['name']}: 延迟={cfg['delay']} 中断={cfg['outages']} "
                 f"排干延迟={cfg.get('release_delay', 0.0)}")
    L.append(f"复制窗口={sc['dup_windows']} 显式丢帧={sorted(sc['data_drops'])} "
             f"ACK丢帧={sorted(sc['ack_drops'])}")
    L.append("")
    L.append("-- 传输层指标 --")
    for pid, path in sim.paths.items():
        est_loss = s.path_sent[pid] - s.est_path_acked[pid]
        L.append(
            f"{path.name}: 发{len(path.offered)} 显式丢{len(path.dropped)} "
            f"首达{len(r.ingress[pid])} 重复{len(r.dup_ingress[pid])} "
            f"拒绝{len(r.reject_by_path[pid])} 幻影{len(r.phantom_by_path[pid])} | "
            f"ACK估算丢包={sorted(est_loss)} "
            f"丢包率={len(est_loss)}/{len(s.path_sent[pid])}"
        )
    L.append(f"接收端抑制重复 {r.n_duplicate} 次；应用交付 {len(r.delivered)} 帧，"
             f"缓冲峰值 {r.max_buffer_seen}")
    L.append("")
    L.append("-- 窗口辨认 --")
    stale = set(sc.get("stale_frames", []))
    for t, wire, rn, true_seq in r.rejects:
        L.append(f"  拒绝 t={t:6.2f} wire={wire} 真实旧帧={true_seq} "
                 f"rcv_nxt={rn} 窗口[{rn-window},{rn+window}] 无同余候选")
    for a, b in r.phantoms:
        L.append(f"  幻影 旧帧{a}(wire={a % mod}) 被误认成 {b}（别名槽位空闲）")
    for pid in (0, 1):
        for true_seq in sorted(r.dup_ingress[pid]):
            tag = "滞留旧帧安全别名重复" if true_seq in stale else "普通双发副本"
            L.append(f"  重复 t见轨迹 {sim.paths[pid].name} seq={true_seq} "
                     f"(wire={true_seq % mod}) [{tag}]")
    if not r.rejects and not r.phantoms and not any(r.dup_ingress.values()):
        L.append("  无拒绝、无幻影，全部滞留帧在窗口内正确辨认")
    L.append("")
    L.append("-- ACK 压缩 --")
    L.append(f"冲刷 {r.flush_count} 次，快照序列(前14) {sim.ack_snapshots[:14]}；"
             f"ACK 送达 {s.ack_received}/{sim.ack_events_sent}，"
             f"发送端确认 {len(s.acked & set(range(N_FRAMES)))}/{N_FRAMES} 真实帧")
    L.append("")
    if not sc["expect_violations"]:
        L.append(f"-- 应用交付顺序 --\n  {r.delivered}")
    else:
        L.append(f"-- 寿命违例下的交付（预期受损，仅作证据）--\n  {r.delivered}")
    L.append("")
    L.append("-- 核对结论 --")
    all_ok = True
    for cname, ok, detail in checks:
        all_ok &= ok
        L.append(f"[{'PASS' if ok else 'FAIL'}] {cname} -- {detail}")
    L.append("")
    L.append("场景判定: " + ("全部通过" if all_ok else "存在失败项"))
    return sim, checks, "\n".join(L), all_ok


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    reports, overall = [], True
    for name, sc in SCENARIOS.items():
        _sim, _checks, text, ok = run_one(name, sc)
        reports.append(text)
        overall &= ok
    full = "\n\n".join(reports)
    print(full)
    with open(os.path.join(OUT_DIR, "report.txt"), "w", encoding="utf-8") as f:
        f.write(full + "\n")
    return 0 if overall else 1


if __name__ == "__main__":
    raise SystemExit(main())
