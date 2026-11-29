"""有限位帧编号的窗口辨认数学。

线序号空间大小为 MOD，接收端只维护“下一个期望交付的绝对序号” rcv_nxt，
到达帧只带 wire = seq % MOD。接收端在 [rcv_nxt-W, rcv_nxt+W] 内寻找同余的
绝对序号。可行前提是 2W < MOD：窗口跨度内至多有一个同余候选，回绕旧帧与
新帧不可能同时落在窗口里造成歧义。
"""

MOD = 8       # 3 位帧编号，0..7 回绕
WINDOW = 3    # 已声明的最大乱序窗口


def resolve_wire(wire, rcv_nxt, mod=MOD, w=WINDOW):
    """把线上有限位编号还原成窗口内的绝对序号。

    返回 None 表示窗口内不存在同余编号——该帧要么是回绕前滞留、已无法
    辨认的旧帧，要么是超出前向窗口的过远新帧，两种情况都必须拒绝。
    """
    if 2 * w >= mod:
        raise ValueError("必须满足 2W < MOD，否则窗口内编号不唯一")
    lo = rcv_nxt - w
    hi = rcv_nxt + w
    # >= lo 的第一个与 wire 同余的绝对序号
    x = lo + ((wire - lo) % mod)
    if x <= hi:
        return x
    return None
