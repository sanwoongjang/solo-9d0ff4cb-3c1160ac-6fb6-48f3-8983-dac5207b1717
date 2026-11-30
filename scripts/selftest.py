#!/usr/bin/env python3
"""演练台端到端自测：通过真实 HTTP 接口驱动页面同款 API。

覆盖场景：
  1. 首份成功样本只做基线 -> 待判断
  2. 增量错误率 > 5% -> 告警
  3. 增量错误率 <= 5% -> 解除
  4. 抓取失败（500）-> 待判断，原告警照旧
  5. 无新增请求 -> 待判断，原告警照旧
  6. 每轮最多一笔在途，重复发起被 409 拒绝
  7. 切换实例立即开新轮，可马上抓取
  8. 旧轮次迟到回包（延迟期间切换）被丢弃，不改基线/告警
  9. 切换实例本身不改变全局告警
 10. 重置后回到初始状态
 11. 并发慢回包（2 笔 / 20 笔）线程占用恒定、普通指标请求不被阻塞
 12. 多笔延迟各自计时、按 FIFO 顺序回包
 13. 同时设延迟和 500：下一笔请求一起领走，等完再返回 500
 14. 成功回包使用开始处理时的实例标签/计数快照，等候期间切换不变

用法：python3 -I scripts/selftest.py [base_url]
"""
import json
import sys
import threading
import time
import urllib.request
import urllib.error

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5000"
PASS, FAIL = 0, 0


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def metrics_get(timeout=15):
    """直接 GET /metrics（真实 HTTP），返回 (http_status, body_text, 耗时ms)。"""
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(BASE + "/metrics", timeout=timeout) as resp:
            text = resp.read().decode("utf-8")
            return resp.status, text, int((time.monotonic() - t0) * 1000)
    except urllib.error.HTTPError as exc:
        exc.read()
        return exc.code, "", int((time.monotonic() - t0) * 1000)


def state():
    return call("GET", "/api/state")[1]


def runtime():
    return call("GET", "/api/runtime")[1]


def wait_complete(scrape_id, timeout=12):
    """等待某笔抓取离开 in_flight。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = state()
        for s in st["scrapes"]:
            if s["scrape_id"] == scrape_id and s["status"] != "in_flight":
                return s
        time.sleep(0.1)
    raise AssertionError(f"抓取 #{scrape_id} 超时未完成")


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def scrape_ok():
    status, data = call("POST", "/api/scrape")
    assert status == 200, (status, data)
    return data["scrape_id"], data["round_id"]


def concurrent_metrics(n, delay, stagger=0.0):
    """并发发起 n 笔直接 /metrics 请求，每笔都带独立延迟故障。

    返回按“完成顺序”排列的结果列表：[(idx, status, elapsed_ms, body), ...]。
    """
    results = []
    done = threading.Event()

    def one(idx):
        # 由主线程预先入队故障，这里只负责发请求
        status, body, ms = metrics_get(timeout=delay + 10)
        results.append((idx, status, ms, body))

    threads = [threading.Thread(target=one, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
        if stagger:
            time.sleep(stagger)
    for t in threads:
        t.join(timeout=delay + 15)
    done.set()
    return results


def main():
    print(f"目标：{BASE}\n== 重置环境 ==")
    call("POST", "/api/reset")
    call("POST", "/api/clear-faults")

    print("== 场景1：首份成功样本只做基线 ==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})
    sid, rid = scrape_ok()
    s = wait_complete(sid)
    st = state()
    check("基线已记录", st["round"]["baseline"] is not None)
    check("首份样本后为待判断", st["round"]["verdict"] == "pending", str(st["round"]))
    check("首份样本不产生告警", st["alarm_active"] is False)
    check("抓取记录成功", s["status"] == "success" and s["http_status"] == 200)

    print("== 场景2：错误率 > 5% -> 告警（100 请求 / 10 失败 = 10%）==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 10})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("判定为告警", st["round"]["verdict"] == "alarm", str(st["round"]))
    check("全局告警已置位", st["alarm_active"] is True)
    check("错误率记录为 10%", abs(st["round"]["last_rate"] - 0.10) < 1e-9)

    print("== 场景3：错误率 <= 5% -> 解除（100 请求 / 2 失败 = 2%）==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 2})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("判定为正常/解除", st["round"]["verdict"] == "ok", str(st["round"]))
    check("全局告警已清除", st["alarm_active"] is False)

    print("== 场景4：抓取失败 -> 待判断，原告警照旧 ==")
    # 先制造一个告警
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 20})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("前置：告警再次置位", st["alarm_active"] is True)
    call("POST", "/api/fail")
    sid, _ = scrape_ok()
    s = wait_complete(sid)
    st = state()
    check("失败抓取记录为 failed/500", s["status"] == "failed" and s["http_status"] == 500)
    check("失败后为待判断", st["round"]["verdict"] == "pending")
    check("原告警保持不变", st["alarm_active"] is True)

    print("== 场景5：无新增请求 -> 待判断，原告警照旧 ==")
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("无新增请求时待判断", st["round"]["verdict"] == "pending", str(st["round"]))
    check("原告警保持不变", st["alarm_active"] is True)

    print("== 场景6：每轮最多一笔在途，重复发起被 409 ==")
    call("POST", "/api/delay", {"seconds": 2})
    sid1, rid1 = scrape_ok()
    status, data = call("POST", "/api/scrape")
    check("在途时第二次抓取被拒(409)", status == 409, str((status, data)))
    s1 = wait_complete(sid1)
    check("延迟抓取最终成功", s1["status"] == "success" and s1["elapsed_ms"] >= 1500)

    print("== 场景7：切换实例立即开新轮，可马上抓取 ==")
    status, data = call("POST", "/api/switch", {})
    check("切换到 B", data["active_instance"] == "B" and data["round_id"] == rid1 + 1)
    st = state()
    check("新轮无在途、无基线", st["round"]["baseline"] is None and st["in_flight"] is False)
    call("POST", "/api/incr", {"instance": "B", "requests": 50, "failures": 0})
    sid, rid_b = scrape_ok()
    check("切换后可立即抓取", rid_b == rid1 + 1)
    s = wait_complete(sid)
    st = state()
    check("B 首份样本做基线、待判断", s["status"] == "success" and st["round"]["verdict"] == "pending")

    print("== 场景8：旧轮迟到回包在切回后到达 -> 丢弃，不改基线/告警 ==")
    # B 轮制造延迟抓取，在途时切回 A（再切到 B 验证“切回原实例后才到”）
    call("POST", "/api/delay", {"seconds": 3})
    sid_late, rid_late = scrape_ok()  # 属于 B 轮
    call("POST", "/api/switch", {})   # -> A，新轮
    call("POST", "/api/incr", {"instance": "A", "requests": 10, "failures": 0})
    sid_a, rid_a = scrape_ok()        # A 轮立即抓取并应先完成
    s_a = wait_complete(sid_a)
    st = state()
    check("A 轮抓取正常完成并成为基线", s_a["status"] == "success"
          and st["round"]["baseline"]["scrape_id"] == sid_a)
    alarm_before_late = st["alarm_active"]
    call("POST", "/api/switch", {})   # -> B，模拟“切回原实例”
    s_late = wait_complete(sid_late)  # 此时 B 的迟到回包才到
    st = state()
    check("迟到回包标记 stale 已丢弃", s_late["stale"] is True and s_late["status"] == "success")
    check("丢弃不改变全局告警", st["alarm_active"] == alarm_before_late)
    check("当前轮基线不被迟到回包改写",
          st["round"]["baseline"] is None or st["round"]["baseline"]["scrape_id"] != sid_late)

    print("== 场景9：切换实例本身不改变全局告警 ==")
    call("POST", "/api/reset")
    # 场景8 结束时当前实例为 B，这里显式切到 A 再构造告警
    st0 = state()
    if st0["active_instance"] != "A":
        call("POST", "/api/switch", {"instance": "A"})
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})
    sid, _ = scrape_ok(); wait_complete(sid)  # 基线
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 30})
    sid, _ = scrape_ok(); wait_complete(sid)  # 增量 30/100 = 30% > 5% 告警
    st = state()
    check("前置：告警置位（增量错误率 30%）",
          st["alarm_active"] is True and st["round"]["verdict"] == "alarm"
          and abs(st["round"]["last_rate"] - 0.30) < 1e-9)
    call("POST", "/api/switch", {})
    st = state()
    check("切换后告警依旧", st["alarm_active"] is True)
    check("切换后新一轮待判断", st["round"]["verdict"] == "pending")

    print("== 场景10：重置恢复初始状态 ==")
    call("POST", "/api/reset")
    st = state()
    check("告警清除", st["alarm_active"] is False)
    check("回到实例 A 第 1 轮", st["active_instance"] == "A" and st["current_round_id"] == 1)
    check("计数清零", st["instances"]["A"]["requests_total"] == 0
          and st["instances"]["B"]["failures_total"] == 0)
    check("无在途抓取", st["in_flight"] is False)

    # ------------------------------------------------------------------
    # 异步改造新增场景：直接对 /metrics 发真实 HTTP（不走 /api/scrape），
    # 因此不受“每轮一笔在途”限制，可压并发慢回包。
    # ------------------------------------------------------------------
    print("== 场景11：并发慢回包（2 / 20 笔）线程占用恒定，普通请求不被阻塞 ==")
    call("POST", "/api/reset")
    call("POST", "/api/clear-faults")
    base_rt = runtime()
    base_threads = base_rt["active_threads"]
    print(f"  基线活动线程数 = {base_threads}（{', '.join(base_rt['thread_names'])}）")

    measured = {}
    for n in (2, 20):
        delay = 3.0
        for _ in range(n):
            call("POST", "/api/delay", {"seconds": delay})
        # 所有请求几乎同时发出，各自在事件循环上 await
        results = []
        threads = []

        def one():
            results.append(metrics_get(timeout=delay + 10))

        for _ in range(n):
            t = threading.Thread(target=one)
            threads.append(t)
        t_start = time.monotonic()
        for t in threads:
            t.start()
        time.sleep(1.2)  # 等全部进入等候窗口
        rt = runtime()
        measured[n] = rt["active_threads"]
        # 等候窗口内的普通指标请求（无故障）应立即返回
        t0 = time.monotonic()
        fast_status, fast_body, _ = metrics_get(timeout=5)
        fast_ms = int((time.monotonic() - t0) * 1000)
        # 等候窗口内页面状态 API 也要可用（网页照常加计数/切换的基础）
        st = state()
        for t in threads:
            t.join(timeout=delay + 12)
        wall = int((time.monotonic() - t_start) * 1000)

        ok_count = sum(1 for r in results if r[0] == 200)
        slow_ok = all(r[2] >= (delay - 0.5) * 1000 for r in results)
        print(f"  并发 {n:2d} 笔：活动线程={rt['active_threads']}，"
              f"200 回包 {ok_count}/{n}，整批墙钟 {wall}ms，"
              f"等候中普通 /metrics {fast_status} 用时 {fast_ms}ms")
        check(f"{n} 笔慢回包全部 200 且各自等满 {delay:g}s",
              ok_count == n and slow_ok, str((ok_count, n)))
        check(f"{n} 笔并发时等待不新增 OS 线程",
              rt["active_threads"] == base_threads,
              f"{rt['active_threads']} != 基线 {base_threads}（{rt['thread_names']}）")
        check(f"{n} 笔等候期间普通 /metrics 立即 200（<500ms）",
              fast_status == 200 and fast_ms < 500, f"{fast_status}/{fast_ms}ms")
        check(f"{n} 笔等候期间 /api/state 可用（网页不卡）",
              st.get("current_round_id") is not None)
        check(f"{n} 笔并发整体墙钟接近单笔延迟（非线性叠加）",
              wall < delay * 1000 + 2500, f"wall={wall}ms")

    check("并发从 2 笔增至 20 笔，等待线程数保持相同",
          measured[2] == measured[20], str(measured))
    call("POST", "/api/clear-faults")

    print("== 场景12：多笔延迟各自计时，按 FIFO 顺序回包 ==")
    call("POST", "/api/reset")
    call("POST", "/api/clear-faults")
    # 三笔延迟依次 3s / 1s / 1s；请求错峰发出以保证领故障顺序确定，
    # 先发出的请求领长延迟，应最后完成。
    for d in (3.0, 1.0, 1.0):
        call("POST", "/api/delay", {"seconds": d})
    order = []
    lock = threading.Lock()

    def one(idx):
        status, _body, ms = metrics_get(timeout=12)
        with lock:
            order.append((idx, status, ms))

    ts = [threading.Thread(target=one, args=(i,)) for i in range(3)]
    for t in ts:
        t.start()
        time.sleep(0.2)  # 错峰 0.2s，确保按 0、1、2 的顺序领队列
    for t in ts:
        t.join(timeout=12)
    finish_order = [idx for idx, _s, _ms in order]
    print(f"  完成顺序（发出顺序为 0,1,2）：{finish_order}，耗时 {[m for _,_,m in order]}")
    check("三笔回包均 200", all(s == 200 for _i, s, _m in order), str(order))
    check("领 3s 的第 0 笔最后完成（FIFO 各自计时）", finish_order[-1] == 0, str(finish_order))
    check("第 0 笔确实等待约 3s", order[finish_order.index(0)][2] >= 2500)

    print("== 场景13：同时设延迟和 500，由下一笔请求一起领走，等完再 500 ==")
    call("POST", "/api/reset")
    call("POST", "/api/clear-faults")
    call("POST", "/api/delay", {"seconds": 2})
    call("POST", "/api/fail")
    st = state()
    check("设置后延迟队列与 500 开关并存",
          st["pending_delays"] == [2.0] and st["pending_fail"] is True, str(st))
    status500, _b, ms500 = metrics_get(timeout=8)
    check("下一笔 /metrics 等完延迟后返回 500",
          status500 == 500 and ms500 >= 1500, f"{status500}/{ms500}ms")
    st = state()
    check("一笔请求同时领走延迟与 500（均复位）",
          st["pending_delays"] == [] and st["pending_fail"] is False, str(st))
    status200, _b2, _ms2 = metrics_get(timeout=5)
    check("再下一笔 /metrics 自动恢复 200", status200 == 200, str(status200))

    print("== 场景14：成功回包用开始处理时的标签/计数快照，等候中切换不变 ==")
    call("POST", "/api/reset")
    call("POST", "/api/clear-faults")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 7})
    call("POST", "/api/delay", {"seconds": 3})
    snap = {}

    def slow_one():
        status, body, ms = metrics_get(timeout=10)
        snap.update(status=status, body=body, ms=ms)

    t = threading.Thread(target=slow_one)
    t.start()
    time.sleep(1.0)  # 确保请求已进入等待
    # 等候期间：网页操作照常——给 A 加计数、切到 B、给 B 加计数
    call("POST", "/api/incr", {"instance": "A", "requests": 50, "failures": 0})
    sw_status, sw = call("POST", "/api/switch", {})
    call("POST", "/api/incr", {"instance": "B", "requests": 9, "failures": 1})
    st_during = state()
    check("等候期间可加计数并切换实例",
          sw_status == 200 and st_during["active_instance"] == "B"
          and st_during["instances"]["A"]["requests_total"] == 150
          and st_during["instances"]["B"]["requests_total"] == 9,
          str(st_during))
    t.join(timeout=10)
    check("慢回包最终 200", snap.get("status") == 200, str(snap))
    check("回包实例标签为开始时的 A",
          'instance="A"' in snap.get("body", ""), snap.get("body", "")[:120])
    check("回包计数为开始时快照 100/7（不含等候期间的 +50）",
          'http_requests_total{instance="A"} 100' in snap.get("body", "")
          and 'http_failures_total{instance="A"} 7' in snap.get("body", ""),
          snap.get("body", "")[:200])
    # 迟到语义仍由抓取链路的轮次号保证（场景8 已覆盖），这里补一个直接核对：
    # 当前已在 B 轮，而刚返回的是 A 标签快照
    check("当前轮已是 B，旧标签回包不影响当前实例状态",
          state()["active_instance"] == "B")

    call("POST", "/api/clear-faults")
    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
