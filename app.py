"""告警解除演练台（服务换实例场景）——异步版。

页面与逻辑全部在本文件内：
- 两个样例实例（A/B）轮流挂在同一个 HTTP 地址（/metrics）上，以 Prometheus
  文本格式暴露 requests_total / failures_total；
- /metrics 是 async 处理器：多笔慢回包各自 await asyncio.sleep()，等待全部
  发生在同一个事件循环上，不占用请求线程。并发慢回包从 2 笔增到 20 笔时，
  进程里用于等待的 OS 线程数保持不变（单 worker 下始终只有 1 个事件循环线程）；
- 后台抓取协程通过 asyncio.open_connection 走真实 HTTP 请求该地址，
  不再为每笔抓取单独开线程；每轮（一次切换周期）最多一笔抓取在途；
- 每次切换开启新一轮，旧抓取即使晚到，也会因轮次号不匹配被整体丢弃，
  既不能建立基线也不能改动告警；
- 用同一轮内相邻两个成功样本的计数增量计算错误率：
  失败增量 / 请求增量 > 5% 告警，<= 5% 解除；
- 抓取失败 / 只有基线 / 无新增请求 => “待判断”，原告警状态保持不变。

故障注入语义（异步改造后）：
- 延迟是一次性 FIFO 队列：每次设置延迟入队一个元素，每笔 /metrics 请求
  出队至多一个元素并按其设定秒数等待，因此多笔慢回包可同时等各自的时间；
- 500 是一次性布尔开关：设了之后由下一笔 /metrics 请求领走并复位；
- 同时设了延迟和 500 时，由下一笔请求一起领走，等完延迟再返回 500；
- 成功回包使用“开始处理时”（出队后、等待前）快照的实例标签与计数器，
  等候期间切换实例不影响该笔回包内容。
"""

from __future__ import annotations

import asyncio
import os
import re
import threading
from datetime import datetime

from quart import Quart, jsonify, render_template, request

app = Quart(__name__)

# 抓取协程访问本进程的 /metrics；容器内与本地运行都走回环地址。
SCRAPE_URL = os.environ.get("SCRAPE_URL", "http://127.0.0.1:5000/metrics")
SCRAPE_TIMEOUT = float(os.environ.get("SCRAPE_TIMEOUT", "10"))
RATE_THRESHOLD = 0.05  # 错误率 > 5% 告警，<= 5% 解除
HISTORY_LIMIT = 30
LOG_LIMIT = 60

_lock = threading.RLock()

# ---- 实例数据：A/B 各自维护单调递增的 Prometheus 计数器 ------------------
_instances = {
    "A": {"requests_total": 0, "failures_total": 0},
    "B": {"requests_total": 0, "failures_total": 0},
}
_active_instance = "A"

# ---- 轮次（round）：每次切换/重置开启新一轮，轮次号单调递增 --------------
_round_id = 0
_round = None  # 当前轮状态 dict

# 一次性回包控制：
# - 延迟为 FIFO 队列，每个元素是一笔请求各自要等的秒数；
# - 500 为布尔开关，由下一笔 /metrics 请求领走。
# 两者都在请求“开始处理时”一起取出，因此可叠加在同一笔回包上。
_pending_delays: list[float] = []
_pending_fail = False

# 全部抓取记录（含历史轮次，供界面展示“迟到回包”）
_scrapes: dict[int, dict] = {}
_scrape_seq = 0
_logs: list[dict] = []

# 全局告警：只能被“当前轮里的有效判定样本”改变；待判断/失败/迟到回包都不动它
_alarm_active = False

# 抓取协程的任务句柄：必须持有引用，避免任务被 GC 中途回收
_scrape_tasks: set[asyncio.Task] = set()


def _now() -> str:
    return datetime.now().strftime("%H:%M:%S")


def _log(level: str, message: str) -> None:
    _logs.insert(0, {"time": _now(), "level": level, "message": message})
    del _logs[LOG_LIMIT:]


def _new_round(reason: str) -> None:
    """开启新一轮。调用方需持锁。旧轮次对象保持冻结，迟到回包只会落到旧对象上。"""
    global _round_id, _round
    _round_id += 1
    _round = {
        "round_id": _round_id,
        "instance": _active_instance,
        "baseline": None,       # 首份成功样本：{"requests_total", "failures_total", "scrape_id"}
        "last_sample": None,    # 最近一份成功样本
        "in_flight_id": None,   # 本轮在途抓取 id（每轮最多一笔）
        "verdict": "pending",   # pending | alarm | ok
        "last_rate": None,      # 最近一次判定用的错误率
        "reason": reason,
        "started_at": _now(),
    }


# 启动即有第 1 轮
_new_round("启动")
_log("info", "演练台启动（异步模式），初始实例 A，第 1 轮开始（首份成功样本只做基线）")


# --------------------------------------------------------------------------
# 模拟被监控服务：两个实例轮流占用的同一个 HTTP 地址
# --------------------------------------------------------------------------
@app.get("/metrics")
async def metrics():
    """Prometheus 文本格式指标端点（异步，等待不占线程）。

    1) 进入请求时在锁内一次性“领走”本笔故障：出队一个延迟（若有）、
       取出并复位 500 开关，同时对实例标签与计数器做快照；
    2) 锁外 await asyncio.sleep()：多笔慢回包并发等待时只挂起协程，
       事件循环线程可以继续服务普通指标/页面请求；
    3) 回包内容（标签、计数）固定为开始处理时的快照，等候期间切换实例
       不会改变本笔回包——抓取侧仍靠轮次号识别迟到回包。
    """
    global _pending_fail
    with _lock:
        delay = _pending_delays.pop(0) if _pending_delays else 0.0
        will_fail = _pending_fail
        _pending_fail = False
        inst = _active_instance
        req = _instances[inst]["requests_total"]
        fail = _instances[inst]["failures_total"]

    if delay > 0 or will_fail:
        _log(
            "info",
            f"/metrics 开始处理：领走延迟 {delay:g}s"
            + ("、500 开关" if will_fail else "")
            + f"，快照实例 {inst}（计数 {req}/{fail}）",
        )

    if delay > 0:
        await asyncio.sleep(delay)

    if will_fail:
        return (
            "# 模拟抓取失败：服务端主动返回 500\n",
            500,
            {"Content-Type": "text/plain; charset=utf-8"},
        )

    body = (
        "# HELP http_requests_total 累计请求总数（按实例标签区分）\n"
        "# TYPE http_requests_total counter\n"
        f'http_requests_total{{instance="{inst}"}} {req}\n'
        "# HELP http_failures_total 累计失败请求总数（按实例标签区分）\n"
        "# TYPE http_failures_total counter\n"
        f'http_failures_total{{instance="{inst}"}} {fail}\n'
    )
    return body, 200, {"Content-Type": "text/plain; version=0.0.4; charset=utf-8"}


# --------------------------------------------------------------------------
# 抓取（scrape）：事件循环上的协程通过真实 HTTP 调用 /metrics
# --------------------------------------------------------------------------
def _parse_metrics(text: str) -> dict:
    """解析 Prometheus 文本，取出两个计数器与 instance 标签。"""
    out: dict = {}
    label_re = re.compile(r'^(http_requests_total|http_failures_total)\{([^}]*)\}\s+(\d+)\s*$')
    for line in text.splitlines():
        m = label_re.match(line.strip())
        if not m:
            continue
        name, labels, value = m.groups()
        label_inst = re.search(r'instance="([^"]+)"', labels)
        out[name] = int(value)
        out["instance_label"] = label_inst.group(1) if label_inst else None
    return out


class _HTTPStatusError(Exception):
    """收到非 2xx 回包（如 500）。"""

    def __init__(self, code: int, body: bytes):
        super().__init__(f"HTTP {code}")
        self.code = code
        self.body = body


async def _http_get(url: str, timeout: float) -> tuple[int, str]:
    """用 asyncio 底层套接字发一次真实 HTTP/1.1 GET。

    全程运行在事件循环线程上，不引入额外线程；支持 Content-Length 与
    chunked 两种传输方式，并在请求后主动关闭连接（Connection: close）。
    """
    m = re.match(r"^https?://([^/:]+)(?::(\d+))?(/.*)?$", url)
    if not m:
        raise ValueError(f"非法 URL：{url}")
    host, port_s, path = m.groups()
    port = int(port_s or 80)
    path = path or "/"

    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, port), timeout=timeout
    )
    try:
        writer.write(
            f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
            f"Connection: close\r\nAccept: */*\r\n\r\n".encode()
        )
        await writer.drain()

        status_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if not status_line:
            raise ConnectionError("对端关闭连接，未读到状态行")
        parts = status_line.decode("latin-1").split()
        if len(parts) < 2 or not parts[1].isdigit():
            raise ValueError(f"非法状态行：{status_line!r}")
        status_code = int(parts[1])

        headers: dict[str, str] = {}
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=timeout)
            if line in (b"\r\n", b"\n", b""):
                break
            if b":" in line:
                k, v = line.decode("latin-1").split(":", 1)
                headers[k.strip().lower()] = v.strip().lower()

        if headers.get("transfer-encoding") == "chunked":
            chunks: list[bytes] = []
            while True:
                size_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
                if not size_line:
                    break
                size = int(size_line.strip().split(b";", 1)[0], 16)
                if size == 0:
                    # 读完尾部（可能有 trailer，直到空行）
                    while True:
                        trailer = await asyncio.wait_for(reader.readline(), timeout=timeout)
                        if trailer in (b"\r\n", b"\n", b""):
                            break
                    break
                chunk = await asyncio.wait_for(reader.readexactly(size), timeout=timeout)
                chunks.append(chunk)
                await asyncio.wait_for(reader.readline(), timeout=timeout)  # 吞掉 CRLF
            body = b"".join(chunks)
        else:
            length = int(headers.get("content-length", "0"))
            if length > 0:
                body = await asyncio.wait_for(reader.readexactly(length), timeout=timeout)
            else:
                body = await asyncio.wait_for(reader.read(), timeout=timeout)

        if status_code >= 400:
            raise _HTTPStatusError(status_code, body)
        return status_code, body.decode("utf-8")
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (OSError, ConnectionError):
            pass


def _finish_scrape(scrape_id: int, round_id: int, ok: bool,
                   parsed: dict | None, error: str | None,
                   status_code: int | None, elapsed_ms: int) -> None:
    """抓取回包统一入口。旧轮次回包在此被整体丢弃。"""
    global _alarm_active

    with _lock:
        sc = _scrapes.get(scrape_id)
        if sc is None:
            return
        sc.update({
            "status": "success" if ok else "failed",
            "ok": ok,
            "error": error,
            "http_status": status_code,
            "elapsed_ms": elapsed_ms,
            "finished_at": _now(),
        })
        if parsed is not None:
            sc["metrics"] = {
                "requests_total": parsed.get("http_requests_total"),
                "failures_total": parsed.get("http_failures_total"),
                "instance_label": parsed.get("instance_label"),
            }

        # 核心保护：轮次号不匹配 => 迟到回包，冻结为 stale，不触碰任何判断状态
        if round_id != _round_id:
            sc["stale"] = True
            _log(
                "warn",
                f"第 {round_id} 轮的抓取 #{scrape_id} 迟到（当前已到第 {_round_id} 轮），"
                f"回包整体丢弃：基线与告警均不改动",
            )
            return

        # 回包属于当前轮，释放本轮在途槽位
        _round["in_flight_id"] = None

        if not ok:
            # 抓取失败：待判断，原告警照旧
            _round["verdict"] = "pending"
            _log("warn", f"抓取失败（{error}）：待判断，原告警状态保持不变")
            return

        label_inst = (parsed or {}).get("instance_label")
        if label_inst and label_inst != _round["instance"]:
            # 正常情况下同一轮内实例不会变化；记录标签不匹配，便于人工核对
            _log("warn", f"回包实例标签为 {label_inst}，与本轮实例 {_round['instance']} 不一致")

        sample = {
            "requests_total": parsed["http_requests_total"],
            "failures_total": parsed["http_failures_total"],
            "scrape_id": scrape_id,
        }

        if _round["baseline"] is None:
            # 首份成功样本只做基线，不参与判断
            _round["baseline"] = sample
            _round["last_sample"] = sample
            _round["verdict"] = "pending"
            _log("info", f"首份成功样本已记录为基线（请求 {sample['requests_total']} / "
                         f"失败 {sample['failures_total']}）：本轮待判断，原告警照旧")
            return

        prev = _round["last_sample"]
        d_req = sample["requests_total"] - prev["requests_total"]
        d_fail = sample["failures_total"] - prev["failures_total"]

        if d_req <= 0:
            # 无新增请求：无法用增量判断
            _round["last_sample"] = sample
            _round["verdict"] = "pending"
            _log("info", "相邻样本间无新增请求：待判断，原告警照旧")
            return

        rate = d_fail / d_req
        _round["last_rate"] = rate
        _round["last_sample"] = sample
        if rate > RATE_THRESHOLD:
            _round["verdict"] = "alarm"
            changed = not _alarm_active
            _alarm_active = True
            _log(
                "error",
                f"错误率 {d_fail}/{d_req} = {rate:.2%} > 5%：告警"
                + ("（状态切换：新增告警）" if changed else "（告警持续）"),
            )
        else:
            _round["verdict"] = "ok"
            changed = _alarm_active
            _alarm_active = False
            _log(
                "info",
                f"错误率 {d_fail}/{d_req} = {rate:.2%} <= 5%：解除告警"
                + ("（状态切换：告警解除）" if changed else "（本就无告警）"),
            )


async def _scrape_worker(scrape_id: int, round_id: int):
    """抓取协程：真实 HTTP 请求 /metrics，回包后走统一判定入口。"""
    loop = asyncio.get_running_loop()
    start = loop.time()
    try:
        status, text = await _http_get(SCRAPE_URL, SCRAPE_TIMEOUT)
        parsed = _parse_metrics(text)
        if "http_requests_total" not in parsed or "http_failures_total" not in parsed:
            raise ValueError("回包缺少 http_requests_total / http_failures_total 指标")
        elapsed = int((loop.time() - start) * 1000)
        _finish_scrape(scrape_id, round_id, True, parsed, None, status, elapsed)
    except _HTTPStatusError as exc:
        elapsed = int((loop.time() - start) * 1000)
        _finish_scrape(scrape_id, round_id, False, None,
                       f"HTTP {exc.code}", exc.code, elapsed)
    except (asyncio.TimeoutError, TimeoutError):
        elapsed = int((loop.time() - start) * 1000)
        _finish_scrape(scrape_id, round_id, False, None,
                       f"超时（>{SCRAPE_TIMEOUT:g}s）", None, elapsed)
    except (OSError, ValueError) as exc:
        elapsed = int((loop.time() - start) * 1000)
        _finish_scrape(scrape_id, round_id, False, None, str(exc), None, elapsed)


@app.post("/api/scrape")
async def api_scrape():
    global _scrape_seq
    with _lock:
        if _round["in_flight_id"] is not None:
            return jsonify({"error": "本轮已有一笔抓取在途，每轮最多一笔，请等待回包或切换实例开新轮"}), 409
        _scrape_seq += 1
        scrape_id = _scrape_seq
        round_id = _round_id
        record = {
            "scrape_id": scrape_id,
            "round_id": round_id,
            "instance": _round["instance"],
            "status": "in_flight",
            "ok": None,
            "stale": False,
            "http_status": None,
            "error": None,
            "elapsed_ms": None,
            "started_at": _now(),
            "finished_at": None,
            "metrics": None,
        }
        _scrapes[scrape_id] = record
        _round["in_flight_id"] = scrape_id
        # 只保留最近 HISTORY_LIMIT 条
        if len(_scrapes) > HISTORY_LIMIT:
            for old_id in sorted(_scrapes)[: len(_scrapes) - HISTORY_LIMIT]:
                _scrapes.pop(old_id, None)
        _log("info", f"第 {round_id} 轮发起抓取 #{scrape_id}（目标实例 {_round['instance']}）")

    task = asyncio.create_task(_scrape_worker(scrape_id, round_id))
    _scrape_tasks.add(task)
    task.add_done_callback(_scrape_tasks.discard)
    return jsonify({"ok": True, "scrape_id": scrape_id, "round_id": round_id})


# --------------------------------------------------------------------------
# 演练操作：加计数 / 切换实例 / 回包延迟或失败 / 重置
# --------------------------------------------------------------------------
@app.post("/api/incr")
async def api_incr():
    body = await request.get_json(silent=True) or {}
    inst = body.get("instance")
    req = int(body.get("requests", 0) or 0)
    fail = int(body.get("failures", 0) or 0)
    if inst not in _instances:
        return jsonify({"error": "instance 必须是 A 或 B"}), 400
    if req < 0 or fail < 0 or req + fail <= 0:
        return jsonify({"error": "计数必须为非负整数，且至少增加一项"}), 400
    if fail > req:
        return jsonify({"error": "失败增量不能大于请求增量"}), 400
    with _lock:
        _instances[inst]["requests_total"] += req
        _instances[inst]["failures_total"] += fail
        _log("info", f"实例 {inst} 计数增加：请求 +{req}，失败 +{fail}")
        return jsonify({"ok": True, "instances": _snapshot_instances()})


@app.post("/api/switch")
async def api_switch():
    global _active_instance
    body = await request.get_json(silent=True) or {}
    target = body.get("instance")
    with _lock:
        if target is not None and target not in _instances:
            return jsonify({"error": "instance 必须是 A 或 B"}), 400
        if target is None or target == _active_instance:
            target = "B" if _active_instance == "A" else "A"
        prev = _active_instance
        in_flight = _round["in_flight_id"]
        _active_instance = target
        _new_round(f"实例 {prev} -> {target}")
        if in_flight is not None:
            _log("warn", f"切换到实例 {target}，立即开启第 {_round_id} 轮；"
                         f"第 {_round_id - 1} 轮在途抓取 #{in_flight} 晚到将被丢弃")
        else:
            _log("info", f"切换到实例 {target}，立即开启第 {_round_id} 轮，可马上抓取")
        return jsonify({"ok": True, "active_instance": target, "round_id": _round_id})


@app.post("/api/delay")
async def api_delay():
    body = await request.get_json(silent=True) or {}
    seconds = float(body.get("seconds", 2))
    if not (0 < seconds <= 20):
        return jsonify({"error": "延迟秒数需在 (0, 20] 之间"}), 400
    with _lock:
        _pending_delays.append(seconds)
        _log("info", f"已将延迟 {seconds:g} 秒入队（一次性，当前队列 {len(_pending_delays)} 笔，"
                     f"由后续 /metrics 请求按 FIFO 各领一笔）")
        return jsonify({"ok": True, "pending_delay": _pending_delays[0],
                        "pending_delays": list(_pending_delays)})


@app.post("/api/fail")
async def api_fail():
    global _pending_fail
    with _lock:
        _pending_fail = True
        _log("warn", "已设置下一次 /metrics 回包返回 500（一次性，由下一笔请求领走）")
        return jsonify({"ok": True, "pending_fail": True})


@app.post("/api/clear-faults")
async def api_clear_faults():
    global _pending_fail
    with _lock:
        _pending_delays.clear()
        _pending_fail = False
        _log("info", "已清除尚未生效的延迟队列/失败开关")
        return jsonify({"ok": True})


@app.post("/api/reset")
async def api_reset():
    global _alarm_active, _active_instance, _pending_fail, _scrapes, _scrape_seq, _round_id
    with _lock:
        # 抬高轮次号，使任何在途回包全部作废
        for inst in _instances.values():
            inst["requests_total"] = 0
            inst["failures_total"] = 0
        _active_instance = "A"
        _alarm_active = False
        _pending_delays.clear()
        _pending_fail = False
        _scrapes = {}
        _scrape_seq = 0
        _round_id = 0
        _new_round("手动重置")
        _log("info", "演练台已重置：计数清零、告警清除、回到实例 A 第 1 轮")
        return jsonify({"ok": True})


# --------------------------------------------------------------------------
# 状态快照与页面
# --------------------------------------------------------------------------
def _snapshot_instances():
    return {k: dict(v) for k, v in _instances.items()}


@app.get("/api/state")
async def api_state():
    with _lock:
        scrape_list = [_scrapes[k] for k in sorted(_scrapes, reverse=True)]
        return jsonify({
            "active_instance": _active_instance,
            "alarm_active": _alarm_active,
            "threshold": RATE_THRESHOLD,
            "instances": _snapshot_instances(),
            "round": dict(_round),
            "current_round_id": _round_id,
            "in_flight": _round["in_flight_id"] is not None,
            # pending_delay 为队首值，兼容旧前端；pending_delays 给出整队列
            "pending_delay": _pending_delays[0] if _pending_delays else 0.0,
            "pending_delays": list(_pending_delays),
            "pending_fail": _pending_fail,
            "scrapes": scrape_list,
            "logs": list(_logs),
        })


@app.get("/api/runtime")
async def api_runtime():
    """运行时自检：进程内 OS 线程与事件循环任务数（验证慢回包不占线程）。"""
    return jsonify({
        "active_threads": threading.active_count(),
        "thread_names": sorted(t.name for t in threading.enumerate()),
        "asyncio_tasks": len(asyncio.all_tasks()),
    })


@app.get("/")
async def index():
    return await render_template("index.html")


if __name__ == "__main__":
    # 单 worker：全部状态在同一进程内存里，慢回包的等待都挂在同一个事件循环上。
    # 用 hypercorn 以 ASGI 方式运行本 Quart 应用。
    from hypercorn.config import Config
    from hypercorn.asyncio import serve

    config = Config()
    config.bind = ["0.0.0.0:5000"]
    config.workers = 1
    asyncio.run(serve(app, config))
