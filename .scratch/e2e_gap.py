"""端到端核对：真实启动两台样表进程 + uvicorn 网关（等价 Docker Compose 的进程形态），
走 /docs 同源的 HTTP API 验证：缺口查找、次数耗尽、换号中断、/docs 与 OpenAPI。
仅用于本地验证，不属于项目交付代码。
"""
from __future__ import annotations

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path("/workspace/modbus-change-drill")
PY = "/workspace/.venv-drill/bin/python"
SCRATCH_LOG = Path("/workspace/.scratch/logs")
SCRATCH_LOG.mkdir(parents=True, exist_ok=True)

PORTS = {
    "meter-a": {"modbus": 11502, "control": 19001, "sid": "1", "serial": "PMTR0001",
                "gaps": "4,9,13"},
    "meter-b": {"modbus": 11503, "control": 19002, "sid": "2", "serial": "PMTR0002",
                "gaps": "6,11"},
    "gateway": 8000,
}

procs: list[subprocess.Popen] = []
logs: list[Path] = []


def free_port_check(port: int) -> bool:
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        s.close()


def start_proc(name: str, cmd: list[str], env: dict, cwd: Path | None = None):
    log_path = SCRATCH_LOG / f"{name}.log"
    fh = open(log_path, "wb")
    logs.append(log_path)
    p = subprocess.Popen(cmd, cwd=str(cwd) if cwd else None, env=env,
                         stdout=fh, stderr=subprocess.STDOUT)
    procs.append(p)
    print(f"[start] {name} pid={p.pid} log={log_path}")
    return p


def cleanup(*_):
    for p in procs:
        if p.poll() is None:
            p.terminate()
    deadline = time.time() + 8
    for p in procs:
        remain = max(0.1, deadline - time.time())
        try:
            p.wait(timeout=remain)
        except subprocess.TimeoutExpired:
            p.kill()
    print("[cleanup] all child processes stopped")


async def wait_http(url: str, timeout: float = 25.0, expect: int = 200):
    t0 = time.monotonic()
    async with httpx.AsyncClient(timeout=2) as c:
        while time.monotonic() - t0 < timeout:
            try:
                r = await c.get(url)
                if r.status_code == expect:
                    return r
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.25)
    raise RuntimeError(f"service not ready: {url}")


def check(cond: bool, msg: str):
    print(("  PASS " if cond else "  FAIL ") + msg)
    if not cond:
        raise AssertionError(msg)


async def main():
    for name, cfg in PORTS.items():
        if name == "gateway":
            port = cfg
        else:
            port = cfg["modbus"]
            if not free_port_check(cfg["control"]):
                raise RuntimeError(f"control port {cfg['control']} in use")
        if not free_port_check(port):
            raise RuntimeError(f"port {port} in use")

    base_env = dict(os.environ)
    # 1) 两台样表（环境变量与 docker-compose.yml 同源）
    for mid in ("meter-a", "meter-b"):
        cfg = PORTS[mid]
        env = dict(base_env)
        env.update({
            "METER_ID": mid, "SERIAL": cfg["serial"], "STATION_ID": cfg["sid"],
            "MODBUS_PORT": str(cfg["modbus"]), "CONTROL_PORT": str(cfg["control"]),
            "INPUT_REG_COUNT": "16", "INPUT_GAPS": cfg["gaps"],
            "PYTHONUNBUFFERED": "1",
        })
        start_proc(mid, [PY, str(ROOT / "simulator" / "meter_sim.py")], env,
                   cwd=ROOT / "simulator")

    # 2) 网关（本地开发默认注册表的显式版本）
    meters_json = (
        '[{"id":"meter-a","host":"127.0.0.1","port":11502,"station_id":1,'
        '"control_url":"http://127.0.0.1:19001"},'
        '{"id":"meter-b","host":"127.0.0.1","port":11503,"station_id":2,'
        '"control_url":"http://127.0.0.1:19002"}]'
    )
    gw_env = dict(base_env)
    gw_env.update({
        "METERS_JSON": meters_json,
        "SAMPLE_INTERVAL_S": "2",
        "VERIFY_WINDOW_S": "2",
        "BUS_TIMEOUT_S": "0.8",
        "PYTHONUNBUFFERED": "1",
    })
    start_proc("gateway",
               [PY, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", "8000"],
               gw_env, cwd=ROOT / "gateway")

    r = await wait_http("http://127.0.0.1:8000/")
    print("[ready] gateway root:", r.json())

    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000", timeout=30) as http:
        # 0) /docs 与 OpenAPI
        docs = await http.get("/docs")
        check(docs.status_code == 200 and "swagger" in docs.text.lower() or "FastAPI" in docs.text,
              "GET /docs 返回演示页面")
        spec = (await http.get("/openapi.json")).json()
        check("/gaps" in spec["paths"] and "/gaps/{gap_id}" in spec["paths"],
              "OpenAPI 包含 /gaps 与 /gaps/{gap_id}")
        check("/simulators/{meter_id}/input-config" in spec["paths"],
              "OpenAPI 包含样表缺口配置代理")

        # 1) 缺口配置来自环境变量
        ic = (await http.get("/simulators/meter-a/input-config")).json()
        print("[A] meter-a input-config:", ic)
        check(ic["gaps"] == [4, 9, 13] and ic["input_reg_count"] == 16,
              "meter-a 环境变量缺口 [4,9,13] 生效")

        # 2) 场景一：缺口查找（次数给足，全部查清）
        r = await http.post("/gaps", json={
            "meter_id": "meter-a", "start_address": 0, "end_address": 15,
            "max_attempts": 20, "interval_s": 0.02})
        check(r.status_code == 200, f"POST /gaps 200（实际 {r.status_code}）")
        rep = r.json()
        print("[A] gap report:", {k: rep[k] for k in ("id", "status", "finish_reason",
                                                     "station_id", "attempts_used", "counts")})
        check(rep["status"] == "completed" and rep["finish_reason"] == "resolved",
              "缺口轮次正常结束且全部地址有结论")
        check(rep["station_id"] == 1, "本轮站号为原站号 1")
        check(rep["counts"] == {"readable": 13, "missing": 3, "pending": 0},
              f"结论计数正确：{rep['counts']}")
        missing = sorted(a["address"] for a in rep["addresses"] if a["verdict"] == "missing")
        check(missing == [4, 9, 13], f"缺失地址恰为配置缺口：{missing}")
        check(rep["trials"][0]["result"] == "illegal_data_address",
              "首次整段试读得到 0x02 非法数据地址")
        check(all(t["result"] != "missing" for t in rep["trials"]), "试读结果码不含越权定性")

        # meter-b 同样可扫（环境缺口 6,11）
        r = await http.post("/gaps", json={
            "meter_id": "meter-b", "start_address": 0, "end_address": 15,
            "max_attempts": 20, "interval_s": 0.02})
        rep_b = r.json()
        check(rep_b["counts"]["missing"] == 2 and
              sorted(a["address"] for a in rep_b["addresses"] if a["verdict"] == "missing") == [6, 11],
              "meter-b 缺口 [6,11] 同样查出")

        # 3) 场景二：次数耗尽
        r = await http.post("/gaps", json={
            "meter_id": "meter-a", "start_address": 0, "end_address": 15,
            "max_attempts": 3, "interval_s": 0})
        rep2 = r.json()
        print("[B] exhausted report:", {k: rep2[k] for k in ("status", "finish_reason",
                                                              "attempts_used", "counts")})
        check(rep2["attempts_used"] == 3, "恰好计数 3 次试读")
        check(rep2["finish_reason"] == "attempts_exhausted", "结束原因为次数耗尽")
        check(rep2["counts"] == {"readable": 2, "missing": 0, "pending": 14},
              f"无证据地址列待确认：{rep2['counts']}")

        # 4) 场景三：换号中断（后台跑长间隔轮次，期间发起换号）
        gap_task = asyncio.create_task(http.post("/gaps", json={
            "meter_id": "meter-a", "start_address": 0, "end_address": 15,
            "max_attempts": 30, "interval_s": 0.4}))
        gid = None
        for _ in range(100):
            await asyncio.sleep(0.05)
            lst = (await http.get("/gaps")).json()
            if lst and lst[-1]["attempts_used"] >= 1:
                gid = lst[-1]["id"]
                break
        check(gid is not None, "中断场景：缺口轮次已开始并有试读落账")
        ch = await http.post("/changes", json={"meter_id": "meter-a", "new_station_id": 7})
        check(ch.status_code == 201, f"换号请求 201（实际 {ch.status_code}: {ch.text[:200]}）")
        ch_body = ch.json()
        print("[C] change:", ch_body["id"], ch_body["status"],
              "write=", ch_body.get("write_response"))
        gap_rep = (await asyncio.wait_for(gap_task, timeout=30)).json()
        print("[C] interrupted gap:", {k: gap_rep.get(k) for k in
              ("id", "status", "finish_reason", "station_id", "attempts_used", "counts", "interrupt")})
        check(gap_rep["status"] == "interrupted", "缺口轮次被换号写入中断")
        check(gap_rep["station_id"] == 1, "中断报告返回原站号 1")
        check(gap_rep["interrupt"]["code"] == "station_change_write", "中断原因=换号写入")
        check(gap_rep["interrupt"]["change_id"] == ch_body["id"], "中断原因关联换号单")
        check(gap_rep["attempts_used"] >= 1 and
              gap_rep["trials"][0]["result"] == "illegal_data_address",
              "已有证据（首次整段 0x02）保留")
        # 换号确实完成（真实 Modbus 写入 + 核验）
        meters = {m["id"]: m for m in (await http.get("/meters")).json()}
        check(meters["meter-a"]["station_id"] == 7 and meters["meter-a"]["sampling"] == "active",
              "换号已提交，meter-a 改走新站号 7 并恢复采样")
        # 换号完成后再开新轮次应允许（表已 active），且用新站号
        r = await http.post("/gaps", json={
            "meter_id": "meter-a", "start_address": 0, "end_address": 2, "max_attempts": 3})
        rep3 = r.json()
        check(r.status_code == 200 and rep3["status"] == "completed"
              and rep3["station_id"] == 7 and rep3["attempts_used"] == 1,
              "换号完成后新缺口轮次以新站号 7 整段读成功")

        # 5) 暂停准入：给 meter-b 注入长静默并发起待核验换号，再试缺口 -> 409
        await http.post("/simulators/meter-b/faults",
                        json={"new_id_silent_seconds": 8})
        chb = await http.post("/changes", json={
            "meter_id": "meter-b", "new_station_id": 8, "verify_window_s": 0.6})
        check(chb.json()["status"] == "pending_verification", "meter-b 进入待核验暂停")
        r = await http.post("/gaps", json={
            "meter_id": "meter-b", "start_address": 0, "end_address": 3, "max_attempts": 3})
        check(r.status_code == 409 and "换号暂停" in r.json()["detail"],
              "暂停表的新试读被直接 409 退回")

    print("\nE2E ALL CHECKS PASSED")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: (cleanup(), sys.exit(0)))
    try:
        asyncio.run(main())
    except Exception:
        cleanup()
        raise
    else:
        cleanup()
