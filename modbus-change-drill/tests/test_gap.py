"""输入寄存器缺口试读自测：

- 缺口查找：整段连读被 0x02 打断后逐单地址取证，只有单地址 0x02 记缺失；
- 次数耗尽：试读次数封顶后，未取证地址一律待确认（超时同样计数）；
- 换号中断：试读间隙发起换号写入，本轮立即中断，返回原站号/已有证据/中断原因，
  即使换号在下次排到试读前已提交完成；
- 准入：本表因换号暂停时新试读直接 409；
- 协作：试读间隙同表手动采样照常执行；请求参数校验。
"""
from __future__ import annotations

import asyncio
import time

import httpx
import pytest

from app.config import MeterConfig, Settings
from app.main import create_app


@pytest.fixture
async def gap_env(sims):
    """与 conftest.sims 配对的网关：更短总线超时，便于超时/中断场景快速确定。"""
    meters = tuple(
        MeterConfig(id=r.sim.meter_id, host="127.0.0.1", port=r.modbus_port,
                    station_id=r.sim.station_id,
                    control_url=f"http://127.0.0.1:{r.control_port}")
        for r in sims
    )
    settings = Settings(meters=meters, sample_interval_s=0.5,
                        verify_window_s=1.0, bus_timeout_s=0.2)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test", timeout=30) as http:
            yield http, app.state.drill, sims


async def _wait_round(drill, min_trials: int = 1, timeout: float = 5.0):
    """轮询等待唯一/最新缺口轮次累积到至少 min_trials 次试读。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        await asyncio.sleep(0.01)
        if drill.gaps:
            rnd = next(reversed(drill.gaps.values()))
            if rnd.attempts_used >= min_trials:
                return rnd
    raise AssertionError(f"等待缺口轮次达到 {min_trials} 次试读超时")


async def test_gap_finds_configured_gaps_with_strict_evidence(gap_env):
    http, drill, sims = gap_env
    # 通过网关代理配置样表缺口（与 /docs 演示同一条路径）
    r = await http.post("/simulators/meter-a/input-config",
                         json={"gaps": [4, 9, 13]})
    assert r.status_code == 200
    assert r.json()["gaps"] == [4, 9, 13]
    assert sims[0].sim.input_gaps == {4, 9, 13}

    r = await http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 15,
        "max_attempts": 20, "interval_s": 0})
    assert r.status_code == 200
    rep = r.json()

    assert rep["id"].startswith("GAP-")
    assert rep["status"] == "completed"
    assert rep["finish_reason"] == "resolved"
    assert rep["station_id"] == 1                      # 本轮站号=发起时原站号
    assert rep["range"] == {"start_address": 0, "end_address": 15, "count": 16}
    assert rep["attempts_used"] == 17                   # 1 次整段 + 16 次单地址
    assert rep["counts"] == {"readable": 13, "missing": 3, "pending": 0}

    # 第 1 次试读是整段连读，收到 0x02，但多地址异常不逐一定性
    t0 = rep["trials"][0]
    assert t0["seq"] == 1 and t0["kind"] == "range"
    assert (t0["start_address"], t0["end_address"]) == (0, 15)
    assert t0["result"] == "illegal_data_address"
    assert t0["exception_code"] == 2
    assert t0["elapsed_ms"] >= 0

    by_addr = {a["address"]: a for a in rep["addresses"]}
    # 三个缺口都只能由对应的单地址 0x02 试读定罪
    for gap in (4, 9, 13):
        item = by_addr[gap]
        assert item["verdict"] == "missing"
        assert item["exception_code"] == 2
        assert item["evidence_trial"] is not None
        tr = rep["trials"][item["evidence_trial"] - 1]
        assert tr["kind"] == "single"
        assert tr["start_address"] == tr["end_address"] == gap
        assert tr["result"] == "illegal_data_address"
        assert tr["exception_code"] == 2
        assert tr["station_id"] == 1
    # 其余 13 个地址均有成功读证据
    for addr in range(16):
        if addr in (4, 9, 13):
            continue
        assert by_addr[addr]["verdict"] == "readable", addr
        tr = rep["trials"][by_addr[addr]["evidence_trial"] - 1]
        assert tr["result"] == "readable"

    # 每次试读都带地址范围与结果
    assert len(rep["trials"]) == rep["attempts_used"]
    for t in rep["trials"]:
        assert 1 <= t["seq"] <= 17
        assert t["start_address"] <= t["end_address"]
        assert t["result"] in {"readable", "illegal_data_address",
                               "timeout", "unreachable", "error"}

    # 轮次可经 GET 复查
    gid = rep["id"]
    r = await http.get("/gaps")
    assert r.status_code == 200 and any(g["id"] == gid for g in r.json())
    r = await http.get(f"/gaps/{gid}")
    assert r.status_code == 200 and r.json()["id"] == gid
    assert (await http.get("/gaps/GAP-9999")).status_code == 404


async def test_gap_whole_range_success_marks_all_readable_in_one_trial(gap_env):
    http, _, _ = gap_env
    await http.post("/simulators/meter-a/input-config", json={"gaps": []})

    r = await http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 15,
        "max_attempts": 5})
    assert r.status_code == 200
    rep = r.json()
    assert rep["status"] == "completed"
    assert rep["finish_reason"] == "resolved"
    assert rep["attempts_used"] == 1                  # 整段一次成功，无需单读
    assert rep["trials"][0]["kind"] == "range"
    assert rep["trials"][0]["result"] == "readable"
    assert len(rep["trials"][0]["values"]) == 16
    assert all(a["verdict"] == "readable" for a in rep["addresses"])
    assert rep["counts"] == {"readable": 16, "missing": 0, "pending": 0}


async def test_gap_attempts_exhausted_leaves_evidence_free_addresses_pending(gap_env):
    http, _, sims = gap_env
    await http.post("/simulators/meter-a/input-config", json={"gaps": [4]})

    # 上限 3：整段(1) + 地址0单读(2) + 地址1单读(3)，之后次数用完
    r = await http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 15,
        "max_attempts": 3, "interval_s": 0})
    assert r.status_code == 200
    rep = r.json()
    assert rep["status"] == "completed"
    assert rep["finish_reason"] == "attempts_exhausted"
    assert rep["attempts_used"] == 3
    assert [t["result"] for t in rep["trials"]] == [
        "illegal_data_address", "readable", "readable"]

    verdicts = {a["address"]: a["verdict"] for a in rep["addresses"]}
    assert verdicts[0] == "readable"
    assert verdicts[1] == "readable"
    # 地址 2 起没有任何单读证据；缺口地址 4 未被单读 0x02 定罪，仍待确认
    for addr in range(2, 16):
        assert verdicts[addr] == "pending", addr
    assert rep["counts"] == {"readable": 2, "missing": 0, "pending": 14}


async def test_gap_timeouts_count_as_attempts_and_leave_pending(gap_env):
    http, _, sims = gap_env
    # 让样表对当前站号彻底静默（TCP 正常、请求无应答）→ 客户端超时
    sims[0].sim._silent_until = time.monotonic() + 30

    r = await http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 2,
        "max_attempts": 3, "interval_s": 0})
    assert r.status_code == 200
    rep = r.json()
    assert rep["attempts_used"] == 3                  # 超时同样计数
    assert all(t["result"] == "timeout" for t in rep["trials"])
    assert all(t["elapsed_ms"] >= 0 for t in rep["trials"])
    assert rep["status"] == "completed"
    assert rep["finish_reason"] == "attempts_exhausted"
    assert all(a["verdict"] == "pending" for a in rep["addresses"])


async def test_gap_rejected_directly_while_meter_paused_by_change(gap_env):
    http, _, sims = gap_env
    await http.post("/simulators/meter-a/faults",
                    json={"new_id_silent_seconds": 5.0})
    ch = await http.post("/changes", json={
        "meter_id": "meter-a", "new_station_id": 7, "verify_window_s": 0.6})
    assert ch.status_code == 201
    assert ch.json()["status"] == "pending_verification"

    # 本表已因换号暂停 → 新试读直接 409 退回，不产生轮次
    r = await http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 3,
        "max_attempts": 3})
    assert r.status_code == 409
    assert "换号暂停" in r.json()["detail"]
    assert "GAP-" not in r.json()["detail"]
    assert (await http.get("/gaps")).json() == []


async def test_gap_round_interrupted_once_change_write_issued(gap_env):
    http, drill, sims = gap_env
    sims[0].sim.update_input_config(gaps=[4, 9])

    # 长间隔轮次放到后台任务，模拟值班员提交后本轮仍在逐地址试读
    gap_task = asyncio.create_task(http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 15,
        "max_attempts": 30, "interval_s": 0.6}))

    rnd = await _wait_round(drill, min_trials=1)
    gid = rnd.id

    # 两次试读之间发起正常换号（占用探测 + 核验约半秒，换号会在缺口下一次
    # 排到试读之前完成提交）
    ch_resp = await http.post("/changes", json={
        "meter_id": "meter-a", "new_station_id": 7, "verify_window_s": 2.0})
    assert ch_resp.status_code == 201
    ch = ch_resp.json()
    assert ch["status"] == "committed"

    gap_resp = await asyncio.wait_for(gap_task, timeout=15)
    assert gap_resp.status_code == 200
    rep = gap_resp.json()

    # 本轮被换号写入中断
    assert rep["status"] == "interrupted"
    assert rep["finish_reason"] == "station_change_write"
    assert rep["station_id"] == 1                    # 返回原站号
    assert rep["interrupt"] is not None
    assert rep["interrupt"]["code"] == "station_change_write"
    assert rep["interrupt"]["change_id"] == ch["id"]
    assert rep["interrupt"]["new_station_id"] == 7
    assert rep["interrupt"]["original_station_id"] == 1

    # 已有证据保留：整段非法 0x02 的试读仍在报告里，且所有试读都用原站号
    assert rep["attempts_used"] >= 1
    assert rep["trials"][0]["result"] == "illegal_data_address"
    assert all(t["station_id"] == 1 for t in rep["trials"])
    assert sum(rep["counts"].values()) == 16
    # 中断发生在逐地址定罪之前/期间，不能凭空出现缺失结论
    assert rep["counts"]["missing"] == 0

    # GET 复查得到同一中断报告
    got = (await http.get(f"/gaps/{gid}")).json()
    assert got["status"] == "interrupted"
    assert got["station_id"] == 1
    assert got["interrupt"]["change_id"] == ch["id"]

    # 换号本身已完成并改走新号——即便如此缺口轮次仍保持中断结论
    assert drill.meters["meter-a"].station_id == 7
    assert sims[0].sim.station_id == 7
    assert sims[0].sim.counters.station_writes == 1


async def test_same_meter_manual_sample_runs_between_gap_trials(gap_env):
    http, drill, sims = gap_env
    await http.post("/simulators/meter-a/input-config", json={"gaps": [5]})

    gap_task = asyncio.create_task(http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 15,
        "max_attempts": 30, "interval_s": 0.12}))
    rnd = await _wait_round(drill, min_trials=3)
    assert rnd.attempts_used >= 3

    # 试读间隙：同表巡检式手动采样必须能抢到总线并成功
    sr = await http.post("/meters/meter-a/sample")
    assert sr.status_code == 200
    body = sr.json()
    assert body["serial"] == "PMTR0001"
    assert set(body["reading"]) == {"flow", "pressure", "temperature"}
    assert body["elapsed_ms"] >= 0

    rep = (await asyncio.wait_for(gap_task, timeout=15)).json()
    assert rep["status"] == "completed"
    assert rep["finish_reason"] == "resolved"
    verdicts = {a["address"]: a["verdict"] for a in rep["addresses"]}
    assert verdicts[5] == "missing"
    assert all(v == "readable" for addr, v in verdicts.items() if addr != 5)


async def test_gap_request_validation_and_unknown_meter(gap_env):
    http, _, _ = gap_env

    # 范围 17 个寄存器 -> 422
    r = await http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 16,
        "max_attempts": 5})
    assert r.status_code == 422

    # 起>止 -> 422
    r = await http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 10, "end_address": 5,
        "max_attempts": 5})
    assert r.status_code == 422

    # 次数上限 0 -> 422
    r = await http.post("/gaps", json={
        "meter_id": "meter-a", "start_address": 0, "end_address": 3,
        "max_attempts": 0})
    assert r.status_code == 422

    # 未知表 -> 404
    r = await http.post("/gaps", json={
        "meter_id": "nope", "start_address": 0, "end_address": 3,
        "max_attempts": 3})
    assert r.status_code == 404
