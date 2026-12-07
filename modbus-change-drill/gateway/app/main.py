"""FastAPI 网关：换号演练 API + 输入寄存器缺口试读 + 样表故障注入代理。"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, model_validator

from .config import Settings
from .drill import (
    GAP_DEFAULT_INTERVAL_S,
    GAP_MAX_ATTEMPTS,
    GAP_MAX_RANGE,
    Drill,
    DrillError,
)


class ChangeRequest(BaseModel):
    meter_id: str
    new_station_id: int = Field(ge=1, le=247)
    verify_window_s: float | None = Field(
        default=None, ge=0.5, le=60,
        description="核验窗口秒数；缺省用网关配置。调小可快速演示核验超时。")


class GapRequest(BaseModel):
    """输入寄存器缺口试读请求：选表 + 连续地址范围（最多 16 个）+ 试读次数上限。"""
    meter_id: str = Field(description="样表 ID，如 meter-a")
    start_address: int = Field(ge=0, le=65535, description="起始输入寄存器地址（含）")
    end_address: int = Field(ge=0, le=65535, description="结束输入寄存器地址（含）")
    max_attempts: int = Field(
        ge=1, le=GAP_MAX_ATTEMPTS,
        description="试读次数上限（每次试读都计数，超时也算）；服务端硬封顶 64")
    interval_s: float = Field(
        default=GAP_DEFAULT_INTERVAL_S, ge=0, le=5,
        description="两次试读之间的让出间隔秒数，给同表巡检与换号留执行机会")

    @model_validator(mode="after")
    def _validate_range(self) -> "GapRequest":
        if self.end_address < self.start_address:
            raise ValueError("end_address 不能小于 start_address（范围需连续且起≤止）")
        count = self.end_address - self.start_address + 1
        if count > GAP_MAX_RANGE:
            raise ValueError(f"连续地址范围最多 {GAP_MAX_RANGE} 个寄存器，当前 {count} 个")
        return self


class FaultsUpdate(BaseModel):
    drop_write_responses: bool | None = Field(
        default=None, description="写站号已生效但不回应答（客户端只见超时）")
    new_id_silent_seconds: float | None = Field(
        default=None, description="改号后新站号静默秒数（模拟核验超时）")
    old_id_linger: bool | None = Field(
        default=None, description="改号后旧站号仍应答（证据冲突）")


class InputConfigUpdate(BaseModel):
    """样表输入寄存器缺口配置（透传到样表控制口）。"""
    gaps: list[Annotated[int, Field(ge=0, le=65535)]] | None = Field(
        default=None, description="设为缺口的输入寄存器地址列表（读回 0x02 非法数据地址）")
    input_reg_count: int | None = Field(
        default=None, ge=1, le=65536, description="输入寄存器建模窗口长度（从地址 0 起）")


class ResetRequest(BaseModel):
    station_id: int | None = Field(default=None, ge=1, le=247)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    drill = Drill(settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        logging.getLogger("pymodbus").setLevel(logging.WARNING)
        await drill.start_sampler()
        yield
        await drill.stop_sampler()

    app = FastAPI(
        title="泵站 Modbus 换号演练网关",
        version="1.1.0",
        description=(
            "值班员选表和新站号发起换号；只有旧号不再应答且新号读到同一序列号才改走新号；"
            "证据不足标为待核验，复查只读。\n\n"
            "另提供**输入寄存器缺口试读** `POST /gaps`：选样表、填连续地址范围（≤16）与"
            "试读次数上限，先整段连读、再逐单地址取证；读成功记可读，仅单地址收到 0x02 "
            "非法数据地址才记缺失，超时同样计数，无证据地址列待确认；期间本表一旦发出"
            "换号写入，本轮立即中断并返回原站号与已有证据。"
        ),
        lifespan=lifespan,
    )
    app.state.drill = drill

    @app.exception_handler(DrillError)
    async def drill_error_handler(_req, exc: DrillError):
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    # ---------------- 表计与采样 ----------------
    @app.get("/")
    async def root():
        return {"service": "modbus-change-drill-gateway", "docs": "/docs",
                "meters": [m.cfg.id for m in drill.meters.values()]}

    @app.get("/meters")
    async def list_meters():
        return drill.list_meters()

    @app.get("/meters/{meter_id}")
    async def get_meter(meter_id: str):
        return drill.get_meter(meter_id).view()

    @app.post("/meters/{meter_id}/sample")
    async def sample_meter(meter_id: str):
        """手动采样：返回读数及耗时。其它表核验未结束不影响本接口。"""
        return await drill.sample_now(meter_id)

    # ---------------- 换号演练 ----------------
    @app.post("/changes", status_code=201)
    async def start_change(req: ChangeRequest):
        """发起换号：占用则退回（原表照常采样）；否则暂停本表采样、写站号、窗口内取证。"""
        ch = await drill.start_change(req.meter_id, req.new_station_id, req.verify_window_s)
        return ch.view()

    @app.get("/changes")
    async def list_changes():
        return [ch.view() for ch in drill.changes.values()]

    @app.get("/changes/{change_id}")
    async def get_change(change_id: str):
        return drill.get_change(change_id).view()

    @app.post("/changes/{change_id}/recheck")
    async def recheck(change_id: str):
        """只读复查：重复取证，不再写站号。"""
        return (await drill.recheck(change_id)).view()

    # ---------------- 输入寄存器缺口试读 ----------------
    @app.post("/gaps")
    async def start_gap(req: GapRequest):
        """查找连续输入寄存器范围内的缺失地址。

        同步跑完本轮并返回完整报告：本轮站号（原站号）、每次试读的地址范围与结果、
        每个地址的可读/缺失/待确认结论；次数用完或全部查清即结束；
        期间本表发出换号写入则本轮中断，返回原站号、已有证据与中断原因。
        本表已因换号暂停时直接 409 退回。
        """
        rnd = await drill.start_gap(
            req.meter_id, req.start_address, req.end_address,
            req.max_attempts, req.interval_s)
        return rnd.view()

    @app.get("/gaps")
    async def list_gaps():
        """列出全部缺口试读轮次（含进行中轮次的已完成试读）。"""
        return [g.view() for g in drill.gaps.values()]

    @app.get("/gaps/{gap_id}")
    async def get_gap(gap_id: str):
        """查看某一轮缺口试读的完整报告。"""
        return drill.get_gap(gap_id).view()

    # ---------------- 样表故障注入 / 缺口配置代理（演示用） ----------------
    async def _proxy(meter_id: str, method: str, path: str, body: dict | None = None):
        m = drill.get_meter(meter_id)
        url = m.cfg.control_url + path
        async with httpx.AsyncClient(timeout=5) as client:
            try:
                resp = await client.request(method, url, json=body)
                resp.raise_for_status()
            except httpx.HTTPError as exc:
                raise DrillError(502, f"样表 {meter_id} 控制口不可达: {exc}") from exc
        return resp.json()

    @app.get("/simulators/{meter_id}/state")
    async def sim_state(meter_id: str):
        return await _proxy(meter_id, "GET", "/control/state")

    @app.post("/simulators/{meter_id}/faults")
    async def sim_faults(meter_id: str, update: FaultsUpdate):
        return await _proxy(meter_id, "POST", "/control/faults",
                            update.model_dump(exclude_none=True))

    @app.get("/simulators/{meter_id}/input-config")
    async def sim_input_config(meter_id: str):
        """查看样表输入寄存器建模窗口与已配置缺口。"""
        return await _proxy(meter_id, "GET", "/control/input-config")

    @app.post("/simulators/{meter_id}/input-config")
    async def sim_set_input_config(meter_id: str, update: InputConfigUpdate):
        """配置样表输入寄存器缺口（如 {"gaps":[4,9,13]}），供缺口试读演练。"""
        return await _proxy(meter_id, "POST", "/control/input-config",
                            update.model_dump(exclude_none=True))

    @app.post("/simulators/{meter_id}/reset")
    async def sim_reset(meter_id: str, req: ResetRequest | None = None):
        return await _proxy(meter_id, "POST", "/control/reset",
                            req.model_dump() if req else None)

    return app


app = create_app()
