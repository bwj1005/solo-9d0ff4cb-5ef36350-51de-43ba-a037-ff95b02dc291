"""本地样例表：asyncio Modbus TCP 服务器 + HTTP 故障注入控制口。

寄存器模型
----------
保持寄存器 (FC 0x03 读, FC 0x06 写):
  0..3  序列号，8 个 ASCII 字符，每寄存器 2 字符，如 "PMTR0001"
  10    站号 (1..247)，可写；写成功后本表改用新站号应答

输入寄存器 (FC 0x04 读):
  0     流量 x10（动态）
  1     压力 x100（动态）
  2     温度 x10（动态）
  3..N  普通输入寄存器（确定性演示值，N 由 INPUT_REG_COUNT 配置，默认 16）
  显式缺口 input_gaps 中的地址（以及 N 以外的地址）读时回
        非法数据地址异常 (0x02)，用于演练"整段连读被一处缺口打断"。

故障注入（HTTP 控制口）：
  drop_write_responses    写站号已生效，但不回写应答（客户端看到的只是超时）
  new_id_silent_seconds   改号后 N 秒内新站号不应答（模拟核验超时）
  old_id_linger           改号后旧站号仍继续应答（证据冲突，阻断提交）

输入寄存器缺口可经环境变量 INPUT_GAPS（逗号分隔地址）/ INPUT_REG_COUNT
配置，也可在运行期经 POST /control/input-config 调整。
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
import struct
import time
from dataclasses import asdict, dataclass
from typing import Annotated

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field


class FaultsUpdate(BaseModel):
    drop_write_responses: bool | None = None
    new_id_silent_seconds: float | None = None
    old_id_linger: bool | None = None


class ResetRequest(BaseModel):
    station_id: int | None = None


class InputConfigUpdate(BaseModel):
    gaps: list[Annotated[int, Field(ge=0, le=65535)]] | None = None
    input_reg_count: int | None = Field(default=None, ge=1, le=65536)

SERIAL_ADDR = 0          # 4 个保持寄存器 = 8 字符序列号
SERIAL_REGS = 4
STATION_ADDR = 10        # 站号保持寄存器
READING_ADDR = 0         # 3 个输入寄存器（流量/压力/温度）
READING_REGS = 3
DEFAULT_INPUT_REG_COUNT = 16   # 输入寄存器建模窗口 0..15（与缺口试读上限 16 对齐）
MAX_INPUT_ADDR = 65535

EX_ILLEGAL_FUNCTION = 0x01
EX_ILLEGAL_ADDRESS = 0x02
EX_ILLEGAL_VALUE = 0x03

log = logging.getLogger("meter-sim")


@dataclass
class Faults:
    drop_write_responses: bool = False
    new_id_silent_seconds: float = 0.0
    old_id_linger: bool = False


@dataclass
class Counters:
    requests_answered: int = 0
    station_writes: int = 0
    dropped_write_responses: int = 0


class MeterSim:
    """一台样例表：只应答当前站号，其余站号静默（如同真实总线）。"""

    def __init__(self, meter_id: str, serial: str, station_id: int,
                 input_gaps: list[int] | set[int] | None = None,
                 input_reg_count: int = DEFAULT_INPUT_REG_COUNT):
        self.meter_id = meter_id
        self.serial = (serial + " " * 8)[:8]
        self.station_id = station_id
        self.old_station_id: int | None = None
        self.faults = Faults()
        self.counters = Counters()
        self._silent_until = 0.0
        # 输入寄存器建模窗口：0..input_reg_count-1 为已实现地址，
        # 其中 input_gaps 显式挖空（读回非法数据地址 0x02）。
        self.default_input_reg_count = input_reg_count
        self.input_reg_count = input_reg_count
        self.default_input_gaps = set(input_gaps or ())
        self.input_gaps: set[int] = set(self.default_input_gaps)

    # ---------------- 寄存器 ----------------
    def _serial_regs(self) -> list[int]:
        b = self.serial.encode("ascii")
        return [(b[i] << 8) | b[i + 1] for i in range(0, 8, 2)]

    @staticmethod
    def _reading_regs() -> list[int]:
        t = time.monotonic()
        flow = 120.0 + 30.0 * math.sin(t / 15.0)
        pressure = 4.2 + 0.3 * math.sin(t / 20.0)
        temp = 22.0 + 2.0 * math.sin(t / 30.0)
        return [int(flow * 10) & 0xFFFF, int(pressure * 100) & 0xFFFF, int(temp * 10) & 0xFFFF]

    def _holding(self, addr: int) -> int | None:
        if SERIAL_ADDR <= addr < SERIAL_ADDR + SERIAL_REGS:
            return self._serial_regs()[addr - SERIAL_ADDR]
        if addr == STATION_ADDR:
            return self.station_id
        return None

    def _input(self, addr: int) -> int | None:
        """输入寄存器取值；返回 None 表示该地址不存在（回非法数据地址）。"""
        if addr in self.input_gaps:
            return None  # 显式配置的缺口
        if READING_ADDR <= addr < READING_ADDR + READING_REGS:
            return self._reading_regs()[addr - READING_ADDR]
        if READING_REGS <= addr < self.input_reg_count:
            # 窗口内的普通输入寄存器：确定性演示值（地址相关，便于核对）
            return (addr * 100 + 7) & 0xFFFF
        return None

    # ---------------- PDU 处理 ----------------
    async def handle_pdu(self, uid: int, pdu: bytes) -> bytes | None:
        """返回应答 PDU；返回 None 表示不应答（客户端将超时）。"""
        now = time.monotonic()
        if uid == self.station_id:
            if now < self._silent_until:
                return None  # 新站号静默窗口
        elif (
            self.faults.old_id_linger
            and self.old_station_id is not None
            and uid == self.old_station_id
        ):
            pass  # 旧站号滞留，仍应答
        else:
            return None  # 非本表站号：静默

        fc = pdu[0]
        if fc in (0x03, 0x04):
            addr, qty = struct.unpack(">HH", pdu[1:5])
            if not 1 <= qty <= 125:
                return bytes([fc | 0x80, EX_ILLEGAL_VALUE])
            getter = self._holding if fc == 0x03 else self._input
            regs = []
            for i in range(qty):
                v = getter(addr + i)
                if v is None:
                    return bytes([fc | 0x80, EX_ILLEGAL_ADDRESS])
                regs.append(v)
            self.counters.requests_answered += 1
            data = struct.pack(">" + "H" * len(regs), *regs)
            return bytes([fc, len(data)]) + data

        if fc == 0x06:
            addr, value = struct.unpack(">HH", pdu[1:5])
            if addr != STATION_ADDR:
                return bytes([fc | 0x80, EX_ILLEGAL_ADDRESS])
            if not 1 <= value <= 247:
                return bytes([fc | 0x80, EX_ILLEGAL_VALUE])
            # 站号变更生效
            self.old_station_id = self.station_id
            self.station_id = value
            self.counters.station_writes += 1
            if self.faults.new_id_silent_seconds > 0:
                self._silent_until = now + self.faults.new_id_silent_seconds
            if self.faults.drop_write_responses:
                self.counters.dropped_write_responses += 1
                log.warning("station write applied (%s -> %s) but response dropped",
                            self.old_station_id, value)
                return None  # 丢应答：写已生效，客户端只看到超时
            log.info("station write applied (%s -> %s)", self.old_station_id, value)
            return pdu  # 正常回显

        return bytes([fc | 0x80, EX_ILLEGAL_FUNCTION])

    # ---------------- TCP 框架 ----------------
    async def handle_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        peer = writer.get_extra_info("peername")
        log.debug("connection from %s", peer)
        try:
            while True:
                hdr = await reader.readexactly(7)
                tid, pid, length, uid = struct.unpack(">HHHB", hdr)
                if pid != 0 or length < 2:
                    log.warning("bad MBAP from %s, closing", peer)
                    break
                pdu = await reader.readexactly(length - 1)
                resp = await self.handle_pdu(uid, pdu)
                if resp is None:
                    continue  # 不应答
                out = struct.pack(">HHHB", tid, 0, len(resp) + 1, uid) + resp
                writer.write(out)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError):
            pass
        finally:
            writer.close()

    def input_config(self) -> dict:
        return {
            "input_reg_count": self.input_reg_count,
            "gaps": sorted(self.input_gaps),
        }

    def update_input_config(self, gaps: list[int] | None = None,
                            input_reg_count: int | None = None) -> dict:
        if input_reg_count is not None:
            if not 1 <= input_reg_count <= MAX_INPUT_ADDR + 1:
                raise ValueError("input_reg_count 超出允许范围")
            self.input_reg_count = input_reg_count
        if gaps is not None:
            bad = [a for a in gaps if not 0 <= a <= MAX_INPUT_ADDR]
            if bad:
                raise ValueError(f"缺口地址越界: {bad}")
            self.input_gaps = set(gaps)
        return self.input_config()

    def state(self) -> dict:
        return {
            "meter_id": self.meter_id,
            "serial": self.serial.strip(),
            "station_id": self.station_id,
            "old_station_id": self.old_station_id,
            "silent_remaining_s": round(max(0.0, self._silent_until - time.monotonic()), 3),
            "faults": asdict(self.faults),
            "counters": asdict(self.counters),
            "input_config": self.input_config(),
        }

    def reset(self, station_id: int | None = None):
        self.station_id = station_id if station_id is not None else self.station_id
        self.old_station_id = None
        self.faults = Faults()
        self.counters = Counters()
        self._silent_until = 0.0
        # 缺口配置恢复为启动时的环境配置
        self.input_reg_count = self.default_input_reg_count
        self.input_gaps = set(self.default_input_gaps)


# ---------------- HTTP 控制口 ----------------
def make_control_app(sim: MeterSim):
    app = FastAPI(title=f"meter-sim {sim.meter_id}", docs_url=None)

    @app.get("/control/state")
    async def get_state():
        return sim.state()

    @app.post("/control/faults")
    async def set_faults(update: FaultsUpdate):
        for k, v in update.model_dump(exclude_none=True).items():
            setattr(sim.faults, k, v)
        return sim.state()

    @app.get("/control/input-config")
    async def get_input_config():
        return sim.input_config()

    @app.post("/control/input-config")
    async def set_input_config(update: InputConfigUpdate):
        try:
            return sim.update_input_config(gaps=update.gaps,
                                           input_reg_count=update.input_reg_count)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @app.post("/control/reset")
    async def do_reset(req: ResetRequest | None = None):
        sim.reset(req.station_id if req else None)
        return sim.state()

    return app


def _parse_gaps(raw: str | None) -> set[int]:
    if not raw:
        return set()
    gaps = set()
    for part in raw.split(","):
        part = part.strip()
        if part:
            gaps.add(int(part))
    return gaps


async def _serve():
    import uvicorn

    meter_id = os.environ.get("METER_ID", "meter-a")
    serial = os.environ.get("SERIAL", "PMTR0001")
    station_id = int(os.environ.get("STATION_ID", "1"))
    modbus_port = int(os.environ.get("MODBUS_PORT", "1502"))
    control_port = int(os.environ.get("CONTROL_PORT", "9001"))
    input_gaps = _parse_gaps(os.environ.get("INPUT_GAPS"))
    input_reg_count = int(os.environ.get("INPUT_REG_COUNT", str(DEFAULT_INPUT_REG_COUNT)))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    sim = MeterSim(meter_id, serial, station_id,
                   input_gaps=input_gaps, input_reg_count=input_reg_count)
    server = await asyncio.start_server(sim.handle_conn, "0.0.0.0", modbus_port)
    log.info("%s Modbus TCP on :%s station_id=%s serial=%s input_gaps=%s input_reg_count=%s",
             meter_id, modbus_port, station_id, serial.strip(),
             sorted(input_gaps), input_reg_count)
    cfg = uvicorn.Config(make_control_app(sim), host="0.0.0.0", port=control_port, log_level="warning")
    await asyncio.gather(server.serve_forever(), uvicorn.Server(cfg).serve())


if __name__ == "__main__":
    asyncio.run(_serve())
