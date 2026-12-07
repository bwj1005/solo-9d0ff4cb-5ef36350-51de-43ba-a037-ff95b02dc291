"""Modbus TCP 客户端封装（pymodbus 异步客户端）。

每次调用使用短连接 + 单次尝试（retries=0），保证演练语义确定：
- BusTimeout          已发出请求但应答超时（含"写已生效但应答丢失"）
- BusUnreachable      TCP 连接都建立不了
- BusIllegalAddress   Modbus 异常应答 0x02 非法数据地址（缺口的确定性证据）
- BusError            其它总线错误（含其它 Modbus 异常应答）
"""
from __future__ import annotations

import asyncio

from pymodbus.client import AsyncModbusTcpClient
from pymodbus.exceptions import ModbusException

SERIAL_ADDR, SERIAL_REGS = 0, 4   # 保持寄存器：8 字符序列号
STATION_ADDR = 10                 # 保持寄存器：站号
READING_ADDR, READING_REGS = 0, 3  # 输入寄存器：流量/压力/温度

EX_ILLEGAL_DATA_ADDRESS = 0x02


class BusError(Exception):
    """网关与表通信失败。"""


class BusTimeout(BusError):
    """请求已发出，应答未回来。"""


class BusUnreachable(BusError):
    """TCP 连接失败。"""


class BusIllegalAddress(BusError):
    """表计回了 Modbus 异常码 0x02（非法数据地址）：该地址不存在。"""

    def __init__(self, message: str, exception_code: int = EX_ILLEGAL_DATA_ADDRESS):
        super().__init__(message)
        self.exception_code = exception_code


async def _call(host: str, port: int, timeout: float, op):
    client = AsyncModbusTcpClient(host, port=port, timeout=timeout, retries=0)
    try:
        ok = await client.connect()
        if not ok or not client.connected:
            raise BusUnreachable(f"无法连接 {host}:{port}")
        resp = await op(client)
        if getattr(resp, "isError", lambda: True)():
            code = getattr(resp, "exception_code", None)
            if code == EX_ILLEGAL_DATA_ADDRESS:
                raise BusIllegalAddress(
                    f"Modbus 非法数据地址异常 (exception_code=0x{code:02x}): {resp}", code)
            raise BusError(f"Modbus 异常应答: {resp}")
        return resp
    except (BusUnreachable, BusError):
        raise
    except ModbusException as exc:
        msg = str(exc)
        if "No response received" in msg:
            raise BusTimeout(f"{host}:{port} 不应答") from exc
        if "Not connected" in msg or "Connection" in type(exc).__name__:
            raise BusUnreachable(msg) from exc
        raise BusError(msg) from exc
    except (OSError, asyncio.TimeoutError) as exc:
        raise BusUnreachable(str(exc)) from exc
    finally:
        client.close()


def _decode_serial(regs: list[int]) -> str:
    raw = b"".join(r.to_bytes(2, "big") for r in regs)
    return raw.decode("ascii", "replace").strip()


async def read_serial(host: str, port: int, station_id: int, timeout: float) -> str:
    resp = await _call(host, port, timeout, lambda c: c.read_holding_registers(
        SERIAL_ADDR, count=SERIAL_REGS, device_id=station_id))
    return _decode_serial(resp.registers)


async def read_input_registers(host: str, port: int, station_id: int,
                               address: int, count: int, timeout: float) -> list[int]:
    """读任意连续输入寄存器（FC 0x04），返回原始寄存器值列表。"""
    resp = await _call(host, port, timeout, lambda c: c.read_input_registers(
        address, count=count, device_id=station_id))
    return list(resp.registers)


async def read_reading(host: str, port: int, station_id: int, timeout: float) -> dict:
    regs = await read_input_registers(host, port, station_id,
                                       READING_ADDR, READING_REGS, timeout)
    flow, pressure, temp = regs
    return {"flow": flow / 10.0, "pressure": pressure / 100.0, "temperature": temp / 10.0}


async def write_station_id(host: str, port: int, station_id: int, new_id: int, timeout: float) -> None:
    await _call(host, port, timeout, lambda c: c.write_register(
        STATION_ADDR, new_id, device_id=station_id))
