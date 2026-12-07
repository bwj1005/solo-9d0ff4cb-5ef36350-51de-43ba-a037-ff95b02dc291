"""换号演练状态机。

流程：预检（占用检查 + 读当前序列号）→ 暂停该表采样 → 写站号 → 核验窗口内反复取证：
  提交条件（两条同时具备才改走新号）：
    1. 旧站号不再应答
    2. 新站号读到与预检一致的序列号
  窗口耗尽仍证据不足 → 标为待核验（pending_verification），该表采样保持暂停。
  复查（recheck）只读：重复取证，绝不再写站号。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from . import bus
from .config import MeterConfig, Settings

COMMITTED = "committed"
PENDING = "pending_verification"
VERIFYING = "verifying"

# ---------------- 输入寄存器缺口试读 ----------------
GAP_RUNNING = "running"
GAP_COMPLETED = "completed"
GAP_INTERRUPTED = "interrupted"

FINISH_RESOLVED = "resolved"                    # 范围内每个地址都有结论
FINISH_ATTEMPTS_EXHAUSTED = "attempts_exhausted"  # 次数用完，仍有待确认地址
INTERRUPT_CHANGE_WRITE = "station_change_write"  # 本轮期间本表发出了换号写入

VERDICT_READABLE = "readable"     # 读成功覆盖到的地址
VERDICT_MISSING = "missing"       # 仅单地址试读收到 0x02 非法数据地址
VERDICT_PENDING = "pending"       # 尚无证据，待确认

TRIAL_READABLE = "readable"
TRIAL_ILLEGAL_ADDRESS = "illegal_data_address"
TRIAL_TIMEOUT = "timeout"
TRIAL_UNREACHABLE = "unreachable"
TRIAL_ERROR = "error"

GAP_MAX_RANGE = 16                # 一次请求的连续地址最多 16 个寄存器
GAP_MAX_ATTEMPTS = 64             # 服务端对试读次数上限的硬封顶
GAP_DEFAULT_INTERVAL_S = 0.1     # 两次试读之间的让出间隔


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class DrillError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


@dataclass
class MeterState:
    cfg: MeterConfig
    station_id: int
    serial: str | None = None
    sampling: str = "active"           # active | paused
    active_change_id: str | None = None
    last_reading: dict | None = None
    last_sample_at: str | None = None
    last_error: str | None = None
    # 换号写入世代：每发出一次站号写入 +1。缺口轮次发起时记录世代，
    # 轮询发现世代变化即中断——即使换号在下次排到试读前已完成。
    change_write_seq: int = 0
    last_change_write: dict | None = None

    def view(self) -> dict:
        return {
            "id": self.cfg.id,
            "host": self.cfg.host,
            "port": self.cfg.port,
            "station_id": self.station_id,
            "serial": self.serial,
            "sampling": self.sampling,
            "active_change_id": self.active_change_id,
            "last_reading": self.last_reading,
            "last_sample_at": self.last_sample_at,
            "last_error": self.last_error,
            "control_url": self.cfg.control_url,
            "change_write_seq": self.change_write_seq,
        }


@dataclass
class ChangeRecord:
    id: str
    meter_id: str
    old_station_id: int
    new_station_id: int
    serial_expected: str
    status: str = VERIFYING
    write_response: str | None = None  # ok | timeout | error: ...
    evidence: dict = field(default_factory=lambda: {
        "old_id_silent": None,
        "old_id_serial": None,
        "new_id_serial": None,
        "verify_attempts": 0,
        "rechecks": 0,
    })
    timeline: list = field(default_factory=list)
    created_at: str = field(default_factory=_now_iso)
    updated_at: str = field(default_factory=_now_iso)

    def log(self, event: str, **detail):
        self.timeline.append({"t": _now_iso(), "event": event, **detail})
        self.updated_at = _now_iso()

    def view(self) -> dict:
        return asdict(self)


@dataclass
class GapTrial:
    """一次试读：对一个连续地址范围发一次 FC 0x04；每次试读都计数。"""
    seq: int
    at: str
    kind: str                    # range（多地址连读）| single（单地址试读）
    start_address: int
    end_address: int
    count: int
    station_id: int              # 本次试读实际使用的站号（本轮原站号）
    result: str                  # TRIAL_* 之一
    elapsed_ms: float
    exception_code: int | None = None
    detail: str | None = None
    values: list[int] | None = None  # 读成功时的原始寄存器值

    @property
    def is_single_illegal(self) -> bool:
        return (self.kind == "single"
                and self.result == TRIAL_ILLEGAL_ADDRESS
                and self.exception_code == 0x02)


@dataclass
class GapAddress:
    address: int
    verdict: str = VERDICT_PENDING   # readable | missing | pending
    evidence_trial: int | None = None
    exception_code: int | None = None
    note: str | None = None


@dataclass
class GapRound:
    """一轮缺口查找：固定原站号、固定地址范围与次数上限。"""
    id: str
    meter_id: str
    station_id: int                # 本轮站号（发起时表计的原站号，中断后也原样返回）
    start_address: int
    end_address: int
    max_attempts: int
    interval_s: float
    change_epoch: int             # 发起时 MeterState.change_write_seq
    status: str = GAP_RUNNING     # running | completed | interrupted
    finish_reason: str | None = None   # resolved | attempts_exhausted | station_change_write
    interrupt: dict | None = None
    trials: list[GapTrial] = field(default_factory=list)
    addresses: list[GapAddress] = field(default_factory=list)
    timeline: list[dict] = field(default_factory=list)
    created_at: str = field(default_factory=_now_iso)
    updated_at: str = field(default_factory=_now_iso)

    def __post_init__(self):
        if not self.addresses:
            self.addresses = [
                GapAddress(address=a) for a in range(self.start_address, self.end_address + 1)
            ]

    @property
    def attempts_used(self) -> int:
        return len(self.trials)

    def address_state(self, addr: int) -> GapAddress:
        return self.addresses[addr - self.start_address]

    def next_pending_address(self) -> int | None:
        """按地址升序返回第一个尚无证据的地址；全部有结论则 None。"""
        for item in self.addresses:
            if item.verdict == VERDICT_PENDING:
                return item.address
        return None

    def counts(self) -> dict[str, int]:
        c = {VERDICT_READABLE: 0, VERDICT_MISSING: 0, VERDICT_PENDING: 0}
        for item in self.addresses:
            c[item.verdict] += 1
        return c

    def log(self, event: str, **detail):
        self.timeline.append({"t": _now_iso(), "event": event, **detail})
        self.updated_at = _now_iso()

    def view(self) -> dict:
        data = asdict(self)
        data["attempts_used"] = self.attempts_used
        data["counts"] = self.counts()
        data["range"] = {
            "start_address": self.start_address,
            "end_address": self.end_address,
            "count": self.end_address - self.start_address + 1,
        }
        return data


class _GapInterrupted(Exception):
    """内部控制信号：检测到本轮期间本表发出了换号写入。"""


class Drill:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.meters: dict[str, MeterState] = {
            m.id: MeterState(cfg=m, station_id=m.station_id) for m in settings.meters
        }
        self.changes: dict[str, ChangeRecord] = {}
        self.gaps: dict[str, GapRound] = {}
        self._locks = {mid: asyncio.Lock() for mid in self.meters}
        self._seq = itertools.count(1)
        self._gap_seq = itertools.count(1)
        self._sampler_task: asyncio.Task | None = None

    # ---------------- 基础 ----------------
    def get_meter(self, meter_id: str) -> MeterState:
        m = self.meters.get(meter_id)
        if m is None:
            raise DrillError(404, f"未知表计: {meter_id}")
        return m

    def list_meters(self) -> list[dict]:
        return [m.view() for m in self.meters.values()]

    def get_change(self, change_id: str) -> ChangeRecord:
        ch = self.changes.get(change_id)
        if ch is None:
            raise DrillError(404, f"未知换号单: {change_id}")
        return ch

    def get_gap(self, gap_id: str) -> GapRound:
        g = self.gaps.get(gap_id)
        if g is None:
            raise DrillError(404, f"未知缺口试读轮次: {gap_id}")
        return g

    # ---------------- 采样 ----------------
    async def sample_now(self, meter_id: str) -> dict:
        """值班员手动采样。不受其它表换号影响；本表在演练中则拒绝。"""
        m = self.get_meter(meter_id)
        if m.active_change_id is not None or m.sampling != "active":
            raise DrillError(409, f"表 {meter_id} 正在换号演练，采样已暂停")
        async with self._locks[meter_id]:
            return await self._do_sample(m)

    async def _do_sample(self, m: MeterState) -> dict:
        t0 = time.monotonic()
        cfg, timeout = m.cfg, self.settings.bus_timeout_s
        serial = await bus.read_serial(cfg.host, cfg.port, m.station_id, timeout)
        reading = await bus.read_reading(cfg.host, cfg.port, m.station_id, timeout)
        elapsed_ms = (time.monotonic() - t0) * 1000
        m.serial = serial
        m.last_reading = reading
        m.last_sample_at = _now_iso()
        m.last_error = None
        return {
            "meter_id": cfg.id,
            "station_id": m.station_id,
            "serial": serial,
            "reading": reading,
            "elapsed_ms": round(elapsed_ms, 1),
            "sampled_at": m.last_sample_at,
        }

    async def _sampler_loop(self):
        while True:
            await asyncio.sleep(self.settings.sample_interval_s)
            for m in self.meters.values():
                if m.sampling != "active" or m.active_change_id is not None:
                    continue  # 演练中的表暂停采样
                if self._locks[m.cfg.id].locked():
                    continue
                try:
                    async with self._locks[m.cfg.id]:
                        await self._do_sample(m)
                except Exception as exc:  # 采样失败不中断巡检
                    m.last_error = str(exc)

    async def start_sampler(self):
        if self._sampler_task is None:
            self._sampler_task = asyncio.create_task(self._sampler_loop())

    async def stop_sampler(self):
        if self._sampler_task is not None:
            self._sampler_task.cancel()
            try:
                await self._sampler_task
            except asyncio.CancelledError:
                pass
            self._sampler_task = None

    # ---------------- 换号 ----------------
    async def start_change(self, meter_id: str, new_station: int,
                           verify_window_s: float | None = None) -> ChangeRecord:
        m = self.get_meter(meter_id)
        async with self._locks[meter_id]:
            if m.active_change_id is not None:
                raise DrillError(409, f"表 {meter_id} 已有进行中的换号单 {m.active_change_id}")
            if new_station == m.station_id:
                raise DrillError(409, f"新站号 {new_station} 与当前站号相同")
            self._check_not_occupied_sync(meter_id, new_station)
            await self._check_not_occupied_on_bus(m, new_station)

            cfg, timeout = m.cfg, self.settings.bus_timeout_s
            try:
                serial_expected = await bus.read_serial(cfg.host, cfg.port, m.station_id, timeout)
            except bus.BusError as exc:
                raise DrillError(502, f"预检失败：站号 {m.station_id} 读不到序列号（{exc}），未做任何改动") from exc

            ch = ChangeRecord(
                id=f"CHG-{next(self._seq):04d}",
                meter_id=meter_id,
                old_station_id=m.station_id,
                new_station_id=new_station,
                serial_expected=serial_expected,
            )
            self.changes[ch.id] = ch
            m.active_change_id = ch.id
            m.sampling = "paused"  # 发出改号后暂停这台表的采样
            ch.log("created", note="预检通过，暂停本表采样", serial_expected=serial_expected)

            ch.log("write_sent", register=bus.STATION_ADDR, value=new_station)
            # 换号写入一经发出即推进世代：任何在跑的缺口轮次据此中止，
            # 且世代不会因随后提交完成而回退（保证"排到下一试读时换号已完成"仍中断）。
            m.change_write_seq += 1
            m.last_change_write = {
                "change_id": ch.id,
                "new_station_id": new_station,
                "at": _now_iso(),
            }
            try:
                await bus.write_station_id(cfg.host, cfg.port, m.station_id, new_station, timeout)
                ch.write_response = "ok"
            except bus.BusTimeout:
                # 写应答丢失：写可能已生效，只能靠核验取证
                ch.write_response = "timeout"
            except bus.BusError as exc:
                ch.write_response = f"error: {exc}"
            ch.log("write_response", result=ch.write_response)

            window = verify_window_s or self.settings.verify_window_s
            deadline = time.monotonic() + window
            while True:
                ch.evidence["verify_attempts"] += 1
                if await self._verify_once(m, ch):
                    self._commit(m, ch)
                    break
                if time.monotonic() >= deadline:
                    ch.status = PENDING
                    ch.log("pending_verification", note="证据不足，标为待核验；复查只读，不再写站号")
                    break
                await asyncio.sleep(0.3)
            return ch

    def _check_not_occupied_sync(self, meter_id: str, new_station: int):
        """全厂站号唯一策略：注册表内任何其它表占用即退回。"""
        for other in self.meters.values():
            if other.cfg.id != meter_id and other.station_id == new_station:
                raise DrillError(409, f"站号 {new_station} 已被 {other.cfg.id} 占用，退回")

    async def _check_not_occupied_on_bus(self, m: MeterState, new_station: int):
        """总线探测：目标端点上该站号若有设备应答，同样退回。"""
        cfg = m.cfg
        try:
            serial = await bus.read_serial(cfg.host, cfg.port, new_station,
                                           self.settings.bus_timeout_s)
        except (bus.BusTimeout, bus.BusUnreachable):
            return  # 静默 = 空闲
        raise DrillError(409, f"站号 {new_station} 在 {cfg.host}:{cfg.port} 已有设备应答 "
                              f"(serial={serial})，退回")

    async def _verify_once(self, m: MeterState, ch: ChangeRecord) -> bool:
        """一轮只读取证：旧号是否静默、新号序列号是否一致。"""
        cfg, timeout = m.cfg, self.settings.bus_timeout_s
        ev = ch.evidence
        try:
            ev["old_id_serial"] = await bus.read_serial(cfg.host, cfg.port,
                                                        ch.old_station_id, timeout)
            ev["old_id_silent"] = False
        except (bus.BusTimeout, bus.BusUnreachable):
            ev["old_id_silent"] = True
            ev["old_id_serial"] = None
        try:
            ev["new_id_serial"] = await bus.read_serial(cfg.host, cfg.port,
                                                        ch.new_station_id, timeout)
        except (bus.BusTimeout, bus.BusUnreachable):
            ev["new_id_serial"] = None
        ok = ev["old_id_silent"] is True and ev["new_id_serial"] == ch.serial_expected
        ch.log("verify", old_id_silent=ev["old_id_silent"],
               new_id_serial=ev["new_id_serial"], ok=ok)
        return ok

    def _commit(self, m: MeterState, ch: ChangeRecord):
        m.station_id = ch.new_station_id
        m.serial = ch.serial_expected
        m.sampling = "active"
        m.active_change_id = None
        ch.status = COMMITTED
        ch.log("committed", note="旧号不应答且新号序列号一致，改走新号，恢复采样")

    async def recheck(self, change_id: str) -> ChangeRecord:
        """只读复查：重复取证，绝不再写站号。"""
        ch = self.get_change(change_id)
        if ch.status == COMMITTED:
            raise DrillError(409, f"换号单 {change_id} 已提交，无需复查")
        m = self.meters[ch.meter_id]
        async with self._locks[ch.meter_id]:
            ch.evidence["rechecks"] += 1
            ch.log("recheck", note="只读复查")
            if await self._verify_once(m, ch):
                self._commit(m, ch)
            else:
                ch.status = PENDING
                ch.log("still_pending", note="证据仍不足")
            return ch

    # ---------------- 输入寄存器缺口试读 ----------------
    async def start_gap(self, meter_id: str, start_address: int, end_address: int,
                        max_attempts: int, interval_s: float) -> GapRound:
        """发起并跑完一轮缺口查找（HTTP 请求内等待终态，轮次同时入库可查）。

        准入：本表已因换号暂停（有进行中换号单或 sampling=paused）时直接 409 退回。
        """
        m = self.get_meter(meter_id)
        if m.active_change_id is not None or m.sampling != "active":
            raise DrillError(
                409,
                f"表 {meter_id} 已因换号暂停（换号单 {m.active_change_id}），"
                f"直接退回新的缺口试读；请先完成或复查该换号单")
        count = end_address - start_address + 1
        if count > GAP_MAX_RANGE:
            raise DrillError(422, f"连续地址范围最多 {GAP_MAX_RANGE} 个寄存器，当前 {count} 个")
        max_attempts = min(max_attempts, GAP_MAX_ATTEMPTS)

        rnd = GapRound(
            id=f"GAP-{next(self._gap_seq):04d}",
            meter_id=meter_id,
            station_id=m.station_id,          # 锁定本轮原站号
            start_address=start_address,
            end_address=end_address,
            max_attempts=max_attempts,
            interval_s=interval_s,
            change_epoch=m.change_write_seq,
        )
        self.gaps[rnd.id] = rnd
        rnd.log("created", note="开始缺口试读", station_id=rnd.station_id,
                range=rnd.view()["range"], max_attempts=max_attempts,
                interval_s=interval_s)
        await self._run_gap_round(rnd, m)
        return rnd

    def _gap_interrupted(self, rnd: GapRound, m: MeterState) -> bool:
        """换号写入世代是否已推进；推进即中断本轮（不回退、不依赖换号是否完成）。"""
        return m.change_write_seq != rnd.change_epoch

    def _mark_gap_interrupted(self, rnd: GapRound, m: MeterState):
        ev = m.last_change_write or {}
        rnd.status = GAP_INTERRUPTED
        rnd.finish_reason = INTERRUPT_CHANGE_WRITE
        rnd.interrupt = {
            "code": INTERRUPT_CHANGE_WRITE,
            "message": (
                f"本表已发出换号写入（换号单 {ev.get('change_id')}，"
                f"目标站号 {ev.get('new_station_id')}），本轮缺口试读立即结束；"
                f"即使下一次排到试读时换号已完成，中断结论不变"),
            "change_id": ev.get("change_id"),
            "new_station_id": ev.get("new_station_id"),
            "write_at": ev.get("at"),
            "original_station_id": rnd.station_id,
        }
        rnd.log("interrupted", reason=INTERRUPT_CHANGE_WRITE,
                 change_id=ev.get("change_id"), new_station_id=ev.get("new_station_id"),
                 attempts_used=rnd.attempts_used, counts=rnd.counts())

    async def _run_gap_round(self, rnd: GapRound, m: MeterState):
        """调度策略：先整段连读一次；若整段成功则全部可读；否则按地址升序
        逐单地址试读——只有单地址收到 0x02 才把该地址定为缺失。

        每次试读都计数（超时/不可达同样计数）；两次试读之间 sleep 让出事件循环
        与表计锁，使同表后台巡检、手动采样和换号流程有执行机会。
        """
        try:
            # 第 1 次试读：整个连续范围一次 FC04
            await self._gap_probe(rnd, m, rnd.start_address, rnd.end_address)
            if self._gap_interrupted(rnd, m):
                self._mark_gap_interrupted(rnd, m)
                return

            # 后续试读：对尚无证据的地址逐个单读，直到全部查清或次数用完
            while rnd.attempts_used < rnd.max_attempts:
                addr = rnd.next_pending_address()
                if addr is None:
                    break  # 所有地址都已有可读/缺失结论
                await asyncio.sleep(rnd.interval_s)  # 两次试读之间：让出执行机会
                if self._gap_interrupted(rnd, m):
                    self._mark_gap_interrupted(rnd, m)
                    return
                await self._gap_probe(rnd, m, addr, addr)
                if self._gap_interrupted(rnd, m):
                    self._mark_gap_interrupted(rnd, m)
                    return

            pending = rnd.counts()[VERDICT_PENDING]
            rnd.status = GAP_COMPLETED
            rnd.finish_reason = FINISH_RESOLVED if pending == 0 else FINISH_ATTEMPTS_EXHAUSTED
            rnd.log("finished", finish_reason=rnd.finish_reason,
                     attempts_used=rnd.attempts_used, counts=rnd.counts())
        except _GapInterrupted:
            self._mark_gap_interrupted(rnd, m)

    async def _gap_probe(self, rnd: GapRound, m: MeterState,
                         start: int, end: int) -> GapTrial:
        """执行一次试读并据结果更新地址结论。每次调用恰好计数一次。"""
        seq = rnd.attempts_used + 1
        kind = "single" if start == end else "range"
        t0 = time.monotonic()
        trial = GapTrial(
            seq=seq, at=_now_iso(), kind=kind,
            start_address=start, end_address=end, count=end - start + 1,
            station_id=rnd.station_id, result=TRIAL_ERROR, elapsed_ms=0.0,
        )
        # 与同表采样/换号共用一把表级锁：总线访问串行化，避免并发事务；
        # 锁只覆盖单次试读，试读之间释放并 sleep，给巡检/换号留机会。
        async with self._locks[m.cfg.id]:
            # 排队等锁期间换号可能已经写入：发出读请求前先确认世代
            if self._gap_interrupted(rnd, m):
                raise _GapInterrupted()
            timeout = self.settings.bus_timeout_s
            try:
                regs = await bus.read_input_registers(
                    m.cfg.host, m.cfg.port, rnd.station_id,
                    start, end - start + 1, timeout)
                trial.result = TRIAL_READABLE
                trial.values = regs
                trial.detail = f"读成功，返回 {len(regs)} 个寄存器"
                self._apply_readable(rnd, start, end, seq)
            except bus.BusIllegalAddress as exc:
                trial.result = TRIAL_ILLEGAL_ADDRESS
                trial.exception_code = exc.exception_code
                trial.detail = str(exc)
                if kind == "single" and exc.exception_code == 0x02:
                    # 关键证据规则：只有单地址试读收到非法数据地址异常才记缺失
                    item = rnd.address_state(start)
                    item.verdict = VERDICT_MISSING
                    item.evidence_trial = seq
                    item.exception_code = exc.exception_code
                    item.note = "单地址试读收到 Modbus 0x02 非法数据地址异常"
                else:
                    # 多地址连读被一处缺口打断：只能说明区间内存在缺口，
                    # 不能把区间内任何具体地址定为缺失，留待单地址取证。
                    trial.detail += "；多地址异常不逐一定性，区间内地址继续单读取证"
            except bus.BusTimeout as exc:
                trial.result = TRIAL_TIMEOUT
                trial.detail = str(exc)
            except bus.BusUnreachable as exc:
                trial.result = TRIAL_UNREACHABLE
                trial.detail = str(exc)
            except bus.BusError as exc:
                trial.result = TRIAL_ERROR
                trial.detail = str(exc)
            finally:
                trial.elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
                rnd.trials.append(trial)
                rnd.updated_at = _now_iso()
        return trial

    @staticmethod
    def _apply_readable(rnd: GapRound, start: int, end: int, seq: int):
        """一次成功读覆盖的所有地址记为可读（已有缺失结论的不被覆盖）。"""
        for addr in range(start, end + 1):
            item = rnd.address_state(addr)
            if item.verdict == VERDICT_MISSING:
                continue
            item.verdict = VERDICT_READABLE
            if item.evidence_trial is None:
                item.evidence_trial = seq
            item.note = f"第 {seq} 次试读成功覆盖该地址"
