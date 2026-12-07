# 泵站 Modbus 换号演练网关

泵站仪表改了 Modbus 站号、写入应答却可能没回来——本系统用 FastAPI 做网关，
接两台本地样例表，**真实走 Modbus TCP** 读序列号/读数、写站号，演练"安全换号"：

> 只有**旧号不再应答**且**新号读到同一序列号**，才改走新号；
> 证据不足标为**待核验**，复查**只读**，绝不再写站号。

此外新增**输入寄存器缺口试读**：巡检连读一段输入寄存器时，一处缺口（Modbus
0x02 非法数据地址）会让整段报错。值班员在 `/docs` 选样表、填连续地址范围
（最多 16 个）和试读次数上限，网关先整段连读、再逐单地址取证，把缺口找出来：

> 读成功的地址记**可读**；**只有单地址试读**收到 0x02 才记**缺失**；
> 超时/不可达/其它异常同样计数但不定罪，无证据地址列**待确认**。
> 两次试读之间让出执行机会给同表巡检与换号；本表一旦发出换号写入，
> 本轮立即中断，返回**原站号、已有证据、中断原因**。

## 架构

```
                ┌──────────────┐   Modbus TCP    ┌─────────────────┐
  值班员 ──────▶ │ FastAPI 网关  │ ──────────────▶ │ 样表 meter-a     │
   (/docs)      │  :8000       │ ──────────────▶ │ 站号1  :1502     │
                │  换号状态机   │                 │ 控制口 :9001     │
                │  后台采样器   │                 └─────────────────┘
                └──────────────┘                 ┌─────────────────┐
                        │        故障注入代理 ───▶ │ 样表 meter-b     │
                        └─────────────────────── │ 站号2  :1502     │
                                                  └─────────────────┘
```

- **样表**（`simulator/meter_sim.py`）：asyncio Modbus TCP 服务器。保持寄存器 0-3 放
  8 字符序列号、寄存器 10 放站号（可写）；输入寄存器 0-2 放流量/压力/温度，
  3-15 为确定性演示值，**缺口地址可配置**（`INPUT_GAPS` 环境变量或控制口
  `POST /control/input-config`，缺省 compose 给 meter-a 配 `4,9,13`、meter-b 配 `6,11`），
  缺口读回 0x02 非法数据地址。
  自带 HTTP 控制口注入三种故障：丢写应答、新号静默（核验超时）、旧号滞留。
- **网关**（`gateway/app/`）：FastAPI + pymodbus 异步客户端（短连接、retries=0、
  超时语义确定）。换号状态机见 `drill.py`，缺口试读引擎（整段连读 + 单地址取证 +
  换号世代中断）同在 `drill.py`，Modbus 封装见 `bus.py`（区分 0x02 非法地址异常）。

## 启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

本地无 Docker 时：

```bash
pip install -r requirements-dev.txt
cd simulator && METER_ID=meter-a SERIAL=PMTR0001 STATION_ID=1 MODBUS_PORT=11502 CONTROL_PORT=19001 INPUT_GAPS=4,9,13 python meter_sim.py &
cd simulator && METER_ID=meter-b SERIAL=PMTR0002 STATION_ID=2 MODBUS_PORT=11503 CONTROL_PORT=19002 INPUT_GAPS=6,11 python meter_sim.py &
cd gateway && uvicorn app.main:app --port 8000
```

## 演练剧本（/docs 或 curl）

```bash
# 1. 看表：两台表在采样式工作
curl localhost:8000/meters

# 2. 占用退回：新号已被占用 -> 409，原表照常采样
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":2}'

# 3. 正常换号 1 -> 7：提交，采样改走新号
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":7}'

# 4. 丢应答演练：写已生效但应答丢失 -> write_response=timeout，证据充分仍提交
curl -X POST localhost:8000/simulators/meter-b/faults -H 'Content-Type: application/json' \
     -d '{"drop_write_responses":true}'
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-b","new_station_id":8}'

# 5. 核验超时演练：新号静默 6s，窗口 2s -> 待核验；本表采样暂停(409)，
#    另一台表采样照常（响应含读数与耗时）；静默期过后只读复查 -> 提交
curl -X POST localhost:8000/simulators/meter-a/faults -H 'Content-Type: application/json' \
     -d '{"new_id_silent_seconds":6}'
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":9,"verify_window_s":2}'
curl -X POST localhost:8000/meters/meter-b/sample        # 核验未结束也可采样
curl -X POST localhost:8000/changes/CHG-XXXX/recheck     # 只读复查
```

## 输入寄存器缺口试读剧本（/docs → POST /gaps）

compose 里 meter-a 的输入窗口 0-15 预置缺口 `4,9,13`（可用
`POST /simulators/meter-a/input-config` 运行期改配，`GET` 查看）。

```bash
# 6. 查缺口：范围 0-15（16 个），次数上限 20（=1 次整段 + 最多 16 次单读）
#    报告：GAP-xxxx，station_id=1（本轮原站号），attempts_used=17，
#    counts={readable:13, missing:3, pending:0}；
#    trials[0] 是 [0,15] 整段连读 -> illegal_data_address(0x02)；
#    地址 4/9/13 分别由各自的单地址试读 0x02 定罪为 missing，其余 readable。
curl -X POST localhost:8000/gaps -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","start_address":0,"end_address":15,"max_attempts":20}'

# 7. 次数耗尽：上限 3 -> 整段(1)+地址0(2)+地址1(3) 后停止，
#    finish_reason=attempts_exhausted；只有 0/1 可读，地址 2-15 全为 pending（待确认），
#    缺口地址 4 没被单读 0x02 取证，不会被误判缺失。
curl -X POST localhost:8000/gaps -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","start_address":0,"end_address":15,"max_attempts":3,"interval_s":0}'

# 8. 换号中断：发起一个慢节奏长轮次，趁试读间隙给 meter-a 发起换号；
#    缺口轮次立即 status=interrupted，返回原站号 1、已完成试读证据与
#    interrupt.reason=station_change_write（含 CHG 单号/新站号）。
#    即使换号在缺口下一次排到试读前已 committed，中断结论不变。
curl -X POST localhost:8000/gaps -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","start_address":0,"end_address":15,"max_attempts":30,"interval_s":0.5}' &
sleep 2
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":7}'
# 轮次记录随时可查：
curl localhost:8000/gaps
curl localhost:8000/gaps/GAP-0001

# 9. 准入：表已因换号暂停（pending_verification）时，新试读直接 409 退回
curl -X POST localhost:8000/simulators/meter-b/faults -H 'Content-Type: application/json' \
     -d '{"new_id_silent_seconds":8}'
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-b","new_station_id":8,"verify_window_s":0.6}'
curl -X POST localhost:8000/gaps -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-b","start_address":0,"end_address":3,"max_attempts":3}'  # 409
```

### `/gaps` 报告语义

- 请求：`meter_id`、`start_address`/`end_address`（含端点，跨度 ≤ 16）、
  `max_attempts`（1..64，每次试读计数一次）、`interval_s`（试读间隔，默认 0.1s）。
- 调度：**第 1 次整段连读**整个范围；成功则范围内地址全部 `readable`（一轮查清）。
  整段收到 0x02 只说明区间内有缺口，不逐一定性；随后按地址升序**逐单地址试读**，
  两次试读之间 `interval_s` 让出事件循环与表级锁，同表后台巡检/手动采样/换号可执行。
- 结论规则：
  - `readable`：任何一次成功读覆盖到的地址（证据为对应 `trial.seq`）；
  - `missing`：**仅当**该地址的**单地址**试读收到 Modbus 异常码 0x02；
  - `pending`：次数用完或中断时仍无证据的地址（待确认）。
  - 超时 / 不可达 / 其它异常计入 `trials` 且 `attempts_used` 增加，但不产生地址结论。
- 终态：`status=completed` + `finish_reason=resolved`（全部有结论）或
  `attempts_exhausted`（仍有 pending）；`status=interrupted` +
  `interrupt.code=station_change_write`（本轮期间本表发出换号写入）。
- 中断判定用表计的"换号写入世代"：发起轮次时记录世代，换号写入（FC 0x06 发出前）
  世代 +1 且**不随提交/回滚回退**，因此换号先完成也照样中断；报告 `station_id`
  始终是本轮原站号，`trials[*].station_id` 同理。
- 表处于 `sampling=paused` / 有进行中换号单时，`POST /gaps` 直接 409，不建轮次。

## API 一览

| 方法/路径 | 说明 |
|---|---|
| `GET /meters` · `GET /meters/{id}` | 表计状态（站号/采样状态/最近读数/换号写入世代） |
| `POST /meters/{id}/sample` | 手动采样，返回读数及耗时 `elapsed_ms` |
| `POST /changes` | 发起换号：`{meter_id, new_station_id, verify_window_s?}` |
| `GET /changes` · `GET /changes/{id}` | 换号单状态、证据、时间线 |
| `POST /changes/{id}/recheck` | 只读复查（不写站号） |
| `POST /gaps` | **缺口试读**：`{meter_id, start_address, end_address, max_attempts, interval_s?}`，返回本轮站号、每次试读范围/结果、地址结论、中断原因 |
| `GET /gaps` · `GET /gaps/{id}` | 缺口轮次列表 / 单轮完整报告（含进行中轮次） |
| `GET/POST /simulators/{id}/state·faults·reset` | 样表故障注入代理（演示用） |
| `GET/POST /simulators/{id}/input-config` | 样表输入寄存器窗口与**缺口配置**（如 `{"gaps":[4,9,13]}`） |

换号单状态：`verifying`（窗口内）→ `committed`（已改走新号）或
`pending_verification`（待核验，本表采样保持暂停）。

缺口轮次状态：`running` → `completed`（`finish_reason=resolved` 或
`attempts_exhausted`）或 `interrupted`（`interrupt.code=station_change_write`）。

## 已实现

- 两台本地样表，真实 Modbus TCP：读序列号（保持寄存器 0-3）、读数（输入寄存器
  0-2）、写站号（寄存器 10，FC 0x06）
- 值班员选表+新站号；新号被占用（全厂注册表唯一 + 总线探测双重检查）即退回，
  原表照常采样
- 发出改号后暂停该表采样（后台采样器 + 手动采样都暂停）
- 提交条件：旧号不应答 **且** 新号序列号与预检一致；否则窗口耗尽标为待核验
- 复查只读：重复取证，绝不重写站号（自测用样表写计数器断言）
- 另一台表的采样在核验未结束时可提交，响应含读数与耗时
- 故障注入：丢写应答 / 新号静默（核验超时）/ 旧号滞留；换号单含完整证据与时间线
- **输入寄存器缺口试读 API（`POST /gaps` + `GET /gaps[/{id}]`）**：
  选样表 + 连续地址范围（起止含端点，≤16）+ 试读次数上限（1..64）+ 可选间隔
- 缺口查找策略：先整段 FC04 连读（一次成功则全段可读）；被 0x02 打断后按地址
  升序逐单地址试读；严格证据规则——成功读覆盖地址记 `readable`，**仅单地址**
  收到异常码 0x02 记 `missing`，超时/不可达/其它异常计数但不定罪，无证据记
  `pending`；每次试读（含超时）都入 `trials` 并计入 `attempts_used`
- 轮次报告含本轮原站号、范围、每次试读的地址范围/结果/耗时/异常码/原始值、
  逐地址结论与证据试读号、计数与时间线
- **协作与中断**：试读共用表级锁且两次试读之间 `interval_s` 让出，同表后台
  巡检/手动采样/换号可执行；本表已因换号暂停时新试读直接 409；换号写入一经
  发出即推进"写入世代"，在跑轮次立即 `interrupted`（即使下一次排到试读时
  换号已提交），返回原站号、已有证据与中断原因（关联换号单/新站号）
- **样表缺口可配置**：`INPUT_GAPS`/`INPUT_REG_COUNT` 环境变量（Compose 已给
  meter-a `4,9,13`、meter-b `6,11`）与控制口 `GET/POST /control/input-config`，
  网关代理为 `GET/POST /simulators/{id}/input-config`
- Docker Compose 一键启动（含缺口环境配置），`/docs` 演示，OpenAPI 含全部新接口

## 已验证

- `pytest`：**16 项自测全部通过**（原有 8 项换号演练 + 新增 8 项缺口试读），
  连续 3 轮重复运行稳定：
  - 原 8 项：正常提交、占用退回、丢应答仍提交、核验超时→待核验
    →静默期复查仍待核验→过期复查提交且只读、旧号滞留阻断提交、进行中拒绝第二单、
    未知表/单 404、后台采样器工作
  - 新增缺口 8 项：配置缺口 `[4,9,13]` 全量查出（17 次试读、计数 13/3/0、
    缺失均由单地址 0x02 定罪）、无缺口整段一次成功、次数耗尽留 14 个待确认、
    静默超时 3 次均计数且全部 pending、暂停表新试读 409 且不建轮次、
    **换号写入中断**（后台轮次与并发换号，换号已 committed 后轮次仍
    interrupted 且返回原站号/证据/原因）、试读间隙同表手动采样 200、
    参数校验（17 地址/起>止/0 次/未知表）
- 真实进程端到端（venv + 两台 `meter_sim.py` 进程 + `uvicorn app.main:app`，
  环境变量与 docker-compose 同源，HTTP 驱动）：`/docs` 与 OpenAPI 可用；
  缺口 `[4,9,13]`/`[6,11]` 查出；上限 3 耗尽报告正确；慢节奏轮次被并发
  换号 CHG-0001（1→7，真实写寄存器 + 核验提交）中断，报告 GAP 轮次
  `interrupted/station_change_write/station_id=1` 且证据保留；换号完成后
  新轮次以新站号 7 整段成功；meter-b 待核验暂停时 `/gaps` 返回 409；
  网关与样表日志无 traceback
- `docker-compose.yml` 经 YAML 解析校验，三个服务与新增环境变量完整

## 剩余工作

- 状态持久化（换号单/缺口轮次/表计注册表目前内存态，重启丢失；可落 SQLite）
- 待核验单的人工回滚接口（旧号仍应答时的 abort 流程）
- 鉴权与操作审计（当前无登录，仅限演练内网）
- 多表并发换号的速率限制、核验窗口指数退避
- 缺口搜索目前为"整段 + 顺序单读"的确定性策略；可加二分/自适应缩小区间以
  减少试读次数（证据规则不变），或支持导出报告
- 缺口轮次目前随 `POST /gaps` 同步执行并入库可查；如需超长任务可改异步作业
  + 轮询/回调，并加 `POST /gaps/{id}/cancel`
- Docker 镜像未在本环境构建验证（环境无 Docker/root）；Compose 配置已经 YAML
  校验，且镜像内启动命令已用等价真实进程验证；有 Docker 时执行
  `docker compose up --build` 后按上文剧本在 `http://localhost:8000/docs` 演示
