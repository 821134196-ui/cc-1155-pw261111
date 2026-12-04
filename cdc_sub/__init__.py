"""简化数据库变更订阅（simplified CDC）。

模块划分：
- ``model``     源库、提交日志(LSN)、一致快照、可更新列过滤与事件分类
- ``progress``  接收端持久进度/状态（原子 JSON + fsync）
- ``transport`` 协议消息与可注入丢 ACK / 断连的内存链路
- ``receiver`` 订阅端：版本化幂等应用、去重、检查点追踪
- ``server``    服务端会话：Hello/重连、快照计划、未确认批次重放
- ``scenario``  规定的竞争+丢确认场景，以及 buffered / pointwise 两种交付节奏
- ``audit``     最终表与逐提交边界的丢行/重行审计
- ``cli``       一键运行 + 对比报告
"""

from .model import Filter, SourceDB, ViewEvent, oracle_filtered
from .scenario import RunResult, ScenarioRunner, build_workload

__all__ = [
    "Filter",
    "SourceDB",
    "ViewEvent",
    "oracle_filtered",
    "RunResult",
    "ScenarioRunner",
    "build_workload",
]

__version__ = "1.0.0"
