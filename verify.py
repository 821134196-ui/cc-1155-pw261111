#!/usr/bin/env python3
"""一键验证入口（仓库根目录）。

用法：
    python3 verify.py                 # 运行规定场景 + 两种策略对比，产出 reports/
    python3 -m unittest discover -s tests -v   # 运行单元/属性测试

也可直接：
    PYTHONPATH=. python3 -m cdc_sub.cli --runtime-dir runtime --reports-dir reports
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from cdc_sub.cli import run  # noqa: E402

if __name__ == "__main__":
    if len(sys.argv) > 1:
        argv = sys.argv[1:]
    else:
        argv = [
            "--runtime-dir", str(ROOT / "runtime"),
            "--reports-dir", str(ROOT / "reports"),
        ]
    raise SystemExit(run(argv))
