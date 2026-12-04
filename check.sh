#!/usr/bin/env bash
# 一键自检：单元/属性测试 + 规定场景（两种策略）+ 对比报告。
set -euo pipefail
cd "$(dirname "$0")"

echo "==> 1/2 运行测试套件"
PYTHONPATH=. python3 -m unittest discover -s tests -v

echo "==> 2/2 运行端到端场景并生成 reports/report.md"
python3 verify.py

echo "全部检查通过。报告: reports/report.md"
