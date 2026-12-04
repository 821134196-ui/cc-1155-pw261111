"""让测试文件无论从哪个 cwd / runner 启动都能导入仓库内的 cdc_sub。"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
