#!/usr/bin/env python3
"""flowEngine 插件化高性能端到端测试套件统一入口。

用法示例：
  python3 scripts/run_suite.py --list
  python3 scripts/run_suite.py --group M --workers 4 --report-md perf/results/suite.md
  python3 scripts/run_suite.py --tag recall,composite --base-url http://127.0.0.1:8080
"""

import sys
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parent
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

from test_suite.runner import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
