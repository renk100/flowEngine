"""允许通过 `python3 -m test_suite`（cwd=scripts）运行测试套件。"""

import sys

from .runner import main

if __name__ == "__main__":
    sys.exit(main())
