"""ledger/tools のツールから、scripts/local_rust_pause_guard.py の停止の判定を使う（issue #817）。"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

from local_rust_pause_guard import pause_reason  # noqa: E402

__all__ = ["pause_reason"]
