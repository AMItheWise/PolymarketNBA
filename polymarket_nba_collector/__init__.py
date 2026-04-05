from __future__ import annotations

import sys
from pathlib import Path
from pkgutil import extend_path

_src_parent = Path(__file__).resolve().parent.parent / "src"
if _src_parent.exists():
    src_parent_str = str(_src_parent)
    if src_parent_str not in sys.path:
        sys.path.insert(0, src_parent_str)

__path__ = extend_path(__path__, __name__)