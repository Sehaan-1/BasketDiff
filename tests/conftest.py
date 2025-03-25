"""Shared pytest setup.

Makes a raw checkout self-testing: `pytest` works without installing the
package first (CI still installs it, which takes precedence on sys.path).
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
