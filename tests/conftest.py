import sys
import os

# Ensure producer package is importable when running tests from repo root
_repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_producer_dir = os.path.join(_repo_root, "producer")
if _producer_dir not in sys.path:
    sys.path.insert(0, _producer_dir)