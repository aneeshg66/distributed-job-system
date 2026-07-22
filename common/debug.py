import json
import time
import os
from pathlib import Path


def _dbg(msg, data=None):
    try:
        debug_path = os.getenv("DEBUG_LOG_PATH", "")
        if not debug_path:
            return
        p = Path(debug_path)
        if not p.is_absolute():
            p = Path(__file__).resolve().parents[1] / p
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "a") as f:
            f.write(json.dumps({
                "location": "shared",
                "message": msg,
                "data": data or {},
                "timestamp": time.time() * 1000,
            }) + "\n")
    except Exception:
        pass
