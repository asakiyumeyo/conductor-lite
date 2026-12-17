"""One task per existing input. Run from the workspace as shown in README."""

import hashlib
import json
import sys
from pathlib import Path

if len(sys.argv) < 2:
    raise SystemExit("usage: python3 generate.py INPUT... > batch.jsonl")
for name in sys.argv[1:]:
    path = Path(name).resolve(strict=True)
    if not path.is_file():
        raise SystemExit(f"Not a file: {name}")
    rel = path.relative_to(Path.cwd()).as_posix()
    key = hashlib.sha256(rel.encode()).hexdigest()[:24]
    print(json.dumps({"id": "input-" + key, "argv": ["python3", "solve.py", rel]}))
