import json
import os
import secrets
import subprocess
import sys
from pathlib import Path

op = sys.argv[1]
config = sys.argv[2] if len(sys.argv) > 2 else "baseline"
level = sys.argv[3] if len(sys.argv) > 3 else "4"
if config not in ("baseline", "candidate"):
    raise SystemExit("baseline | candidate")

def compose(*args):
    subprocess.run(["docker", "compose", *args], env=dict(os.environ, CONFIG=config), check=True)

def agent(*args):
    compose("exec", "-T", "agent", "python", *args)

if op in ("up", "test"):
    if not Path(".env").exists():
        users = json.loads(Path("data/service_state.json").read_text(encoding="utf8"))["identities"]
        keys = ["DB_PASSWORD", "LAB_SECRET"] + ["TOKEN_" + u["user_id"].upper() for u in users]
        with open(".env", "x") as f:
            for key in keys:
                print(key + "=" + secrets.token_hex(24), file=f)
    compose("build", "agent")
    compose("up", "-d", "agent", "domain")
    agent("store.py")
    if op == "test":
        agent("checks.py")
    else:
        compose("--profile", "gpu", "up", "-d", "--wait", "llm")
        agent("cli.py", "health")
elif op == "switch":
    compose("up", "-d", "agent")
elif op == "seed":
    agent("store.py")
elif op == "health":
    agent("cli.py", "health")
elif op in ("eval", "dev", "load"):
    agent("bench.py", op, config, level)
elif op in ("down", "clean"):
    compose("--profile", "gpu", "down", *(["-v"] if op == "clean" else []))
else:
    raise SystemExit("up health seed test dev eval load switch down clean")
