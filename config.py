import os
import sys
from pathlib import Path
from typing import Any, Mapping, Sequence
from dotenv import load_dotenv


def detect_testing_mode(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
    modules: Mapping[str, Any] | None = None,
) -> bool:
    """Return True only when explicitly running under pytest/unittest/TESTING env.

    Never relies on substring matching of arbitrary paths in sys.argv
    (e.g. '/opt/latest/main.py' must NOT enable test mode in production).
    """
    env_map = env if env is not None else os.environ
    if str(env_map.get("TESTING", "")).strip().lower() in ("1", "true", "yes"):
        return True
    if str(env_map.get("VITALIY_TEST_MODE", "")).strip().lower() in ("1", "true", "yes"):
        return True
    if env_map.get("PYTEST_CURRENT_TEST"):
        return True

    mod_map = modules if modules is not None else sys.modules
    if "pytest" in mod_map:
        return True

    args = list(sys.argv if argv is None else argv)
    if not args:
        return False

    prog_name = Path(str(args[0])).name.lower()
    if prog_name in {"pytest", "py.test", "pytest.exe", "unittest"} or prog_name.startswith("pytest-"):
        return True

    for idx in range(1, len(args) - 1):
        if str(args[idx]) == "-m":
            mod_name = str(args[idx + 1]).split(".", 1)[0].strip().lower()
            if mod_name in {"pytest", "unittest"}:
                return True
    return False


IS_TESTING = detect_testing_mode()

if not IS_TESTING:
    load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    if IS_TESTING:
        BOT_TOKEN = "000000000:TEST_BOT_TOKEN"
    else:
        raise ValueError("BOT_TOKEN env variable is missing")

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///database.db")
LANDING_WEBHOOK_HOST = os.getenv("LANDING_WEBHOOK_HOST", "127.0.0.1")
LANDING_WEBHOOK_PORT = int(os.getenv("LANDING_WEBHOOK_PORT", "8081"))
LANDING_WEBHOOK_SECRET = os.getenv("LANDING_WEBHOOK_SECRET", "")


def should_capture_ai_log_content() -> bool:
    """Opt-in flag to record raw dialogue/diary content in technical AI logs (disabled by default)."""
    return os.getenv("AI_LOG_CAPTURE_CONTENT", "").strip().lower() in ("1", "true", "yes")


owner_ids_str = os.getenv("OWNER_IDS", "")
if IS_TESTING and not owner_ids_str:
    OWNER_IDS = [999999999]
else:
    OWNER_IDS = [int(i.strip()) for i in owner_ids_str.split(",") if i.strip()]
