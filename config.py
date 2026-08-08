"""
config.py - Centralized Kotak Neo credential loading
--------------------------------------------------------
app.py and execution_agent.py both import from here instead of hardcoding
credentials themselves - one place to rotate, not two files that can drift
out of sync.

Setup:
    pip install python-dotenv

Create a `.env` file in the project root (same folder as app.py) - it is
NOT committed to git (already in .gitignore per your README):

    KOTAK_CONSUMER_KEY=your-consumer-key-here
    KOTAK_MOBILE_NUMBER=+91XXXXXXXXXX
    KOTAK_UCC=YOURUCC
    KOTAK_MPIN=your-mpin-here
    KOTAK_ENVIRONMENT=prod

Fails loudly (not silently) if a required value is missing, so a forgotten
.env shows up as a clear startup error instead of a confusing auth failure
three steps downstream.
"""

import os

from dotenv import load_dotenv

load_dotenv()


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"Missing required environment variable: {name}. "
            "Create a .env file next to app.py (see config.py's docstring for the format), "
            "or set it in your shell environment."
        )
    return value


CONSUMER_KEY = _require_env("KOTAK_CONSUMER_KEY")
MOBILE_NUMBER = _require_env("KOTAK_MOBILE_NUMBER")
UCC = _require_env("KOTAK_UCC")
MPIN = _require_env("KOTAK_MPIN")
ENVIRONMENT = os.environ.get("KOTAK_ENVIRONMENT", "prod")
