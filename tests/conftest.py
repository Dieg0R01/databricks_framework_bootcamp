"""Pytest configuration and shared fixtures."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from lib.config import load_profile
from lib.spark_session import build_spark_session


@pytest.fixture(scope="session")
def spark():
    try:
        profile = load_profile("local")
        session = build_spark_session(profile)
        session.sparkContext.setLogLevel("WARN")
    except Exception as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"Spark session unavailable in this environment: {exc}")
    yield session
    session.stop()


@pytest.fixture
def local_profile():
    return load_profile("local")
