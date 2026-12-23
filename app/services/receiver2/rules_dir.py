"""규칙 홈 해석 (config-driven, 하드코딩 금지).

판단 규칙 yaml 3종(rules2/events2/relations)의 단일 홈.
- 1순위: RULES_DIR 환경변수 (절대경로 또는 repo 상대경로).
- 기본값: <repo>/data/rules2.
- reference/catalog2.RULES 로 그대로 전달된다 (engine.py 경유).
"""
from __future__ import annotations

import os
from pathlib import Path


def repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def resolve_rules_dir(explicit: str = "") -> Path:
    raw = (explicit or os.getenv("RULES_DIR", "")).strip()
    if raw:
        p = Path(raw)
        if not p.is_absolute():
            p = repo_root() / p
        return p
    return repo_root() / "data" / "rules2"
