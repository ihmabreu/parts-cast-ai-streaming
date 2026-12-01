"""Parse Streaming Agent reorder recommendations."""

from __future__ import annotations

import json
import re
from typing import Any

_JSON_BLOCK = re.compile(r"\{.*\}", re.DOTALL)


def parse_recommendation(response: str | None) -> dict[str, Any]:
    """Return decision, recommended_quantity, and rationale from an agent response.

    The agent is instructed to return a bare JSON object, but LLM output can
    still include surrounding prose or code fences, so fall back to the
    outermost JSON block. Unparseable responses return empty fields.
    """
    empty = {"decision": None, "recommended_quantity": None, "rationale": None}
    if not response:
        return empty
    candidates = [response.strip()]
    match = _JSON_BLOCK.search(response)
    if match:
        candidates.append(match.group(0))
    for candidate in candidates:
        try:
            payload = json.loads(candidate)
        except ValueError:
            continue
        if isinstance(payload, dict):
            return {key: payload.get(key) for key in empty}
    return empty
