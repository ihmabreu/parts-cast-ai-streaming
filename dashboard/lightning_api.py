"""Small client for the Confluent Lightning Tables SQL API."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import requests
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]


def _settings() -> tuple[str, str, str, str, str]:
    load_dotenv(ROOT / ".env")
    values = {
        "endpoint": os.getenv("LIGHTNING_QUERY_ENDPOINT"),
        "environment": os.getenv("CONFLUENT_ENVIRONMENT_ID"),
        "cluster": os.getenv("KAFKA_CLUSTER_ID"),
        "api_key": os.getenv("LIGHTNING_API_KEY"),
        "api_secret": os.getenv("LIGHTNING_API_SECRET"),
    }
    missing = [name for name, value in values.items() if not value]
    if missing:
        raise RuntimeError(f"Missing Lightning Tables .env settings: {', '.join(missing)}")
    return tuple(values[name] for name in ("endpoint", "environment", "cluster", "api_key", "api_secret"))


def _errors(response: requests.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        return response.text[:1000]
    errors = payload.get("errors", [])
    details = "; ".join(error.get("detail", error.get("title", "Unknown error")) for error in errors)
    return details or response.text[:1000]


def query_table(sql: str, timeout_seconds: int = 25) -> list[dict[str, Any]]:
    """Run a bounded read-only Lightning Tables query and return rows by column name."""
    endpoint, environment, cluster, api_key, api_secret = _settings()
    auth = (api_key, api_secret)
    response = requests.post(
        endpoint,
        json={
            "catalog_name": environment,
            "database_name": cluster,
            "query": sql,
            "options": {"max_result_rows": 100, "result_format": "JSON"},
        },
        auth=auth,
        timeout=timeout_seconds,
    )
    if response.status_code == 200:
        payload = response.json()
    elif response.status_code == 202:
        location = response.headers.get("Location")
        if not location:
            raise RuntimeError("Lightning Tables returned 202 without a Location header.")
        status_url = urljoin(endpoint + "/", location)
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            time.sleep(0.5)
            status_response = requests.get(status_url, auth=auth, timeout=timeout_seconds)
            if status_response.status_code != 200:
                raise RuntimeError(f"Lightning Tables job status failed: {_errors(status_response)}")
            status = status_response.json()
            result = status.get("result", {})
            if result.get("state") == "FAILED":
                raise RuntimeError(f"Lightning Tables query failed: {_errors(status_response)}")
            if result.get("state") == "SUCCEEDED":
                result_urls = result.get("result_urls", [])
                if not result_urls:
                    raise RuntimeError("Lightning Tables query succeeded without a result URL.")
                result_response = requests.get(result_urls[0], timeout=timeout_seconds)
                if result_response.status_code != 200:
                    raise RuntimeError(f"Could not download Lightning Tables result: {result_response.status_code}")
                payload = result_response.json()
                break
        else:
            raise TimeoutError("Timed out waiting for the Lightning Tables query.")
    else:
        raise RuntimeError(
            f"Lightning Tables query failed with HTTP {response.status_code}: {_errors(response)}"
        )

    result = payload.get("result", {})
    columns = [column["name"] for column in result.get("schema", {}).get("columns", [])]
    rows = result.get("data", [])
    if not columns:
        return []
    return [dict(zip(columns, row, strict=True)) for row in rows]
