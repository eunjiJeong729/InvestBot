"""공용 밴드 분석 API helper."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Any

from infra.http import HttpError, HttpResponseError, NetworkError, RestClient
from src.common.utils.airflow.config import ensure_runtime_config

_DEFAULT_MAX_RETRIES = 5
_DEFAULT_TIMEOUT = 5.0

PATH_SELECT = "/v1/bands/select"
PATH_SINGLE = "/v1/bands/single"


def _sleep_remaining(interval_sec: float, started_at: float) -> None:
    remaining = interval_sec - (time.perf_counter() - started_at)
    if remaining > 0:
        time.sleep(remaining)


@dataclass
class BandCredentials:
    base_url: str
    timeout: float = _DEFAULT_TIMEOUT
    max_retries: int = _DEFAULT_MAX_RETRIES

    @classmethod
    def from_env(cls) -> "BandCredentials":
        ensure_runtime_config()
        base_url = os.environ.get("BAND_API_BASE_URL", "").strip()
        if not base_url:
            raise ValueError("Missing band API base url: set BAND_API_BASE_URL")
        timeout = float(os.environ.get("BAND_API_TIMEOUT", str(_DEFAULT_TIMEOUT)))
        return cls(base_url=base_url, timeout=timeout)


class BandApi:
    """레포 전역에서 재사용하는 밴드 분석 API 래퍼."""

    def __init__(self, creds: BandCredentials) -> None:
        self._http = RestClient(base_url=creds.base_url, timeout=creds.timeout)
        self._max_retries = creds.max_retries

    def select_asset(self, candidates: list[dict[str, Any]]) -> dict[str, Any]:
        """종목 선정 (①). ``candidates``: [{"asset_type", "asset_code", "bars": [...]}]."""
        return self._request_with_retry(PATH_SELECT, {"candidates": candidates})

    def single_band(self, *, asset_type: str, asset_code: str, bars: list[dict[str, Any]]) -> dict[str, Any]:
        """단일 종목 밴드 (②③④)."""
        body = {"asset_type": asset_type, "asset_code": asset_code, "bars": bars}
        return self._request_with_retry(PATH_SINGLE, body)

    @staticmethod
    def _should_retry(exc: HttpError) -> bool:
        if isinstance(exc, NetworkError):
            return True
        if isinstance(exc, HttpResponseError):
            return exc.status_code == 429 or (exc.status_code is not None and exc.status_code >= 500)
        return False

    def _request_with_retry(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        last_exc: Exception | None = None
        for attempt in range(self._max_retries):
            attempt_started = time.perf_counter()
            try:
                return self._http.request_json("POST", path, json_body=body)
            except HttpError as exc:
                last_exc = exc
                if not self._should_retry(exc) or attempt >= self._max_retries - 1:
                    raise RuntimeError(str(exc)) from exc
                _sleep_remaining(min(2**attempt, 10), attempt_started)
        raise RuntimeError(str(last_exc) if last_exc else "Band API request failed")
