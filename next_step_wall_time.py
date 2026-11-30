"""Resolve strict Europe/Minsk wall times against packaged TZif bytes."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
from importlib import metadata, resources
from io import BytesIO
from zoneinfo import ZoneInfo

ZONE_KEY = "Europe/Minsk"
_RESOLVER_CONTRACT = "minsk-wall-time-v1"
_WALL_TIME_PATTERN = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
)


class WallTimeResolutionError(ValueError):
    """A wall time cannot be resolved unambiguously using packaged tzdata."""

    def __init__(self, code: str) -> None:
        self.code = code
        messages = {
            "invalid_input": "Expected a valid naive wall time in YYYY-MM-DDTHH:MM:SS format",
            "tzdata_unavailable": "Packaged tzdata is unavailable",
            "tzif_invalid": "Packaged Europe/Minsk timezone data is invalid",
            "out_of_range": "Wall time is outside the supported datetime range",
            "nonexistent": "Wall time does not exist in Europe/Minsk",
            "ambiguous": "Wall time is ambiguous in Europe/Minsk",
        }
        super().__init__(messages.get(code, "Wall time could not be resolved"))


@dataclass(frozen=True, slots=True)
class WallTimeResolution:
    wall_time: str
    zone_key: str
    tzdata_version: str
    tzif_sha256: str
    utc_datetime: datetime
    utc_offset_seconds: int
    context_fingerprint: str


def _load_minsk_zone() -> tuple[ZoneInfo, str, str]:
    try:
        tzif_bytes = (
            resources.files("tzdata.zoneinfo")
            .joinpath("Europe", "Minsk")
            .read_bytes()
        )
        tzdata_version = metadata.version("tzdata")
    except Exception as exc:
        raise WallTimeResolutionError("tzdata_unavailable") from exc

    if not tzif_bytes or not tzdata_version:
        raise WallTimeResolutionError("tzdata_unavailable")

    tzif_sha256 = sha256(tzif_bytes).hexdigest()
    try:
        zone = ZoneInfo.from_file(BytesIO(tzif_bytes), key=ZONE_KEY)
    except Exception as exc:
        raise WallTimeResolutionError("tzif_invalid") from exc

    return zone, tzdata_version, tzif_sha256


def resolve_minsk_wall_time(raw: object) -> WallTimeResolution:
    """Resolve a strict local timestamp, rejecting gaps and folds."""
    if not isinstance(raw, str) or _WALL_TIME_PATTERN.fullmatch(raw) is None:
        raise WallTimeResolutionError("invalid_input")

    try:
        wall_time = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise WallTimeResolutionError("invalid_input") from exc
    if wall_time.tzinfo is not None or wall_time.isoformat(timespec="seconds") != raw:
        raise WallTimeResolutionError("invalid_input")

    zone, tzdata_version, tzif_sha256 = _load_minsk_zone()
    candidates: dict[datetime, datetime] = {}
    try:
        for fold in (0, 1):
            local_candidate = wall_time.replace(tzinfo=zone, fold=fold)
            utc_candidate = local_candidate.astimezone(timezone.utc)
            round_trip = utc_candidate.astimezone(zone)
            if round_trip.replace(tzinfo=None) == wall_time:
                candidates.setdefault(utc_candidate, round_trip)
    except (OverflowError, ValueError) as exc:
        raise WallTimeResolutionError("out_of_range") from exc

    if not candidates:
        raise WallTimeResolutionError("nonexistent")
    if len(candidates) != 1:
        raise WallTimeResolutionError("ambiguous")

    utc_datetime, local_datetime = next(iter(candidates.items()))
    offset = local_datetime.utcoffset()
    if offset is None:
        raise WallTimeResolutionError("tzif_invalid")
    utc_offset_seconds = offset.days * 86400 + offset.seconds

    fingerprint_input = {
        "contract": _RESOLVER_CONTRACT,
        "zone_key": ZONE_KEY,
        "tzdata_version": tzdata_version,
        "tzif_sha256": tzif_sha256,
        "wall_time": raw,
        "utc_datetime": utc_datetime.isoformat(timespec="microseconds"),
        "utc_offset_seconds": utc_offset_seconds,
    }
    fingerprint_bytes = json.dumps(
        fingerprint_input,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("ascii")

    return WallTimeResolution(
        wall_time=raw,
        zone_key=ZONE_KEY,
        tzdata_version=tzdata_version,
        tzif_sha256=tzif_sha256,
        utc_datetime=utc_datetime,
        utc_offset_seconds=utc_offset_seconds,
        context_fingerprint=sha256(fingerprint_bytes).hexdigest(),
    )
