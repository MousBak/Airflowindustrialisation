import logging
from typing import List, Dict, Any, Tuple

logger = logging.getLogger(__name__)

TEMPERATURE_MIN = -60.0
TEMPERATURE_MAX = 60.0
HUMIDITY_MIN = 0.0
HUMIDITY_MAX = 100.0
WIND_SPEED_MIN = 0.0
WIND_SPEED_MAX = 400.0
NULL_THRESHOLD_PCT = 0.5  # max 50% of records can have null temperature


def run_quality_checks(records: List[Dict[str, Any]], city: str) -> Tuple[bool, str]:
    if not records:
        msg = f"[{city}] No records to validate — empty dataset"
        logger.warning(msg)
        return False, msg

    total = len(records)
    errors = []

    null_count = sum(1 for r in records if r["temperature_c"] is None)
    null_ratio = null_count / total
    if null_ratio > NULL_THRESHOLD_PCT:
        errors.append(f"Too many null temperatures: {null_count}/{total} ({null_ratio:.0%})")

    out_of_range = [
        r for r in records
        if r["temperature_c"] is not None
        and not (TEMPERATURE_MIN <= r["temperature_c"] <= TEMPERATURE_MAX)
    ]
    if out_of_range:
        errors.append(
            f"{len(out_of_range)} records with temperature out of range "
            f"[{TEMPERATURE_MIN}, {TEMPERATURE_MAX}]"
        )

    invalid_humidity = [
        r for r in records
        if r["humidity_pct"] is not None
        and not (HUMIDITY_MIN <= r["humidity_pct"] <= HUMIDITY_MAX)
    ]
    if invalid_humidity:
        errors.append(f"{len(invalid_humidity)} records with invalid humidity")

    if errors:
        msg = f"[{city}] Quality check FAILED: " + "; ".join(errors)
        logger.error(msg)
        return False, msg

    logger.info("[%s] Quality check PASSED — %d records validated", city, total)
    return True, "OK"
