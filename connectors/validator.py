"""Profile validation. Run AFTER normalization.

validate_profile(profile) -> (ok, errors)
"""
from datetime import datetime

from connectors.normalizer import VALID_TYPES

LIST_FIELDS = ("skills", "services", "products", "needs")
MAX_LEN = {"external_id": 100, "name": 255, "category": 100,
           "location": 100, "profile_url": 500}


def _is_iso8601(value):
    try:
        datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def validate_profile(profile):
    """Return (ok, errors). `errors` is a list of readable messages."""
    errors = []

    if not isinstance(profile, dict):
        return False, ["profile is not an object"]

    for field in ("external_id", "name", "type"):
        value = profile.get(field)
        if value is None or not str(value).strip():
            errors.append(f"missing required field: {field}")

    if profile.get("type") and profile["type"] not in VALID_TYPES:
        errors.append(f"invalid type: {profile['type']!r}")

    for field in LIST_FIELDS:
        value = profile.get(field, [])
        if not isinstance(value, list):
            errors.append(f"{field} must be a list")
        elif not all(isinstance(item, str) for item in value):
            errors.append(f"{field} must contain only strings")

    for field, limit in MAX_LEN.items():
        value = profile.get(field)
        if value is not None and len(str(value)) > limit:
            errors.append(f"{field} longer than {limit} characters")

    updated_at = profile.get("updated_at")
    if updated_at and not _is_iso8601(updated_at):
        errors.append(f"updated_at is not ISO 8601: {updated_at!r}")

    url = profile.get("profile_url")
    if url and not str(url).startswith(("http://", "https://")):
        errors.append(f"profile_url must start with http(s)://: {url!r}")

    return (not errors), errors
