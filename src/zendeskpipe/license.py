"""Zero-network offline Ed25519 ZP1 license verification for ZendeskPipe."""

from __future__ import annotations

import base64
import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

DEFAULT_PUBLIC_KEY_B64 = "36g_81ZxeoliZZC2p7Yw2zgadLpYL2OYPKUc54xSpcE"

ALL_DESTINATIONS: tuple[str, ...] = ("parquet", "s3", "postgres", "bigquery", "snowflake")


class LicenseError(ValueError):
    """Raised when a supplied ZendeskPipe ZP1 license key is malformed, invalid, or expired."""


@dataclass(frozen=True)
class LicenseEntitlements:
    tier: str
    org: str
    max_tickets: int | None
    max_subdomains: int | None
    allowed_destinations: tuple[str, ...] = ALL_DESTINATIONS
    expires_at: str | None = None
    subdomains: tuple[str, ...] = ()
    days_until_expiry: int | None = None
    license_fingerprint: str = "tier:free"


TIER_MATRIX: dict[str, dict[str, object]] = {
    "free": {
        "max_tickets": 1_000,
        "max_subdomains": 1,
        "allowed_destinations": ALL_DESTINATIONS,
    },
    "starter": {
        "max_tickets": 50_000,
        "max_subdomains": 1,
        "allowed_destinations": ALL_DESTINATIONS,
    },
    "team": {
        "max_tickets": 250_000,
        "max_subdomains": 3,
        "allowed_destinations": ALL_DESTINATIONS,
    },
    "scale": {
        "max_tickets": None,
        "max_subdomains": None,
        "allowed_destinations": ALL_DESTINATIONS,
    },
}


SUBDOMAIN_LABEL_RE = re.compile(r"\A[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")


def normalize_subdomain(raw: str | None) -> str:
    """Normalize a Zendesk subdomain or URL to bare lowercase subdomain label."""
    if not raw:
        return ""
    val = raw.strip().lower()
    if val.startswith("https://"):
        val = val[len("https://") :]
    elif val.startswith("http://"):
        val = val[len("http://") :]
    val = val.split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
    if val.endswith(":443"):
        val = val[: -len(":443")]
    if val.endswith(".zendesk.com"):
        val = val[: -len(".zendesk.com")]
    return val.strip(".")


def validate_subdomain(raw: str | None) -> str:
    """Normalize and validate that subdomain is a single safe DNS label."""
    norm = normalize_subdomain(raw)
    if not norm:
        raise ValueError("Zendesk subdomain is required.")
    if not SUBDOMAIN_LABEL_RE.match(norm):
        raise ValueError(
            f"Invalid Zendesk subdomain '{norm}'. Expected a single DNS label (a-z, 0-9, hyphens)."
        )
    return norm


_B64URL_RE = re.compile(r"\A[A-Za-z0-9_-]+={0,2}\Z")


def _b64_decode_pubkey(segment: str) -> bytes:
    padding = "=" * (-len(segment) % 4)
    try:
        return base64.urlsafe_b64decode(segment + padding)
    except Exception as exc:
        raise LicenseError("Invalid Ed25519 public key encoding.") from exc


def _b64url_decode(segment: str) -> bytes:
    if not segment or not _B64URL_RE.match(segment) or len(segment) % 4 == 1:
        raise LicenseError("Invalid base64url encoding in license key.")
    if "=" in segment and len(segment) % 4 != 0:
        raise LicenseError("Invalid base64url encoding in license key.")
    padding = "=" * (-len(segment) % 4)
    try:
        decoded = base64.urlsafe_b64decode(segment + padding)
    except Exception as exc:
        raise LicenseError("Invalid base64url encoding in license key.") from exc
    if base64.urlsafe_b64encode(decoded).decode("ascii").rstrip("=") != segment.rstrip("="):
        raise LicenseError("Invalid base64url encoding in license key.")
    return decoded


def verify_license_key(
    license_key: str | None,
    public_key_b64: str = DEFAULT_PUBLIC_KEY_B64,
    now: datetime | None = None,
    subdomain: str | None = None,
) -> LicenseEntitlements:
    """Verify an offline ZP1.<payload>.<sig> Ed25519 license key or return Free Sandbox limits."""
    if not license_key or not license_key.strip():
        free_cfg = TIER_MATRIX["free"]
        return LicenseEntitlements(
            tier="free",
            org="Free Sandbox",
            max_tickets=free_cfg["max_tickets"],  # type: ignore[arg-type]
            max_subdomains=free_cfg["max_subdomains"],  # type: ignore[arg-type]
            allowed_destinations=ALL_DESTINATIONS,
            days_until_expiry=None,
            license_fingerprint="tier:free",
        )

    raw_key = license_key.strip()
    parts = raw_key.split(".")
    if len(parts) != 3 or parts[0] != "ZP1":
        raise LicenseError("Invalid license key format. Expected ZP1.<payload>.<signature>.")

    _, payload_b64, sig_b64 = parts
    pub_raw = _b64_decode_pubkey(public_key_b64)
    if len(pub_raw) != 32:
        raise LicenseError("Invalid Ed25519 public key length.")
    public_key = Ed25519PublicKey.from_public_bytes(pub_raw)

    signature = _b64url_decode(sig_b64)
    try:
        payload_bytes = payload_b64.encode("ascii")
    except UnicodeEncodeError as exc:
        raise LicenseError("License key must contain ASCII characters only.") from exc
    try:
        public_key.verify(signature, payload_bytes)
    except InvalidSignature as exc:
        raise LicenseError("License signature verification failed.") from exc

    try:
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except Exception as exc:
        raise LicenseError("License payload is not valid UTF-8 JSON.") from exc
    if not isinstance(payload, dict):
        raise LicenseError("License payload must be a JSON object.")

    tier = str(payload.get("tier") or "").lower()
    if tier not in {"starter", "team", "scale"}:
        raise LicenseError(f"Unsupported license tier '{tier}'.")

    expires_raw = payload.get("expires_at")
    if not expires_raw:
        raise LicenseError("License payload is missing expires_at.")
    try:
        expires_dt = datetime.fromisoformat(str(expires_raw).replace("Z", "+00:00"))
        if expires_dt.tzinfo is None:
            expires_dt = expires_dt.replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise LicenseError(f"Invalid expires_at timestamp '{expires_raw}'.") from exc

    check_now = now or datetime.now(timezone.utc)
    if check_now > expires_dt:
        raise LicenseError(f"License key expired on {expires_dt.isoformat()}.")

    # Support subdomains[] list with backward-compatible singular subdomain field.
    bound_list: list[str] = []
    if isinstance(payload.get("subdomains"), list):
        for s in payload["subdomains"]:
            norm_s = normalize_subdomain(str(s))
            if norm_s:
                bound_list.append(norm_s)
    elif payload.get("subdomain"):
        norm_s = normalize_subdomain(str(payload["subdomain"]))
        if norm_s:
            bound_list.append(norm_s)
    bound_tuple = tuple(sorted(set(bound_list)))

    if bound_tuple and subdomain:
        actual = normalize_subdomain(subdomain)
        if not actual or actual not in bound_tuple:
            allowed = ", ".join(bound_tuple)
            raise LicenseError(
                f"License key is scoped to subdomain(s) [{allowed}], not '{actual or subdomain}'."
            )

    cfg = TIER_MATRIX[tier]
    max_subs_raw = payload.get("max_subdomains")
    if "max_subdomains" in payload and max_subs_raw is None:
        max_subs: int | None = None
    elif isinstance(max_subs_raw, int) and not isinstance(max_subs_raw, bool) and max_subs_raw > 0:
        max_subs = max_subs_raw
    else:
        max_subs = cfg["max_subdomains"]  # type: ignore[assignment]

    days_left = max(0, int((expires_dt - check_now).total_seconds() // 86400))
    canonical_key = f"{payload_b64.rstrip('=')}.{sig_b64.rstrip('=')}"
    fp = hashlib.sha256(canonical_key.encode("ascii")).hexdigest()[:16]

    return LicenseEntitlements(
        tier=tier,
        org=str(payload.get("org") or "Licensed Organization"),
        max_tickets=cfg["max_tickets"],  # type: ignore[arg-type]
        max_subdomains=max_subs,
        allowed_destinations=cfg["allowed_destinations"],  # type: ignore[arg-type]
        expires_at=expires_dt.isoformat(),
        subdomains=bound_tuple,
        days_until_expiry=days_left,
        license_fingerprint=fp,
    )
