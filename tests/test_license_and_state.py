"""Tests for ZP1 Ed25519 licensing, state watermarks, and subdomain caps."""

from __future__ import annotations

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from zendeskpipe.license import LicenseError, normalize_subdomain, verify_license_key
from zendeskpipe.state import SyncState, enforce_and_record_subdomain

KEYGEN_PATH = Path(__file__).resolve().parent.parent / "scripts" / "keygen.py"
_spec = importlib.util.spec_from_file_location("zp_keygen", KEYGEN_PATH)
assert _spec and _spec.loader
keygen = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(keygen)


def test_normalize_subdomain():
    assert normalize_subdomain("https://Acme.zendesk.com/admin") == "acme"
    assert normalize_subdomain("http://my-org.zendesk.com/") == "my-org"
    assert normalize_subdomain("MyOrg") == "myorg"


def test_zp1_sign_verify_and_subdomains(tmp_path: Path):
    pem = tmp_path / "key.pem"
    pub = keygen.init_keys(pem)
    token = keygen.sign_license(pem, "team", "Acme Corp", 370, subdomains=["Alpha", "https://beta.zendesk.com"])
    assert token.startswith("ZP1.")

    ent = verify_license_key(token, public_key_b64=pub, subdomain="alpha")
    assert ent.tier == "team"
    assert ent.max_tickets == 250_000
    assert ent.max_subdomains == 3
    assert ent.subdomains == ("alpha", "beta")
    assert set(ent.allowed_destinations) == {"parquet", "s3", "postgres", "bigquery", "snowflake"}

    with pytest.raises(LicenseError, match="scoped to subdomain"):
        verify_license_key(token, public_key_b64=pub, subdomain="gamma")

    with pytest.raises(LicenseError, match="expired"):
        verify_license_key(token, public_key_b64=pub, now=datetime.now(timezone.utc) + timedelta(days=400))

    with pytest.raises(LicenseError, match="signature"):
        verify_license_key(token[:-4] + "AAAA", public_key_b64=pub)


def test_unbound_self_serve_key_enforces_max_subdomains_in_state(tmp_path: Path):
    pem = tmp_path / "key.pem"
    pub = keygen.init_keys(pem)
    starter_tok = keygen.sign_license(pem, "starter", "Acme", 35)
    ent = verify_license_key(starter_tok, public_key_b64=pub)

    state = SyncState()
    enforce_and_record_subdomain(state, ent, "one")
    enforce_and_record_subdomain(state, ent, "https://ONE.zendesk.com")
    with pytest.raises(LicenseError, match="at most 1"):
        enforce_and_record_subdomain(state, ent, "two")

    # Upgrading to team key resets tracked list under new key fingerprint
    team_tok = keygen.sign_license(pem, "team", "Acme", 370)
    team_ent = verify_license_key(team_tok, public_key_b64=pub)
    enforce_and_record_subdomain(state, team_ent, "one")
    enforce_and_record_subdomain(state, team_ent, "two")
    enforce_and_record_subdomain(state, team_ent, "three")
    with pytest.raises(LicenseError, match="at most 3"):
        enforce_and_record_subdomain(state, team_ent, "four")


def test_monotonic_watermark_never_walks_backward():
    state = SyncState()
    sk = "https://acme.zendesk.com::all"
    wm1 = state.advance_watermark_stream(sk, "ticket_metric_events", 1_000_000, completed=True, rows_last_run=5)
    assert wm1 == 999_940
    # Quiet run returns earlier or equal end_time -> must NOT walk back!
    wm2 = state.advance_watermark_stream(sk, "ticket_metric_events", 999_940, completed=True, rows_last_run=0)
    assert wm2 == 999_940
    wm3 = state.advance_watermark_stream(sk, "ticket_metric_events", None, completed=True, rows_last_run=0)
    assert wm3 == 999_940
