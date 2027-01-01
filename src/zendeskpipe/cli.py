"""Click CLI for ZendeskPipe (`sync`, `audit`, `doctor`, `check-license`)."""

from __future__ import annotations

import errno
import json
import math
import os
import re
import sys
from pathlib import Path

import click

from zendeskpipe import __version__
from zendeskpipe.audit import run_audit
from zendeskpipe.destinations.parquet import ParquetDestination
from zendeskpipe.destinations.postgres import PostgresDestination
from zendeskpipe.destinations.s3_parquet import S3ParquetDestination
from zendeskpipe.license import LicenseError, verify_license_key
from zendeskpipe.pipeline import SyncConfig, run_sync
from zendeskpipe.zendesk_client import ZendeskAPIError, ZendeskClient


_PASSWORD_KEY_RE = re.compile(r"(?i)password\s*=\s*")


def _redact_password_kv(text: str) -> str:
    """Linear-time redactor for password=... values (plain, quoted, doubled-quote, escaped outer quote)."""
    out: list[str] = []
    pos = 0
    n = len(text)
    while pos < n:
        m = _PASSWORD_KEY_RE.search(text, pos)
        if m is None:
            out.append(text[pos:])
            break
        out.append(text[pos : m.end()])
        i = m.end()
        if i >= n:
            pos = i
            break

        ch = text[i]
        if ch in ("'", '"'):
            quote = ch
            i += 1
            while i < n:
                if text[i] == "\\":
                    i += 2
                elif text[i] == quote:
                    if i + 1 < n and text[i + 1] == quote:
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            out.append("***")
            pos = min(i, n)
            continue

        if ch == "\\" and i + 1 < n and text[i + 1] in ("'", '"'):
            quote = text[i + 1]
            i += 2
            while i < n:
                if text[i] == "\\":
                    bs_start = i
                    while i < n and text[i] == "\\":
                        i += 1
                    bs_count = i - bs_start
                    if i < n and text[i] == quote:
                        i += 1
                        if bs_count % 4 != 3:
                            break
                    elif i < n and bs_count % 2 == 1:
                        i += 1
                elif text[i] == quote:
                    i += 1
                    break
                else:
                    i += 1
            out.append("***")
            pos = min(i, n)
            continue

        val_start = i
        while i < n and text[i] not in " \t\r\n\v\f&;\"'":
            i += 1
        if i > val_start:
            out.append("***")
        pos = i
    return "".join(out)


def _redact_secrets(message: str, extra_secrets: list[str | None] | None = None) -> str:
    """Strip DSN passwords, password= key/value pairs, and configured secret values from error text."""
    text = str(message)
    # Redact URI userinfo passwords including unencoded '@' inside password (match up to last '@' before host).
    if "://" in text:
        text = re.sub(
            r"(?<![a-zA-Z0-9+.-])([a-zA-Z][a-zA-Z0-9+.-]*://[^:@/\s]*:)([^/\s]+)(@)",
            r"\1***\3",
            text,
        )
    text = _redact_password_kv(text)
    candidates = [
        os.environ.get("ZENDESK_CLIENT_SECRET"),
        os.environ.get("ZENDESK_API_TOKEN"),
        os.environ.get("POSTGRES_DSN"),
        os.environ.get("SNOWFLAKE_PASSWORD"),
        os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
        os.environ.get("AWS_SECRET_ACCESS_KEY"),
        os.environ.get("AWS_SESSION_TOKEN"),
        os.environ.get("ZENDESKPIPE_LICENSE_KEY"),
        os.environ.get("ZENDESKPIPE_PII_SALT"),
    ]
    if extra_secrets:
        candidates.extend(extra_secrets)
    for secret in candidates:
        if secret and len(secret) >= 4:
            text = text.replace(secret, "***")
    return text


def _build_client(
    subdomain: str,
    auth_mode: str,
    client_id: str | None,
    client_secret: str | None,
    oauth_scope: str,
    email: str | None,
    api_token: str | None,
) -> ZendeskClient:
    return ZendeskClient(
        subdomain=subdomain,
        auth_mode=auth_mode,
        client_id=client_id,
        client_secret=client_secret,
        oauth_scope=oauth_scope,
        email=email,
        api_token=api_token,
    )


def _auth_options(fn):
    opts = [
        click.option("--subdomain", envvar="ZENDESK_SUBDOMAIN", show_envvar=True, required=True, help="Zendesk subdomain or URL."),
        click.option(
            "--auth-mode",
            envvar="ZENDESK_AUTH_MODE",
            show_envvar=True,
            type=click.Choice(["oauth", "api-token"], case_sensitive=False),
            default="oauth",
            show_default=True,
            help="Confidential OAuth client_credentials (recommended) or legacy api-token.",
        ),
        click.option("--client-id", envvar="ZENDESK_CLIENT_ID", show_envvar=True, default=None, help="OAuth client identifier."),
        click.option("--client-secret", envvar="ZENDESK_CLIENT_SECRET", show_envvar=True, default=None, help="OAuth client secret."),
        click.option("--oauth-scope", envvar="ZENDESK_OAUTH_SCOPE", show_envvar=True, default="read", show_default=True, help="OAuth scope requested during token exchange."),
        click.option("--email", envvar="ZENDESK_EMAIL", show_envvar=True, default=None, help="Legacy Zendesk email (api-token mode)."),
        click.option("--api-token", envvar="ZENDESK_API_TOKEN", show_envvar=True, default=None, help="Legacy API token (dies Apr 30, 2027)."),
        click.option("--log-http-hosts", is_flag=True, default=False, help="Emit unique HTTP hosts contacted."),
    ]
    for opt in reversed(opts):
        fn = opt(fn)
    return fn


@click.group()
@click.version_option(version=__version__)
def main() -> None:
    """Zero-egress Customer-VPC Zendesk Support & SLA warehouse runner."""


def _validate_finite_positive(
    ctx: click.Context,
    param: click.Parameter,
    value: float | None,
) -> float | None:
    if value is None:
        return None
    if not math.isfinite(value) or value <= 0.0:
        raise click.BadParameter("must be a finite number greater than 0.")
    return value


@main.command("sync")
@_auth_options
@click.option(
    "--support-type-scope",
    type=click.Choice(["all", "agent", "ai_agent"], case_sensitive=False),
    default="all",
    show_default=True,
    help="Ticket scope (default 'all' includes AI Agent tickets).",
)
@click.option(
    "--dest",
    type=click.Choice(["parquet", "s3", "postgres", "bigquery", "snowflake"], case_sensitive=False),
    default="parquet",
    show_default=True,
    help="Target destination for synced tables.",
)
@click.option("--output-dir", type=click.Path(path_type=Path), default=Path("./out"), show_default=True, help="Local directory for --dest parquet output and state file.")
@click.option("--s3-uri", envvar="ZENDESKPIPE_S3_URI", show_envvar=True, default=None, help="Target S3/R2 prefix URI (e.g. s3://bucket/prefix).")
@click.option("--s3-endpoint-url", envvar="S3_ENDPOINT_URL", show_envvar=True, default=None, help="Custom S3-compatible endpoint (Cloudflare R2, MinIO).")
@click.option("--aws-region", envvar="AWS_REGION", show_envvar=True, default=None, help="AWS region for S3 destination.")
@click.option("--postgres-dsn", envvar="POSTGRES_DSN", show_envvar=True, default=None, help="PostgreSQL connection DSN.")
@click.option("--pg-schema", envvar="PG_SCHEMA", show_envvar=True, default="zendesk", show_default=True, help="Target PostgreSQL schema.")
@click.option("--bq-project", envvar="BQ_PROJECT", show_envvar=True, default=None, help="Google Cloud project ID for BigQuery.")
@click.option("--bq-dataset", envvar="BQ_DATASET", show_envvar=True, default="zendeskpipe", show_default=True, help="Target BigQuery dataset.")
@click.option("--bq-location", envvar="BQ_LOCATION", show_envvar=True, default=None, help="BigQuery dataset location (e.g. US, EU).")
@click.option("--sf-account", envvar="SNOWFLAKE_ACCOUNT", show_envvar=True, default=None, help="Snowflake account identifier.")
@click.option("--sf-user", envvar="SNOWFLAKE_USER", show_envvar=True, default=None, help="Snowflake username.")
@click.option("--sf-database", envvar="SNOWFLAKE_DATABASE", show_envvar=True, default=None, help="Target Snowflake database.")
@click.option("--sf-schema", envvar="SNOWFLAKE_SCHEMA", show_envvar=True, default="PUBLIC", show_default=True, help="Target Snowflake schema.")
@click.option("--sf-warehouse", envvar="SNOWFLAKE_WAREHOUSE", show_envvar=True, default=None, help="Snowflake compute warehouse.")
@click.option("--sf-role", envvar="SNOWFLAKE_ROLE", show_envvar=True, default=None, help="Optional Snowflake role.")
@click.option("--since-days", type=click.IntRange(min=1), default=None, help="Initial lookback window in days.")
@click.option("--full-refresh", is_flag=True, default=False, help="Reset stream checkpoints and re-sync.")
@click.option("--exclude-comments", is_flag=True, default=False, help="Skip fetching/storing ticket_comments.")
@click.option("--exclude-free-text", is_flag=True, default=False, help="Null free-text fields and skip comments.")
@click.option("--hash-user-pii", is_flag=True, default=False, help="Salted SHA-256 hash users.email/phone/name.")
@click.option("--include-raw-custom-fields", is_flag=True, default=False, help="Emit companion cf_*_raw columns.")
@click.option("--max-custom-field-columns", type=click.IntRange(min=0), default=150, show_default=True, help="Max flattened cf_* columns (overflow kept in JSON).")
@click.option("--partition-by-month/--no-partition-by-month", default=True, show_default=True, help="Partition large Parquet/S3 tables by year=YYYY/month=MM/.")
@click.option("--max-runtime-minutes", type=click.FloatRange(min=0.0, min_open=True), callback=_validate_finite_positive, default=None, help="Graceful budget stop (exit code 3).")
@click.option("--license-key", envvar="ZENDESKPIPE_LICENSE_KEY", show_envvar=True, default=None, help="Offline Ed25519 ZP1 license key.")
@click.option("--json-output", is_flag=True, default=False, help="Print machine-readable JSON summary.")
def cmd_sync(
    subdomain: str,
    auth_mode: str,
    client_id: str | None,
    client_secret: str | None,
    oauth_scope: str,
    email: str | None,
    api_token: str | None,
    log_http_hosts: bool,
    support_type_scope: str,
    dest: str,
    output_dir: Path,
    s3_uri: str | None,
    s3_endpoint_url: str | None,
    aws_region: str | None,
    postgres_dsn: str | None,
    pg_schema: str,
    bq_project: str | None,
    bq_dataset: str,
    bq_location: str | None,
    sf_account: str | None,
    sf_user: str | None,
    sf_database: str | None,
    sf_schema: str,
    sf_warehouse: str | None,
    sf_role: str | None,
    since_days: int | None,
    full_refresh: bool,
    exclude_comments: bool,
    exclude_free_text: bool,
    hash_user_pii: bool,
    include_raw_custom_fields: bool,
    max_custom_field_columns: int,
    partition_by_month: bool,
    max_runtime_minutes: float | None,
    license_key: str | None,
    json_output: bool,
) -> None:
    """Incrementally sync Zendesk Support & SLA data into your target warehouse."""
    try:
        entitlements = verify_license_key(license_key, subdomain=subdomain)
    except LicenseError as exc:
        click.echo(f"License error: {exc}", err=True)
        sys.exit(1)

    dest_key = dest.lower()
    destination = None
    try:
        if dest_key == "parquet":
            destination = ParquetDestination(output_dir, partition_by_month=partition_by_month)
        elif dest_key == "s3":
            if not s3_uri:
                raise click.UsageError("--s3-uri (or ZENDESKPIPE_S3_URI) is required for --dest s3.")
            destination = S3ParquetDestination(
                s3_uri,
                endpoint_url=s3_endpoint_url,
                region=aws_region,
                partition_by_month=partition_by_month,
            )
        elif dest_key == "postgres":
            if not postgres_dsn:
                raise click.UsageError("--postgres-dsn (or POSTGRES_DSN) is required for --dest postgres.")
            destination = PostgresDestination(postgres_dsn, schema=pg_schema)
        elif dest_key == "bigquery":
            if not bq_project:
                raise click.UsageError("--bq-project (or BQ_PROJECT) is required for --dest bigquery.")
            try:
                from zendeskpipe.destinations.bigquery import BigQueryDestination

                destination = BigQueryDestination(bq_project, bq_dataset, location=bq_location)
            except ImportError as exc:
                if (exc.name and exc.name.split(".")[0] == "google") or "google.cloud" in str(exc):
                    raise click.UsageError(
                        'BigQuery support requires the optional extra: pip install "zendeskpipe[bigquery]"'
                    ) from exc
                raise
        elif dest_key == "snowflake":
            if not (sf_account and sf_user and sf_database and sf_warehouse):
                raise click.UsageError(
                    "Snowflake requires SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_DATABASE, and SNOWFLAKE_WAREHOUSE."
                )
            try:
                from zendeskpipe.destinations.snowflake import SnowflakeDestination

                destination = SnowflakeDestination(
                    account=sf_account,
                    user=sf_user,
                    database=sf_database,
                    schema=sf_schema,
                    warehouse=sf_warehouse,
                    role=sf_role,
                    password=os.environ.get("SNOWFLAKE_PASSWORD"),
                    private_key_path=os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH"),
                    private_key_passphrase=os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
                )
            except ModuleNotFoundError as exc:
                if exc.name and exc.name.split(".")[0] == "snowflake":
                    raise click.UsageError(
                        'Snowflake support requires the optional extra: pip install "zendeskpipe[snowflake]"'
                    ) from exc
                raise
        else:
            raise click.UsageError(f"Unsupported destination: {dest_key}")

        cfg = SyncConfig(
            dest_name=dest_key,
            support_type_scope=support_type_scope.lower(),
            since_days=since_days,
            full_refresh=full_refresh,
            exclude_comments=exclude_comments,
            exclude_free_text=exclude_free_text,
            hash_user_pii=hash_user_pii,
            pii_salt=os.environ.get("ZENDESKPIPE_PII_SALT", ""),
            include_raw_custom_fields=include_raw_custom_fields,
            max_custom_field_columns=max_custom_field_columns,
            max_runtime_minutes=max_runtime_minutes,
        )

        with _build_client(
            subdomain, auth_mode.lower(), client_id, client_secret, oauth_scope, email, api_token
        ) as client:
            result = run_sync(client, destination, entitlements, cfg)
    except click.UsageError:
        raise
    except OSError as exc:
        safe_msg = _redact_secrets(str(exc), [client_secret, api_token, postgres_dsn, license_key])
        if exc.errno == errno.EROFS and dest_key == "parquet":
            click.echo(
                f"Output directory '{output_dir}' is mounted read-only. Remove ':ro' from the Docker volume mount "
                f"and pass --user \"$(id -u):$(id -g)\". Details: {safe_msg}",
                err=True,
            )
            sys.exit(1)
        if exc.errno in (errno.EACCES, errno.EPERM):
            if dest_key == "parquet":
                click.echo(
                    f"Permission denied writing to '{output_dir}'. If running in Docker, pass "
                    '--user "$(id -u):$(id -g)" (or make the host directory writable by uid 999). '
                    f"Details: {safe_msg}",
                    err=True,
                )
            else:
                target_file = exc.filename or "credential/state file"
                click.echo(
                    f"Permission denied accessing '{target_file}'. If running in Docker, pass "
                    '--user "$(id -u):$(id -g)" or ensure the file is readable by uid 999. '
                    f"Details: {safe_msg}",
                    err=True,
                )
            sys.exit(1)
        click.echo(f"Error: {safe_msg}", err=True)
        sys.exit(1)
    except (LicenseError, ZendeskAPIError, ValueError, RuntimeError) as exc:
        safe_msg = _redact_secrets(str(exc), [client_secret, api_token, postgres_dsn, license_key])
        click.echo(f"Error: {safe_msg}", err=True)
        sys.exit(1)
    except Exception as exc:
        safe_msg = _redact_secrets(str(exc), [client_secret, api_token, postgres_dsn, license_key])
        click.echo(f"Error ({type(exc).__name__}): {safe_msg}", err=True)
        sys.exit(1)
    finally:
        if destination is not None:
            destination.close()

    payload = {
        "status": "partial_runtime" if result.partial_runtime else ("truncated" if result.truncated else "ok"),
        "exit_code": result.exit_code,
        "tier": result.tier,
        "subdomain": result.subdomain,
        "effective_since_days": result.effective_since_days,
        "rows_by_table": result.rows_by_table,
        "skipped_streams": result.skipped_streams,
    }
    if log_http_hosts:
        payload["contacted_hosts"] = result.contacted_hosts

    if json_output:
        click.echo(json.dumps(payload, indent=2, sort_keys=True))
    else:
        click.echo(f"ZendeskPipe sync finished ({payload['status']}, tier={result.tier})")
        for tbl, cnt in sorted(result.rows_by_table.items()):
            click.echo(f"  {tbl}: {cnt:,} rows")
        for s_name, reason in sorted(result.skipped_streams.items()):
            click.echo(f"  [skipped] {s_name}: {reason}")
    if log_http_hosts:
        sys.stdout.flush()
        click.echo(f"[ZendeskPipe] Contacted HTTP hosts: {result.contacted_hosts}", err=True)
    sys.exit(result.exit_code)


@main.command("audit")
@_auth_options
@click.option("--days", type=click.IntRange(min=1, max=3650), default=30, show_default=True, help="Lookback window in days for active ticket counts (1-3650).")
@click.option(
    "--support-type-scope",
    type=click.Choice(["all", "agent", "ai_agent"], case_sensitive=False),
    default="all",
    show_default=True,
    help="Ticket scope for 24h event sampling.",
)
@click.option("--json-output", is_flag=True, default=False, help="Print machine-readable JSON report.")
def cmd_audit(
    subdomain: str,
    auth_mode: str,
    client_id: str | None,
    client_secret: str | None,
    oauth_scope: str,
    email: str | None,
    api_token: str | None,
    log_http_hosts: bool,
    days: int,
    support_type_scope: str,
    json_output: bool,
) -> None:
    """Estimate monthly MAR, Fivetran spend, Explore 50K status, and OAuth readiness (<10s)."""
    try:
        with _build_client(
            subdomain, auth_mode.lower(), client_id, client_secret, oauth_scope, email, api_token
        ) as client:
            report = run_audit(client, days=days, support_type_scope=support_type_scope.lower())
    except (ZendeskAPIError, ValueError) as exc:
        safe_msg = _redact_secrets(str(exc), [client_secret, api_token])
        click.echo(f"Audit failed: {safe_msg}", err=True)
        sys.exit(1)
    except Exception as exc:
        safe_msg = _redact_secrets(str(exc), [client_secret, api_token])
        click.echo(f"Audit failed ({type(exc).__name__}): {safe_msg}", err=True)
        sys.exit(1)

    if json_output:
        click.echo(json.dumps(report, indent=2, sort_keys=True))
    else:
        c = report["counts"]
        m = report["projected_monthly_mar"]
        def _fmt_cnt(v):
            return f"{v:,}" if isinstance(v, int) else "unavailable"
        click.echo(f"ZendeskPipe Audit: {report['subdomain']}.zendesk.com ({days}d)")
        click.echo(f"  Basis: {report['estimation_basis']}")
        click.echo(f"  Auth: {report['auth']['status']}")
        click.echo(
            f"  Counts: {_fmt_cnt(c['total_tickets'])} total tickets | {_fmt_cnt(c['active_tickets_period'])} active ({days}d) | "
            f"{_fmt_cnt(c['total_users'])} users | {_fmt_cnt(c['total_organizations'])} orgs | {_fmt_cnt(c['ticket_fields'])} fields"
        )
        for warn in report.get("warnings") or []:
            click.echo(f"  [warning] {warn}")
        mar_total = m["total_estimated_mar"]
        click.echo(
            f"  Projected Monthly MAR: ~{mar_total:,}"
            if isinstance(mar_total, int)
            else "  Projected Monthly MAR: unavailable"
        )
        ft_est = report["fivetran_standard_estimate_usd"]
        click.echo(
            f"  Fivetran Standard Est.: ${ft_est:,.2f}/mo ({report['fivetran_note']})"
            if isinstance(ft_est, (int, float))
            else f"  Fivetran Standard Est.: unavailable ({report['fivetran_note']})"
        )
        click.echo(f"  Zendesk Explore 50K Cap: {report['zendesk_explore_50k_cap']}")
        click.echo(f"  Recommended Tier: {report['recommended_tier']} ({report['recommended_price']})")
    if log_http_hosts:
        sys.stdout.flush()
        click.echo(f"[ZendeskPipe] Contacted HTTP hosts: {report['contacted_hosts']}", err=True)


def _run_doctor(
    subdomain: str,
    auth_mode: str,
    client_id: str | None,
    client_secret: str | None,
    oauth_scope: str,
    email: str | None,
    api_token: str | None,
    log_http_hosts: bool,
    support_type_scope: str,
    json_output: bool,
) -> None:
    try:
        with _build_client(
            subdomain, auth_mode.lower(), client_id, client_secret, oauth_scope, email, api_token
        ) as client:
            auth_info = client.ensure_auth()
            probes = client.probe_endpoints(support_type_scope=support_type_scope.lower())
            hosts = client.contacted_hosts
            norm_subdomain = client.subdomain
    except (ZendeskAPIError, ValueError) as exc:
        safe_msg = _redact_secrets(str(exc), [client_secret, api_token])
        click.echo(f"Doctor failed: {safe_msg}", err=True)
        sys.exit(1)
    except Exception as exc:
        safe_msg = _redact_secrets(str(exc), [client_secret, api_token])
        click.echo(f"Doctor failed ({type(exc).__name__}): {safe_msg}", err=True)
        sys.exit(1)

    safe_probes = []
    for p in probes:
        if "detail" in p and p["detail"] is not None:
            p = {**p, "detail": _redact_secrets(str(p["detail"]), [client_secret, api_token])[:200]}
        safe_probes.append(p)
    has_error = any(p["status"] == "ERROR" for p in safe_probes)
    payload = {
        "subdomain": norm_subdomain,
        "auth": auth_info,
        "probes": safe_probes,
        "contacted_hosts": hosts,
        "ready": not has_error,
    }
    if json_output:
        click.echo(json.dumps(payload, indent=2, sort_keys=True))
    else:
        click.echo(f"ZendeskPipe Doctor: {norm_subdomain}")
        click.echo(f"  Auth: {json.dumps(auth_info)}")
        for p in safe_probes:
            extra = f" (limit={p.get('rate_limit')}, rem={p.get('rate_remaining')})" if p["status"] == "OK" else f" ({p.get('detail', '')})"
            click.echo(f"  [{p['status']}] {p['endpoint']}{extra}")
    if log_http_hosts:
        sys.stdout.flush()
        click.echo(f"[ZendeskPipe] Contacted HTTP hosts: {hosts}", err=True)
    sys.exit(1 if has_error else 0)


@main.command("doctor")
@_auth_options
@click.option(
    "--support-type-scope",
    type=click.Choice(["all", "agent", "ai_agent"], case_sensitive=False),
    default="all",
    show_default=True,
    help="Ticket scope for endpoint probes.",
)
@click.option("--json-output", is_flag=True, default=False, help="Print machine-readable JSON summary.")
def cmd_doctor(
    subdomain: str,
    auth_mode: str,
    client_id: str | None,
    client_secret: str | None,
    oauth_scope: str,
    email: str | None,
    api_token: str | None,
    log_http_hosts: bool,
    support_type_scope: str,
    json_output: bool,
) -> None:
    """5-second read-only preflight checking OAuth auth and all 9 Zendesk endpoints."""
    _run_doctor(
        subdomain, auth_mode, client_id, client_secret, oauth_scope, email, api_token,
        log_http_hosts, support_type_scope, json_output,
    )


@main.command("verify-auth")
@_auth_options
@click.option(
    "--support-type-scope",
    type=click.Choice(["all", "agent", "ai_agent"], case_sensitive=False),
    default="all",
    show_default=True,
    help="Ticket scope for endpoint probes.",
)
@click.option("--json-output", is_flag=True, default=False, help="Print machine-readable JSON summary.")
def cmd_verify_auth(
    subdomain: str,
    auth_mode: str,
    client_id: str | None,
    client_secret: str | None,
    oauth_scope: str,
    email: str | None,
    api_token: str | None,
    log_http_hosts: bool,
    support_type_scope: str,
    json_output: bool,
) -> None:
    """Alias for `zendeskpipe doctor`."""
    _run_doctor(
        subdomain, auth_mode, client_id, client_secret, oauth_scope, email, api_token,
        log_http_hosts, support_type_scope, json_output,
    )


def _run_check_license(license_key: str | None, subdomain: str | None, json_output: bool) -> None:
    try:
        ent = verify_license_key(license_key, subdomain=subdomain)
    except LicenseError as exc:
        click.echo(f"INVALID: {exc}", err=True)
        sys.exit(1)

    payload = {
        "valid": True,
        "tier": ent.tier,
        "org": ent.org,
        "max_tickets": ent.max_tickets,
        "max_subdomains": ent.max_subdomains,
        "subdomains": list(ent.subdomains),
        "allowed_destinations": list(ent.allowed_destinations),
        "expires_at": ent.expires_at,
        "days_until_expiry": ent.days_until_expiry,
    }
    if json_output:
        click.echo(json.dumps(payload, indent=2, sort_keys=True))
    else:
        click.echo(f"VALID ZP1 license (tier={ent.tier}, org={ent.org})")
        click.echo(f"  max_tickets: {ent.max_tickets if ent.max_tickets is not None else 'unlimited'}")
        click.echo(f"  max_subdomains: {ent.max_subdomains if ent.max_subdomains is not None else 'unlimited'}")
        click.echo(f"  destinations: {', '.join(ent.allowed_destinations)}")
        if ent.expires_at:
            click.echo(f"  expires_at: {ent.expires_at} ({ent.days_until_expiry}d left)")


@main.command("check-license")
@click.option("--license-key", envvar="ZENDESKPIPE_LICENSE_KEY", show_envvar=True, default=None, help="Offline Ed25519 ZP1 license key.")
@click.option("--subdomain", envvar="ZENDESK_SUBDOMAIN", show_envvar=True, default=None, help="Optional Zendesk subdomain to verify binding.")
@click.option("--json-output", is_flag=True, default=False, help="Print machine-readable JSON summary.")
def cmd_check_license(license_key: str | None, subdomain: str | None, json_output: bool) -> None:
    """Offline Ed25519 verification of a ZP1 license key (zero network calls)."""
    _run_check_license(license_key, subdomain, json_output)


@main.command("license-info")
@click.option("--license-key", envvar="ZENDESKPIPE_LICENSE_KEY", show_envvar=True, default=None, help="Offline Ed25519 ZP1 license key.")
@click.option("--subdomain", envvar="ZENDESK_SUBDOMAIN", show_envvar=True, default=None, help="Optional Zendesk subdomain to verify binding.")
@click.option("--json-output", is_flag=True, default=False, help="Print machine-readable JSON summary.")
def cmd_license_info(license_key: str | None, subdomain: str | None, json_output: bool) -> None:
    """Alias for `zendeskpipe check-license`."""
    _run_check_license(license_key, subdomain, json_output)
