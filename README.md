# ZendeskPipe

[![Live Demo](https://img.shields.io/badge/Live_Demo_%26_Calculator-theoaklabs.com-0891b2)](https://www.theoaklabs.com/zendeskpipe)
[![Release](https://img.shields.io/github/v/release/theoaklabs/zendeskpipe)](https://github.com/theoaklabs/zendeskpipe/releases)
[![GHCR](https://img.shields.io/badge/GHCR-ghcr.io%2Ftheoaklabs%2Fzendeskpipe%3Av1-1e293b)](https://github.com/theoaklabs/zendeskpipe/pkgs/container/zendeskpipe)
[![License](https://img.shields.io/badge/License-Source--Available-0f766e)](./LICENSE)

**Zero-egress Customer-VPC runner syncing Zendesk Support & SLA data into Postgres, Parquet, S3/R2, BigQuery, or Snowflake.**

Built by [Oak Labs LLC](https://www.theoaklabs.com/zendeskpipe) as a signed Docker image and GitHub Action (`theoaklabs/zendeskpipe@v1`). Your Zendesk credentials and customer support transcripts never leave your VPC or GitHub Actions runner.

> **See it live:** Watch the real CLI screen recording and model your Fivetran MAR savings at **[theoaklabs.com/zendeskpipe#calculator](https://www.theoaklabs.com/zendeskpipe#calculator)**.

## Why Teams Run ZendeskPipe
- **Ready for Zendesk's April 30, 2027 API Token Shutdown:** Uses first-party **Confidential OAuth (`client_credentials`)** by default with automatic in-memory token refresh (proactive refresh before `expires_in` plus single `401` retry). Legacy `--auth-mode api-token` remains available only as a deprecated fallback with loud warnings.
- **First-Party Incremental Exports:** Runs directly inside your own infrastructure using your own Zendesk OAuth client, staying exempt from third-party `/api/v2/incremental/*` restrictions. *(Note: Zendesk enforces its 10/20 RPM incremental rate limits tenant-wide; if running alongside Fivetran during cutover, stagger schedules or expect brief backoff.)*
- **Zero Fivetran MAR Blowups & No Explore 50,000-Row Cap:** Flat monthly pricing regardless of `ticket_field_history` churn or bulk macro updates.
- **Zero-dbt BI-Ready Tables:** Flattens numeric `custom_fields` into rename-pinned typed `cf_{slug}_{id}` columns, sideloads authoritative `metric_sets` (zero reopen math), keeps raw `ticket_metric_events` immutable, and ships 6 DuckDB-tested SQL starter queries.
- **Bounded `<512 MB` RAM on 7 GB CI Runners:** Streams sequentially one stream at a time with monthly-partitioned Parquet/S3 output (`year=YYYY/month=MM/`), 5K-row Postgres `COPY` batches, 25K-row BigQuery Parquet staging loads, and 25K-row Snowflake Parquet `PUT`/`COPY`.

## 30-Second Security Verification
1. **Verify Signed Image Provenance & SBOM:**
   ```bash
   gh attestation verify oci://ghcr.io/theoaklabs/zendeskpipe:v1 --owner theoaklabs
   ```
2. **Audit Outbound Egress Live:**
   Inspect every outbound HTTP host contacted during any run:
   ```bash
   docker run --rm \
     -e ZENDESK_SUBDOMAIN=yourcompany \
     -e ZENDESK_CLIENT_ID="$ZENDESK_CLIENT_ID" \
     -e ZENDESK_CLIENT_SECRET="$ZENDESK_CLIENT_SECRET" \
     ghcr.io/theoaklabs/zendeskpipe:v1 doctor --log-http-hosts
   ```
   Every request is locked strictly to `https://<subdomain>.zendesk.com`. License checks (`ZP1.*` Ed25519 keys) execute 100% offline with zero network calls.
3. **Self-Build in 60 Seconds:** Prefer building inside your own registry?
   ```bash
   docker build -t internal/zendeskpipe https://github.com/theoaklabs/zendeskpipe.git#v1.1.1
   ```

## Quick Start (Confidential OAuth -> Local Parquet)
1. In Zendesk **Admin Center** -> **Apps and integrations** -> **APIs** -> **OAuth clients** -> **Add OAuth client**.
2. Choose **Client kind: Confidential**, grant scope `read`, save, and copy the generated secret.
3. Run preflight, MAR audit, and your first Free Sandbox sync via Docker (pass `--user "$(id -u):$(id -g)"` and mount `./out` when writing local Parquet so files stay owned by your host user):
```bash
mkdir -p ./out

# 5-second read-only endpoint preflight
docker run --rm \
  -e ZENDESK_SUBDOMAIN=yourcompany \
  -e ZENDESK_CLIENT_ID="$ZENDESK_CLIENT_ID" \
  -e ZENDESK_CLIENT_SECRET="$ZENDESK_CLIENT_SECRET" \
  ghcr.io/theoaklabs/zendeskpipe:v1 doctor --log-http-hosts

# <10-second MAR & Fivetran savings estimate
docker run --rm \
  -e ZENDESK_SUBDOMAIN=yourcompany \
  -e ZENDESK_CLIENT_ID="$ZENDESK_CLIENT_ID" \
  -e ZENDESK_CLIENT_SECRET="$ZENDESK_CLIENT_SECRET" \
  ghcr.io/theoaklabs/zendeskpipe:v1 audit --log-http-hosts

# Free Sandbox sync (<= 1,000 tickets, defaults to --since-days 30)
docker run --rm --user "$(id -u):$(id -g)" \
  -v "$(pwd)/out:/data/out" \
  -e ZENDESK_SUBDOMAIN=yourcompany \
  -e ZENDESK_CLIENT_ID="$ZENDESK_CLIENT_ID" \
  -e ZENDESK_CLIENT_SECRET="$ZENDESK_CLIENT_SECRET" \
  ghcr.io/theoaklabs/zendeskpipe:v1 sync --dest parquet --output-dir /data/out --log-http-hosts
```
*(Or install locally with `pip install .` to run bare `zendeskpipe` commands.)*

## Destination Quick Reference
| `--dest` | Required Env Vars / Flags | Notes |
|---|---|---|
| `parquet` | `--output-dir /data/out` (mount `-v "$(pwd)/out:/data/out"`) | DuckDB-ready monthly Snappy Parquet. In GitHub Actions, cache/upload `_zendeskpipe_state.json` between runs to keep incremental cursors. |
| `s3` | `ZENDESKPIPE_S3_URI`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` | Add `S3_ENDPOINT_URL` for Cloudflare R2 or MinIO. Default destination in `action.yml`. |
| `postgres` | `POSTGRES_DSN` (optional `PG_SCHEMA`, default `zendesk`) | 5K-row transactional `COPY` upserts. |
| `bigquery` | `BQ_PROJECT`, `GOOGLE_APPLICATION_CREDENTIALS` (optional `BQ_DATASET`, `BQ_LOCATION`) | 25K-row Parquet staging `MERGE`. |
| `snowflake` | `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE`, plus `SNOWFLAKE_PRIVATE_KEY_PATH` (or `SNOWFLAKE_PASSWORD`) | 25K-row Parquet `PUT`/`COPY` + `MERGE` with UTC session. |

> **Multi-subdomain note (Team / Scale):** Zendesk ticket IDs start at `1` in every account. Use a separate `--output-dir`, `--s3-prefix`, `--pg-schema`, `--bq-dataset`, or `--sf-schema` per subdomain. ZendeskPipe refuses to mix two subdomains into the same destination state to prevent overwrites.

## CLI Commands
| Command | Purpose |
|---|---|
| `zendeskpipe sync` | Incremental sync into `parquet`, `s3`, `postgres`, `bigquery`, or `snowflake` |
| `zendeskpipe audit` | `<10s` count-based MAR projection, Fivetran cost estimate, Explore 50K check & OAuth readiness |
| `zendeskpipe doctor` (alias: `verify-auth`) | Tests OAuth `client_credentials` and probes all 9 endpoints individually |
| `zendeskpipe check-license` (alias: `license-info`) | Offline Ed25519 `ZP1` license inspection |

### Deterministic Privacy Flags (Zero Regex Promises)
- `--exclude-comments`: Omits `include=comment_events` at the API layer so comment bodies are never fetched.
- `--exclude-free-text`: Implies `--exclude-comments`, nulls `tickets.subject`, `tickets.description`, `tickets.satisfaction_comment`, `satisfaction_ratings.comment`, `satisfaction_ratings.reason`, custom `text`/`textarea`/`regexp`/`partialcreditcard` fields (and strips unknown/deleted custom field IDs from `custom_fields_json` and `ticket_field_history.new_value`), nulls `notes`/`details` on `users` and `organizations`, and clears `organizations.organization_fields_json`.
- `--hash-user-pii`: Requires `ZENDESKPIPE_PII_SALT`; replaces `users.name`, `users.email`, and `users.phone` with salted SHA-256 digests (`*_sha256`).

> **Operational Scope & GDPR Note:** Soft-deleted and Day-30 scrubbed tickets are tracked cleanly via `is_deleted`, `is_scrubbed`, and `deleted_detected_at` (preserving previously synced historical columns across repeat scrubbed syncs). Permanently hard-purged GDPR right-to-be-forgotten tickets do not emit a tombstone from Zendesk incremental exports; customer data teams remain responsible for warehouse-side erasure deletes or `--full-refresh` compliance workflows.

## 10 Normalized Tables
- `tickets` (PK `ticket_id`, monthly-partitioned on Parquet/S3, single typed `cf_{slug}_{id}` columns by default; opt-in `--include-raw-custom-fields`)
- `ticket_metrics` (PK `ticket_id`, from sideloaded `metric_sets`)
- `ticket_metric_events` (PK `event_id`, monthly-partitioned immutable SLA/metric ledger)
- `ticket_field_history` (PK `event_id`, monthly-partitioned dynamic-key `Create`/`Change` rows; use SQL `LAG()` for transitions)
- `ticket_comments` (PK `comment_id`, monthly-partitioned, skipped with `--exclude-comments`)
- `users` (PK `user_id`), `organizations` (PK `organization_id`), `groups` (PK `group_id`), `satisfaction_ratings` (PK `rating_id`), `ticket_fields` (PK `field_id`)

## SQL Starter Pack (`sql/`)
1. `sql/ticket_sla_metrics_view.sql` (deterministic view over `ticket_metric_events`, filtering `event_type <> 'measure'` while preserving legitimate `instance_id = 0` metrics)
2. `sql/sla_compliance_explore_parity.sql`
3. `sql/reply_and_resolution_percentiles.sql`
4. `sql/reopen_rate_and_backlog_aging.sql` (includes `LAG()` status transitions)
5. `sql/csat_by_group_and_tag.sql`
6. `sql/custom_field_and_mar_breakdown.sql`

## Pricing (All 5 Destinations Included on Every Tier)
| Tier | Monthly (14-Day Free Trial) | Annual (20% Off) | Ticket Cap | Subdomains |
|---|---|---|---|---|
| **Free Sandbox** | `$0` | `$0` | `1,000` / run | `1` |
| **Starter** | `$99/mo` | `$950/yr` | `50,000` / run | `1` |
| **Team** | `$249/mo` | `$2,390/yr` | `250,000` / run | `3` |
| **Scale** | `$449/mo` | `$4,310/yr` | Unlimited | Unlimited |

Get a license key at [theoaklabs.com/zendeskpipe#pricing](https://www.theoaklabs.com/zendeskpipe#pricing) or email `support@theoaklabs.com`. Manage or cancel anytime via the [Stripe Customer Portal](https://billing.stripe.com/p/login/6oU3cpg0Sag2aIh5q82wU00).

## What ZendeskPipe Doesn't Do (Honest Scope)

- **Not a hosted SaaS connector or BI dashboard app:** Runs inside your own VPC or GitHub Actions runner and lands 10 normalized tables plus DuckDB-tested SQL views for your existing BI tool.
- **Not a two-way write-back tool or Talk/Sell/Guide extractor:** Focused strictly on **Zendesk Support & SLA** analytics (tickets, metrics, metric events, field history, comments, users, organizations, groups, CSAT, and fields). Does not sync side conversations, custom objects, omnichannel/messaging transcripts, or business-hours schedules. Note that `ticket_metrics.solved_at` comes from Zendesk's sideloaded `metric_sets` and may be `NULL` on older legacy tickets lacking a metric set.
- **Does not catch hard-purged GDPR right-to-be-forgotten tombstones:** Soft-deleted and Day-30 scrubbed tickets are preserved safely (`is_deleted` / `is_scrubbed`), while permanently hard-purged GDPR tickets emit no tombstone from Zendesk incremental exports and must be deleted in your warehouse or via `--full-refresh`.
- **No brittle regex PII promises:** Privacy flags (`--exclude-comments`, `--exclude-free-text`, `--hash-user-pii`) operate deterministically at the API and field layer rather than guessing with regex.

## Technical Guides

- [Zendesk April 30, 2027 API Token Shutdown Guide](https://www.theoaklabs.com/zendeskpipe/api-token-deprecation)
- [Zendesk Incremental Export OAuth Guide](https://www.theoaklabs.com/zendeskpipe/incremental-export-oauth)
- [Fivetran Zendesk MAR & Explore 50K Alternative](https://www.theoaklabs.com/zendeskpipe/fivetran-zendesk-mar-alternative)

## License
Source-available for inspection and audit under the Oak Labs LLC Source-Available License ([LICENSE](./LICENSE)).
