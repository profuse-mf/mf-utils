"""Synchronize RuleMudra lead statuses with the local database.

The poller uses lead_master.lender_ref_id as the RuleMudra lead_ref and calls:

    GET <RULEMUDRA_BASE_URL>/lead/{lead_ref}/status

Configured API details come from config.py and environment variables.
Valid RuleMudra JSON is recorded even when the HTTP status is 400. This is
important for responses such as MISSING_CONSENT, whose top-level status is
REJECTED.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import pymysql

from config import (
    RULEMUDRA_API_KEY,
    RULEMUDRA_BASE_URL,
    RULEMUDRA_LENDER_ID,
    db_config,
)
from mf_disbursals_store import persist_lender_status_poll

MYSQL_CONFIG = db_config()
STALE_DAYS = 30
REQUEST_DELAY_SECONDS = 1
RULEMUDRA_STATUS_PATH = "/lead/{lead_ref}/status"
RULEMUDRA_API_KEY_HEADER = "x-api-key"

SKIP_DISBURSE_STATUSES = (
    "disbursed",
    "rejected",
)

LEADS_QUERY_TEMPLATE = """
SELECT
    lm.id,
    lm.user_id,
    lm.application_id,
    lm.lender_id,
    lm.lender_ref_id
FROM lead_master AS lm
WHERE lm.lender_id = %s
  AND lm.status = 1
  {date_filter}
  AND TRIM(IFNULL(lm.lender_ref_id, '')) <> ''
  AND LOWER(TRIM(IFNULL(lm.disburse_status, ''))) NOT IN ({skip_placeholders})
  AND LOWER(TRIM(IFNULL(lm.disburse_status, ''))) NOT LIKE 'rejected:%'
ORDER BY lm.id
"""


def normalize_value(value):
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.upper() in {"NA", "NULL", "NONE"}:
        return None
    return text


def require_config():
    missing = []
    if not RULEMUDRA_BASE_URL:
        missing.append("RULEMUDRA_BASE_URL")
    if not RULEMUDRA_API_KEY:
        missing.append("RULEMUDRA_API_KEY")
    if missing:
        raise RuntimeError(
            "RuleMudra config missing. Set in .env: " + ", ".join(missing)
        )


def resolve_lender_id():
    if RULEMUDRA_LENDER_ID:
        return int(RULEMUDRA_LENDER_ID)

    conn = pymysql.connect(**MYSQL_CONFIG)
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT id
                FROM mf_lenders
                WHERE LOWER(lender_name) LIKE %s
                   OR LOWER(IFNULL(product_offering, '')) LIKE %s
                ORDER BY id
                LIMIT 1
                """,
                ("%rulemudra%", "%rulemudra%"),
            )
            row = cursor.fetchone()
            if not row:
                raise RuntimeError(
                    "Could not resolve RuleMudra lender_id from mf_lenders. "
                    "Set RULEMUDRA_LENDER_ID in .env."
                )
            return int(row["id"])
    finally:
        conn.close()


def fetch_leads(lender_id, include_all=False):
    date_filter = "" if include_all else "AND lm.created >= NOW() - INTERVAL %s DAY"
    placeholders = ", ".join(["%s"] * len(SKIP_DISBURSE_STATUSES))
    query = LEADS_QUERY_TEMPLATE.format(
        date_filter=date_filter,
        skip_placeholders=placeholders,
    )
    params = (lender_id, *SKIP_DISBURSE_STATUSES)
    if not include_all:
        params = (lender_id, STALE_DAYS, *SKIP_DISBURSE_STATUSES)

    conn = pymysql.connect(**MYSQL_CONFIG)
    try:
        with conn.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.fetchall()
    finally:
        conn.close()


def build_status_url(lead_ref):
    encoded_lead_ref = urllib.parse.quote(str(lead_ref).strip(), safe="")
    base_url = RULEMUDRA_BASE_URL.rstrip("/")
    status_path = RULEMUDRA_STATUS_PATH.format(lead_ref=encoded_lead_ref)
    return f"{base_url}{status_path}"


def fetch_rulemudra_status(lead_ref):
    url = build_status_url(lead_ref)
    headers = {
        "Accept": "application/json",
        RULEMUDRA_API_KEY_HEADER or "x-api-key": str(RULEMUDRA_API_KEY).strip(),
    }

    print("  Request:")
    print("    GET", url)
    print(f"    {RULEMUDRA_API_KEY_HEADER or 'x-api-key'}: ***")

    request = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw_body = response.read().decode("utf-8")
            print(f"  Response HTTP {response.getcode()}:")
            print(f"    {raw_body}")
            return json.loads(raw_body) if raw_body else {}
    except urllib.error.HTTPError as exc:
        raw_body = exc.read().decode("utf-8", errors="replace")
        print(f"  Response HTTP {exc.code}:")
        print(f"    {raw_body}")
        try:
            payload = json.loads(raw_body) if raw_body else {}
        except json.JSONDecodeError:
            payload = {}
        if isinstance(payload, dict) and payload:
            return payload
        raise RuntimeError(
            f"RuleMudra API error {exc.code} for lead_ref={lead_ref}: {raw_body}"
        ) from exc


def extract_status_payload(response_body):
    if not isinstance(response_body, dict):
        return None
    data = response_body.get("data")
    if isinstance(data, dict) and data:
        return data
    if isinstance(data, list) and data and isinstance(data[0], dict):
        return data[0]
    if "status" in response_body:
        return response_body
    return None


def map_disburse_fields(payload):
    status = normalize_value(payload.get("status") or payload.get("lead_status"))
    journey_status = normalize_value(payload.get("journey_status"))
    code = normalize_value(payload.get("code"))
    message = normalize_value(payload.get("message"))

    if status:
        status = status.upper()

    if journey_status:
        disburse_status = journey_status.lower()
    elif status:
        disburse_status = status.lower()
    else:
        disburse_status = None

    if status == "REJECTED":
        disburse_status = f"rejected: {code}" if code else "rejected"

    amount = normalize_value(
        payload.get("disbursed_amount")
        or payload.get("disbursal_amount")
        or payload.get("amount")
    )
    disburse_datetime = normalize_value(
        payload.get("disbursed_at")
        or payload.get("disbursement_date")
        or payload.get("updated_at")
    )

    if status is None and code:
        disburse_status = f"error: {code}"
    elif status is None and message:
        disburse_status = "error"

    return disburse_status, amount, disburse_datetime


def persist_poll(
    lead_id,
    *,
    response_json,
    disburse_status=None,
    disburse_amount=None,
    disburse_datetime=None,
    user_id=None,
    application_id=None,
    lender_id=None,
    lender_ref_id=None,
    apply_to_lead_and_disbursals=True,
):
    conn = pymysql.connect(**MYSQL_CONFIG)
    try:
        return persist_lender_status_poll(
            conn,
            lead_id=lead_id,
            response_json=response_json,
            disburse_status=disburse_status,
            disburse_amount=disburse_amount,
            disburse_datetime=disburse_datetime,
            user_id=user_id,
            application_id=application_id,
            lender_id=lender_id,
            lender_ref_id=lender_ref_id,
            apply_to_lead_and_disbursals=apply_to_lead_and_disbursals,
        )
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def process_rulemudra_statuses(include_all=False):
    require_config()
    lender_id = resolve_lender_id()
    leads = fetch_leads(lender_id, include_all=include_all)

    print(f"RuleMudra status URL template: {RULEMUDRA_STATUS_PATH}")
    print(f"lender_id={lender_id}")
    window = "all time" if include_all else f"last {STALE_DAYS} days"
    print(f"Found {len(leads)} lead(s) ({window})")

    updated_count = 0
    logged_only_count = 0
    failed_count = 0

    for lead in leads:
        lead_id = lead["id"]
        lead_ref = normalize_value(lead["lender_ref_id"])
        print(f"Processing lead_id={lead_id}, lead_ref={lead_ref}")

        try:
            response_body = fetch_rulemudra_status(lead_ref)
            payload = extract_status_payload(response_body) or {}
            disburse_status, disburse_amount, disburse_datetime = map_disburse_fields(payload)
            partner_lead_id = normalize_value(payload.get("partner_lead_id")) or lead_ref
            result = persist_poll(
                lead_id,
                response_json=response_body,
                disburse_status=disburse_status,
                disburse_amount=disburse_amount,
                disburse_datetime=disburse_datetime,
                user_id=lead.get("user_id"),
                application_id=lead.get("application_id"),
                lender_id=lead.get("lender_id") or lender_id,
                lender_ref_id=partner_lead_id,
                apply_to_lead_and_disbursals=True,
            )
            updated_count += 1
            print(
                f"  Persisted: disburse_status={disburse_status}, "
                f"disburse_amount={disburse_amount}, "
                f"disburse_datetime={disburse_datetime}, "
                f"status_log_id={result.get('status_log_id')}"
            )
        except Exception as exc:
            try:
                result = persist_poll(
                    lead_id,
                    response_json={"error": str(exc), "lead_ref": lead_ref},
                    user_id=lead.get("user_id"),
                    application_id=lead.get("application_id"),
                    lender_id=lead.get("lender_id") or lender_id,
                    lender_ref_id=lead_ref,
                    apply_to_lead_and_disbursals=False,
                )
                logged_only_count += 1
                print(
                    f"  Logged error status_log_id={result.get('status_log_id')}",
                    file=sys.stderr,
                )
            except Exception as log_exc:
                failed_count += 1
                print(f"  Failed logging: {log_exc}", file=sys.stderr)
            print(f"  Failed: {exc}", file=sys.stderr)

        time.sleep(REQUEST_DELAY_SECONDS)

    print()
    print(
        f"Done. Updated={updated_count}, LoggedOnly={logged_only_count}, "
        f"Failed={failed_count}"
    )


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Sync RuleMudra lead statuses")
    parser.add_argument(
        "--all",
        dest="include_all",
        action="store_true",
        help=f"Process all matching leads (ignore {STALE_DAYS}-day window)",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    try:
        args = parse_args()
        process_rulemudra_statuses(include_all=args.include_all)
    except Exception as exc:
        print(f"RuleMudra status sync failed: {exc}", file=sys.stderr)
        sys.exit(1)
