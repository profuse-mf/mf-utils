"""Fetch a Fastrupees lead status by lead ID."""

import argparse
import time
from datetime import datetime
import json
import sys
import urllib.error
import urllib.request

import pymysql

from config import FAST_RUPEES_API_CREDENTIAL, FAST_RUPEES_BASE_URL, FAST_RUPEES_LENDER_ID, FAST_RUPEES_STATUS_API_URL, db_config
from mf_disbursals_store import persist_lender_status_poll

MYSQL_CONFIG = db_config()
STALE_DAYS = 30
REQUEST_DELAY_SECONDS = 1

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
    lm.lender_ref_id,
FROM lead_master AS lm
JOIN mf_users AS u ON u.id = lm.user_id
WHERE lm.lender_id = %s
  AND lm.status = 1
  {date_filter}
  AND LOWER(TRIM(IFNULL(lm.disburse_status, ''))) NOT IN ({skip_placeholders})
ORDER BY lm.id
"""

def require_config():
    missing = []
    if not FAST_RUPEES_STATUS_API_URL:
        missing.append("FAST_RUPEES_STATUS_API_URL / FAST_RUPEES_BASE_URL")
    if not FAST_RUPEES_API_CREDENTIAL:
        missing.append("FAST_RUPEES_API_CREDENTIAL")
    if not FAST_RUPEES_LENDER_ID:
        missing.append("FAST_RUPEES_LENDER_ID")
    if missing:
        raise RuntimeError(
            "Fastrupees config missing. Set in .env: " + ", ".join(missing)
        )
        
def resolve_lender_id():
    if FAST_RUPEES_LENDER_ID:
        return int(FAST_RUPEES_LENDER_ID)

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
                ("%fastrupees%", "%fastrupees%"),
            )
            row = cursor.fetchone()
            if not row:
                raise RuntimeError(
                    "Could not resolve Fastrupees lender_id from mf_lenders. "
                    "Set FAST_RUPEES_LENDER_ID in .env."
                )
            return int(row["id"])
    finally:
        conn.close()
        
def normalize_value(value):
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.upper() == "NA":
        return None
    return text

def fetch_leads(lender_id, include_all=False):
    date_filter = (
        "" if include_all else "AND lm.created >= NOW() - INTERVAL %s DAY"
    )
    query = LEADS_QUERY_TEMPLATE.format(
        date_filter=date_filter,
        skip_placeholders=", ".join(["%s"] * len(SKIP_DISBURSE_STATUSES)),
    )
    if include_all:
        params = (lender_id, *SKIP_DISBURSE_STATUSES)
    else:
        params = (lender_id, STALE_DAYS, *SKIP_DISBURSE_STATUSES)
    conn = pymysql.connect(**MYSQL_CONFIG)
    try:
        with conn.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.fetchall()
    finally:
        conn.close()
        


def fetch_fastrupees_status(lead_id):
    payload = {"leadId": str(lead_id).strip()}
    body = json.dumps(payload).encode("utf-8")
    credential = str(FAST_RUPEES_API_CREDENTIAL or "").strip()
    if not credential:
        raise RuntimeError("Set FAST_RUPEES_API_CREDENTIAL in .env.")
    if not FAST_RUPEES_STATUS_API_URL:
        raise RuntimeError("Set FAST_RUPEES_STATUS_API_URL in .env.")

    request = urllib.request.Request(
        FAST_RUPEES_STATUS_API_URL,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "x-api-credential": credential,
        },
        method="POST",
    )

    try:
            with urllib.request.urlopen(request, timeout=30) as response:
                raw = response.read().decode("utf-8")
                return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
            error_body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Fastrupees API error {exc.code} for leadId={lead_id}: {error_body}"
            ) from exc
            
def extract_status_payload(response_body):
    if not isinstance(response_body, dict):
        return None

    data = response_body.get("data")
    if isinstance(data, dict) and data:
        return data
    if isinstance(data, list) and data and isinstance(data[0], dict):
        return data[0]

    if any(
        key in response_body
        for key in ("status", "unique_id", "disbursed_amount", "stage")
    ):
        return response_body

    return None

def map_disburse_fields(item):
    status = normalize_value(item.get("status"))
    stage = normalize_value(item.get("stage"))
    step_code = normalize_value(item.get("step_code"))

    disburse_status = status    
    if status and status.lower() == "pending" and (stage or step_code):
        parts = [status]
        if stage:
            parts.append(stage)
        if step_code:
            parts.append(step_code)
        disburse_status = " / ".join(parts)
    elif status and status.lower() == "rejected":
        reason = normalize_value(item.get("rejection_reason"))
        if reason:
            disburse_status = f"{status}: {reason}"

    disburse_amount = normalize_value(
        item.get("disbursed_amount")
        or item.get("disbursal_amount")
        or item.get("offeredAmount")
    )
    disburse_datetime = normalize_value(
        item.get("disbursed_at")
        or item.get("disbursed_date")
        or item.get("disburse_datetime")
    )
    pending_step = stage or step_code
    return disburse_status, disburse_amount, disburse_datetime, pending_step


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
            apply_to_lead_and_disbursals=apply_to_lead_and_disbursals,
        )
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
        
def process_fastrupees_statuses(include_all=False):
    require_config()
    lender_id = resolve_lender_id()
    leads = fetch_leads(lender_id, include_all=include_all)
    
    print(f"Fastrupees status URL: {FAST_RUPEES_STATUS_API_URL}")
    print(f"Fastrupees base URL: {FAST_RUPEES_BASE_URL}")
    print(f"lender_id={lender_id}")
    window = "all time" if include_all else f"last {STALE_DAYS} days"
    print(f"Found {len(leads)} lead(s) ({window})")
    
    updated_count = 0
    logged_only_count = 0
    failed_count = 0
    disbursals_count = 0
    for lead in leads:
            lead_id = lead["id"]
            lender_ref_id = str(lead["lender_ref_id"]).strip()
            print(
                f"Processing lead_id={lead_id}, "
                f"lender_ref_id={lender_ref_id}"
            )
            
            try:
                response_body = fetch_fastrupees_status(lender_ref_id)
                print("  Response (raw):")
                print(
                        f"    {json.dumps(response_body, ensure_ascii=False, default=str)}"
                )
                item = extract_status_payload(response_body) or {}
                (
                    disburse_status,
                    disburse_amount,
                    disburse_datetime,
                    _pending_step,
                ) = map_disburse_fields(item)
                if not disburse_status and isinstance(response_body, dict):
                    disburse_status = normalize_value(
                        response_body.get("message") or response_body.get("status")
                    )
                apply_full = isinstance(response_body, dict)
                result = persist_poll(
                    lead_id,
                    response_json=response_body,
                    disburse_status=disburse_status,
                    disburse_amount=disburse_amount,
                    disburse_datetime=disburse_datetime,
                    user_id=lead.get("user_id"),
                    application_id=lead.get("application_id"),
                    lender_id=lead.get("lender_id") or lender_id,
                    apply_to_lead_and_disbursals=apply_full,
                )
                if apply_full:
                    updated_count += 1
                    print(
                        f"  Persisted: disburse_status={disburse_status}, "
                        f"disburse_amount={disburse_amount}, "
                        f"disburse_datetime={disburse_datetime}, "
                        f"status_log_id={result.get('status_log_id')}"
                    )
                else:
                    logged_only_count += 1
                    if result.get("disbursal"):
                        disbursals_count += 1
                        print(
                            f"  mf_disbursals {result['disbursal']}: "
                            f"application_id={result.get('application_id')}, "
                            f"lender_id={result.get('lender_id')}"
                        )
            except Exception as exc:
                try:
                    result = persist_poll(
                        lead_id,
                        response_json={
                            "error": str(exc),
                            "lender_ref_id": lender_ref_id,
                        },
                                user_id=lead.get("user_id"),
                                application_id=lead.get("application_id"),
                                lender_id=lead.get("lender_id") or lender_id,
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
        f"Failed={failed_count}, mf_disbursals={disbursals_count}"
    )
                        
    
def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Sync Fastrupees Loan lead statuses")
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
        process_fastrupees_statuses(include_all=args.include_all)
    except Exception as exc:
        print(f"Fastrupees Loan status sync failed: {exc}", file=sys.stderr)
        sys.exit(1)

