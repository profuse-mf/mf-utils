"""Synchronize PaySalaryLoan lead and disbursal statuses with the local database.

Purpose
-------
This script polls PaySalaryLoan for leads submitted by MoneyFatafat and stores
both the latest API response and normalized status fields. It is the status
counterpart to the PaySalaryLoan lead-submission integration.

How it works
------------
1. Selects active PaySalaryLoan leads from ``lead_master``. The script uses
   ``PAYSALARY_LOAN_LENDER_ID`` when configured, or resolves the lender ID by
   searching ``mf_lenders`` for a PaySalaryLoan name.
2. By default, processes only leads created within the most recent 30 days.
   Use ``--all`` to process every matching lead.
3. Skips terminal leads whose ``disburse_status`` is already disbursed,
   clawback, or rejected, and skips leads without ``lender_ref_id``.
4. Calls ``GET <base_url>/leads/<lender_ref_id>/status`` using the partner,
   API key, access key, timestamp, request ID, and HMAC-SHA256 signature headers
   configured in ``config.py``.
5. Normalizes the API ``status`` value, writes it to ``lead_master``, and also
   updates ``mf_disbursals`` and the lender-status history/current tables through
   ``persist_lender_status_poll``.

Status mapping
--------------
Supported lead statuses are RECEIVED, QUALIFIED, NOT_QUALIFIED, APPROVED,
REJECTED, DISBURSED, and NOT_DISBURSED. Rejections include a normalized reason
as ``rejected: <reason>`` and NOT_QUALIFIED becomes ``not_qualified``.

The ``DISBURSED`` and ``CLAWBACK`` callback mapper is also included for lender
callbacks: DISBURSED maps to ``disbursed`` with ``disbursed_at`` as the date,
while CLAWBACK maps to ``clawback: <reason>``. Callback reasons are restricted
to FRAUD, FIRST_PAYMENT_DEFAULT, COOLING_OFF_CANCELLED, and
DISBURSAL_REVERSED.

Persistence and failure handling
--------------------------------
Every API response or error is recorded in the shared lender-status log tables.
A valid status response also updates lead/disbursal fields. An HTTP/API or
mapping error is logged with ``apply_to_lead_and_disbursals=False`` so an
invalid response does not overwrite known lead status fields.

Configuration
-------------
Set these environment variables in ``.env`` when overriding defaults:
``PAYSALARY_LOAN_BASE_URL``, ``PAYSALARY_LOAN_PARTNER``,
``PAYSALARY_LOAN_API_KEY``, ``PAYSALARY_LOAN_ACCESS_KEY``,
``PAYSALARY_LOAN_SECRET``, and ``PAYSALARY_LOAN_LENDER_ID``.

Examples
--------
Process leads from the last 30 days::

    python paysalaryloan_status.py

Process every matching lead::

    python paysalaryloan_status.py --all
"""

import argparse
import hashlib
import hmac
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import pymysql

from config import (
    PAYSALARY_LOAN_ACCESS_KEY,
    PAYSALARY_LOAN_API_KEY,
    PAYSALARY_LOAN_BASE_URL,
    PAYSALARY_LOAN_LENDER_ID,
    PAYSALARY_LOAN_PARTNER,
    PAYSALARY_LOAN_SECRET,
    db_config,
)
from mf_disbursals_store import persist_lender_status_poll

MYSQL_CONFIG = db_config()
STALE_DAYS = 30
REQUEST_DELAY_SECONDS = 1

SKIP_DISBURSE_STATUSES = (
    "disbursed",
    "clawback",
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
  AND LOWER(TRIM(IFNULL(lm.disburse_status, ''))) NOT IN ({skip_placeholders})
  AND TRIM(IFNULL(lm.lender_ref_id, '')) <> ''
ORDER BY lm.id
"""

LEAD_STATUSES = {
    "RECEIVED",
    "QUALIFIED",
    "NOT_QUALIFIED",
    "APPROVED",
    "REJECTED",
    "DISBURSED",
    "NOT_DISBURSED",
}

REJECTION_REASON_CODES = {
    "GEO_NOT_SERVED",
    "DUPLICATE",
    "ELIGIBILITY_FAIL",
    "KYC_FAIL",
    "CREDIT_POLICY_DECLINE",
    "INCOMPLETE",
    "WITHDRAWN",
}

DISBURSAL_EVENTS = {"DISBURSED", "CLAWBACK"}

CLAWBACK_REASON_CODES = {
    "FRAUD",
    "FIRST_PAYMENT_DEFAULT",
    "COOLING_OFF_CANCELLED",
    "DISBURSAL_REVERSED",
}


def normalize_value(value):
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.upper() in {"NA", "NULL", "NONE"}:
        return None
    return text


def require_config():
    missing = []
    if not PAYSALARY_LOAN_BASE_URL:
        missing.append("PAYSALARY_LOAN_BASE_URL")
    if not PAYSALARY_LOAN_API_KEY:
        missing.append("PAYSALARY_LOAN_API_KEY")
    if not PAYSALARY_LOAN_PARTNER:
        missing.append("PAYSALARY_LOAN_PARTNER")
    if not PAYSALARY_LOAN_ACCESS_KEY:
        missing.append("PAYSALARY_LOAN_ACCESS_KEY")
    if not PAYSALARY_LOAN_SECRET:
        missing.append("PAYSALARY_LOAN_SECRET")
    if not PAYSALARY_LOAN_LENDER_ID:
        missing.append("PAYSALARY_LOAN_LENDER_ID")
    if missing:
        raise RuntimeError(
            "PaySalaryLoan config missing. Set in .env: " + ", ".join(missing)
        )


def resolve_lender_id():
    if PAYSALARY_LOAN_LENDER_ID:
        return int(PAYSALARY_LOAN_LENDER_ID)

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
                ("%paysalaryloan%", "%paysalaryloan%"),
            )
            row = cursor.fetchone()
            if not row:
                raise RuntimeError(
                    "Could not resolve PaySalaryLoan lender_id from mf_lenders. "
                    "Set PAYSALARY_LOAN_LENDER_ID in .env."
                )
            return int(row["id"])
    finally:
        conn.close()


def fetch_leads(lender_id, include_all=False):
    date_filter = "" if include_all else "AND lm.created >= NOW() - INTERVAL %s DAY"
    query = LEADS_QUERY_TEMPLATE.format(
        date_filter=date_filter,
        skip_placeholders=", ".join(["%s"] * len(SKIP_DISBURSE_STATUSES)),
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


def fetch_paysalaryloan_status(application_id):
    encoded_application_id = urllib.parse.quote(str(application_id).strip(), safe="")
    base_url = PAYSALARY_LOAN_BASE_URL.rstrip("/")
    url = f"{base_url}/leads/{encoded_application_id}/status"

    timestamp = str(int(time.time()))
    request_id = str(uuid.uuid4())
    raw_body = b""
    signature_payload = timestamp.encode("utf-8") + b"." + raw_body
    signature = hmac.new(
        str(PAYSALARY_LOAN_SECRET).encode("utf-8"),
        signature_payload,
        hashlib.sha256,
    ).hexdigest()

    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "MoneyFatafat-PSL/1.0",
            "X-Partner": str(PAYSALARY_LOAN_PARTNER).strip(),
            "X-API-Key": str(PAYSALARY_LOAN_API_KEY).strip(),
            "X-Access-Key": str(PAYSALARY_LOAN_ACCESS_KEY).strip(),
            "X-Timestamp": timestamp,
            "X-Request-Id": request_id,
            "X-Signature": signature,
        },
        method="GET",
    )

    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        error_body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"PaySalaryLoan API error {exc.code} for application_id={application_id}: {error_body}"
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


def map_lead_status(payload):
    status = normalize_value(payload.get("status"))
    if status:
        status = status.upper()
    if status not in LEAD_STATUSES:
        raise ValueError(f"Invalid PaySalaryLoan lead status: {status}")

    reason_code = normalize_value(payload.get("reason_code"))
    if reason_code:
        reason_code = reason_code.upper()

    disburse_status = status.lower()
    if status == "REJECTED":
        disburse_status = f"rejected: {reason_code}" if reason_code else "rejected"
    elif status == "NOT_DISBURSED":
        disburse_status = "not_disbursed"
    elif status == "NOT_QUALIFIED":
        disburse_status = "not_qualified"

    disburse_datetime = normalize_value(payload.get("updated_at"))
    if status == "DISBURSED":
        disburse_datetime = normalize_value(payload.get("updated_at"))
    return disburse_status, disburse_datetime


def map_disbursal_callback(payload):
    event = normalize_value(payload.get("event"))
    if event:
        event = event.upper()
    if event not in DISBURSAL_EVENTS:
        raise ValueError(f"Invalid PaySalaryLoan disbursal event: {event}")

    if event == "DISBURSED":
        return "disbursed", None, normalize_value(payload.get("disbursed_at"))

    reason = normalize_value(payload.get("clawback_reason"))
    if reason:
        reason = reason.upper()
    if reason not in CLAWBACK_REASON_CODES:
        raise ValueError(f"Invalid PaySalaryLoan clawback reason: {reason}")
    return f"clawback: {reason}", None, None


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


def process_paysalaryloan_statuses(include_all=False):
    require_config()
    lender_id = resolve_lender_id()
    leads = fetch_leads(lender_id, include_all=include_all)

    print(
    f"PaySalaryLoan status URL template: "
    f"{PAYSALARY_LOAN_BASE_URL.rstrip('/')}/leads/<lender_ref_id>/status"
)
    print(f"lender_id={lender_id}")
    window = "all time" if include_all else f"last {STALE_DAYS} days"
    print(f"Found {len(leads)} lead(s) ({window})")

    updated_count = 0
    logged_only_count = 0
    failed_count = 0

    for lead in leads:
        lead_id = lead["id"]
        application_id = normalize_value(lead["lender_ref_id"])
        print(f"Processing lead_id={lead_id}, application_id={application_id}")

        try:
            response_body = fetch_paysalaryloan_status(application_id)
            print("  Response (raw):")
            print(f"    {json.dumps(response_body, ensure_ascii=False, default=str)}")

            item = extract_status_payload(response_body) or {}
            disburse_status, disburse_datetime = map_lead_status(item)
            result = persist_poll(
                lead_id,
                response_json=response_body,
                disburse_status=disburse_status,
                disburse_datetime=disburse_datetime,
                user_id=lead.get("user_id"),
                application_id=lead.get("application_id"),
                lender_id=lead.get("lender_id") or lender_id,
                lender_ref_id=application_id,
                apply_to_lead_and_disbursals=True,
            )
            updated_count += 1
            print(
                f"  Persisted: disburse_status={disburse_status}, "
                f"disburse_datetime={disburse_datetime}, "
                f"status_log_id={result.get('status_log_id')}"
            )
        except Exception as exc:
            try:
                result = persist_poll(
                    lead_id,
                    response_json={"error": str(exc), "application_id": application_id},
                    user_id=lead.get("user_id"),
                    application_id=lead.get("application_id"),
                    lender_id=lead.get("lender_id") or lender_id,
                    lender_ref_id=application_id,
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
    parser = argparse.ArgumentParser(description="Sync PaySalaryLoan lead statuses")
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
        process_paysalaryloan_statuses(include_all=args.include_all)
    except Exception as exc:
        print(f"PaySalaryLoan status sync failed: {exc}", file=sys.stderr)
        sys.exit(1)
