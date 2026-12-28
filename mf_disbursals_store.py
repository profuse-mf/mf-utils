"""Shared mf_disbursals write path used by process_disbursals and lender status APIs.

Columns: user_id, application_id, lender_id, d_status, d_amount, d_date
Dedupe: one row per (application_id, lender_id) — UPDATE if exists, else INSERT
Gate: every status is written (no disbursed-only filter).

Also records lender status history/current via mf_lender_status_log.
"""

from __future__ import annotations

from datetime import date, datetime

from mf_lender_status_log import record_lender_status

from loan_status_notifier import notify_status_change

# Used by process_disbursals reporting / "actual disbursals" sections only.
# mf_disbursals writes are NOT gated on this set.
DISBURSED_STATUSES = frozenset(
    {
        "disbursed",
        "approved process",
    }
)

# Statuses that trigger Meta CAPI Purchase (Success disbursal).
CAPI_SUCCESS_STATUSES = frozenset({"success", "disbursed"})


def is_capi_success_status(status):
    return str(status or "").strip().lower() in CAPI_SUCCESS_STATUSES


def normalize_amount(value):
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none", "null", "na"}:
        return None
    text = text.replace(",", "")
    return text[:15]


def normalize_disbursal_date(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none", "null", "na"}:
        return None
    for fmt in ("%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%m-%y", "%d/%m/%y"):
        try:
            return datetime.strptime(text[:10], fmt).date()
        except ValueError:
            continue
    return None


def is_disbursed_status(status):
    return str(status or "").strip().lower() in DISBURSED_STATUSES

def upsert_mf_disbursal(cursor, user_id, application_id, lender_id, d_status, d_amount, d_date):
    """Insert or update mf_disbursals keyed by (application_id, lender_id)."""
    cursor.execute(
        """
        SELECT id, user_id, d_status
        FROM mf_disbursals
        WHERE application_id = %s
          AND lender_id = %s
        LIMIT 1
        """,  # NEW: also reads user_id and d_status
        (application_id, lender_id),
    )
    existing = cursor.fetchone()
    if existing:
        cursor.execute(
            """
            UPDATE mf_disbursals
            SET user_id = COALESCE(%s, user_id),
                d_status = COALESCE(%s, d_status),
                d_amount = COALESCE(%s, d_amount),
                d_date = COALESCE(%s, d_date)
            WHERE id = %s
            """,
            (user_id, d_status, d_amount, d_date, existing["id"]),
        )
        notify_status_change(  # NEW
            cursor, existing["id"], user_id or existing["user_id"],
            application_id, lender_id, existing["d_status"], d_status,
        )
        return "updated"
    cursor.execute(
        """
        INSERT INTO mf_disbursals
            (user_id, application_id, lender_id, d_status, d_amount, d_date)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (user_id, application_id, lender_id, d_status, d_amount, d_date),
    )
    notify_status_change(  # NEW
        cursor, cursor.lastrowid, user_id, application_id, lender_id, None, d_status,
    )
    return "inserted"


def write_disbursal_if_qualified(
    cursor,
    *,
    user_id,
    application_id,
    lender_id,
    d_status,
    d_amount=None,
    d_date=None,
):
    """Upsert mf_disbursals for any status (no disbursed-only filter).

    Returns 'inserted' | 'updated' | None (skipped when keys missing).
    """
    if application_id is None or lender_id is None:
        return None
    return upsert_mf_disbursal(
        cursor,
        user_id=user_id,
        application_id=int(application_id),
        lender_id=int(lender_id),
        d_status=d_status,
        d_amount=normalize_amount(d_amount),
        d_date=normalize_disbursal_date(d_date),
    )


def _fetch_lead_keys(cursor, lead_id):
    cursor.execute(
        """
        SELECT user_id, application_id, lender_id
        FROM lead_master
        WHERE id = %s
        LIMIT 1
        """,
        (lead_id,),
    )
    return cursor.fetchone() or {}


def persist_lender_status_poll(
    conn,
    *,
    lead_id,
    response_json,
    disburse_status=None,
    disburse_amount=None,
    disburse_datetime=None,
    user_id=None,
    application_id=None,
    lender_id=None,
    lender_ref_id=None,
    apply_to_lead_and_disbursals=True,
    # Ignored — accepted so older call sites keep working.
    pending_step=None,
    status_detail=None,
):
    """Persist one status-API poll for a lead.

    Rules (hard):
    - Always write mf_lender_status_logs / mf_lender_status_current for any
      response_json (valid or invalid).
    - When apply_to_lead_and_disbursals=True (valid response for this lead),
      also update lead_master and upsert mf_disbursals for ANY status value.
    """
    with conn.cursor() as cursor:
        if user_id is None or application_id is None or lender_id is None:
            keys = _fetch_lead_keys(cursor, lead_id)
            if user_id is None:
                user_id = keys.get("user_id")
            if application_id is None:
                application_id = keys.get("application_id")
            if lender_id is None:
                lender_id = keys.get("lender_id")

        disbursal_action = None
        if apply_to_lead_and_disbursals:
            if lender_ref_id:
                cursor.execute(
                    """
                    UPDATE lead_master
                    SET disburse_status = %s,
                        disburse_amount = %s,
                        disburse_datetime = %s,
                        lender_ref_id = COALESCE(NULLIF(TRIM(lender_ref_id), ''), %s),
                        disbursal_status_check = NOW()
                    WHERE id = %s
                    """,
                    (
                        disburse_status,
                        disburse_amount,
                        disburse_datetime,
                        lender_ref_id,
                        lead_id,
                    ),
                )
            else:
                cursor.execute(
                    """
                    UPDATE lead_master
                    SET disburse_status = %s,
                        disburse_amount = %s,
                        disburse_datetime = %s,
                        disbursal_status_check = NOW()
                    WHERE id = %s
                    """,
                    (disburse_status, disburse_amount, disburse_datetime, lead_id),
                )

            disbursal_action = write_disbursal_if_qualified(
                cursor,
                user_id=user_id,
                application_id=application_id,
                lender_id=lender_id,
                d_status=disburse_status,
                d_amount=disburse_amount,
                d_date=disburse_datetime,
            )
        else:
            # Still stamp last check time so ops can see the poll happened.
            cursor.execute(
                """
                UPDATE lead_master
                SET disbursal_status_check = NOW()
                WHERE id = %s
                """,
                (lead_id,),
            )

        # Always log — valid or invalid response.
        status_log = record_lender_status(
            cursor,
            lead_id=lead_id,
            application_id=application_id,
            user_id=user_id,
            lender_id=lender_id,
            lender_ref_id=lender_ref_id,
            status=disburse_status,
            response_json=response_json,
        )

    conn.commit()

    capi_result = None
    if apply_to_lead_and_disbursals and is_capi_success_status(disburse_status):
        try:
            from meta_capi import notify_success_disbursal

            capi_result = notify_success_disbursal(
                user_id=user_id,
                application_id=application_id,
                lender_id=lender_id,
                d_status=disburse_status,
                d_amount=disburse_amount,
            )
        except Exception as exc:
            # Never fail the status write because of CAPI.
            capi_result = {"ok": False, "error": str(exc)}

    return {
        "user_id": user_id,
        "application_id": application_id,
        "lender_id": lender_id,
        "disbursal": disbursal_action,
        "status_log_id": status_log.get("log_id"),
        "applied": apply_to_lead_and_disbursals,
        "capi": capi_result,
    }


def apply_status_update(
    conn,
    *,
    lead_id,
    disburse_status,
    disburse_amount=None,
    disburse_datetime=None,
    user_id=None,
    application_id=None,
    lender_id=None,
    lender_ref_id=None,
    response_json=None,
    # Ignored — accepted so older call sites that pass pending_step/etc. keep working.
    pending_step=None,
    status_detail=None,
):
    """Update lead_master, upsert mf_disbursals, and log raw status response_json.
    """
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
        apply_to_lead_and_disbursals=True,
        pending_step=pending_step,
        status_detail=status_detail,
    )
