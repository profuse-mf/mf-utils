"""Email users who were eligible for a lender on selected past days but not redirected.

Default target days (no args): D-1, D-2, D-3, D-5, D-7, D-10, D-15
  (today excluded; those exact calendar days only)

UTM (lender_type=2):
  A = application_bre_logs (ClickHouse) with empty criteria_missed,
      created on the target dates
  B = mf_lender_rediections_stats (MySQL) for that lender

API (lender_type=1):
  A = lead_master (MySQL) with status=1, created on the target dates
  B = mf_lender_rediections_stats (MySQL) for that lender

For Ram Fincorp lender_ids (1, 7), also exclude users who already have
mf_disbursals.d_status in (Success, DISBURSED) — case-insensitive — for
either lender_id 1 or 7.

Target apps = A - B (- disbursed users for 1/7).
Personalized Pepipost email — at most one email per user. If a user is
eligible for multiple lenders/apps, prefer LENDER_PRIORITY (P1→P6);
lenders not on that list fall back to lowest lender_id. For the chosen
lender, use the latest application_id for URL/amount.

Usage:
  python3 eligible_not_redirected_email.py          # D-1,2,3,5,7,10,15
  python3 eligible_not_redirected_email.py -n 7     # continuous last 7 past days
"""

import argparse
import json
import random
import re
import sys
import uuid
from collections import Counter
from datetime import date, timedelta

import clickhouse_connect
import pymysql
from pepipost.exceptions.api_exception import APIException
from pepipost.models.content import Content
from pepipost.models.email_struct import EmailStruct
from pepipost.models.mfrom import From
from pepipost.models.personalizations import Personalizations
from pepipost.models.send import Send
from pepipost.models.type_enum import TypeEnum
from pepipost.pepipost_client import PepipostClient

from config import (
    CLICKHOUSE_DATABASE,
    CLICKHOUSE_HOST,
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_PORT,
    CLICKHOUSE_USER,
    PEPIPOST_API_KEY,
    PEPIPOST_FROM_EMAIL,
    PEPIPOST_FROM_NAME,
    db_config,
)
from mf_user_crypto import sql_aes_decrypt

MYSQL_CONFIG = db_config()
LENDER_TYPE_API = 1
LENDER_TYPE_UTM = 2
FALLBACK_OFFER_URL = "https://moneyfatafat.com"
TRACKIER_PUB_ID = 218
EMAIL_REMARKETING_SOURCE = "email_remarketing"
OFFER_FACTOR_MIN = 0.55
OFFER_FACTOR_MAX = 0.85
OFFER_AMOUNT_MIN = 1500
OFFER_AMOUNT_MAX = 80000

# Default: exact past days relative to today (D-1 … D-15 subset).
DEFAULT_DAY_OFFSETS = (1, 2, 3, 5, 7, 10, 15)

# Ram Fincorp product lines — also exclude already-disbursed users via mf_disbursals.
DISBURSAL_EXCLUDE_LENDER_IDS = (1, 7)
DISBURSAL_EXCLUDE_STATUSES = ("success", "disbursed")

# Email lender priority when a user is eligible for multiple lenders (P1 highest).
# Only status=1 lenders are loaded; names match mf_lenders.lender_name loosely.
# Lenders not listed fall back to lowest lender_id.
LENDER_PRIORITY = (
    (14, ("rupeedhan",)),  # P1 Rupeedhan
    (None, ("toofan",)),  # P2 Toofan (id may vary; match by name)
    (12, ("creditsea",)),  # P3 CreditSea
    (16, ("b4salary",)),  # P4 B4Salary
    (18, ("actoloan",)),  # P5 Actoloan
    (20, ("fastrupees", "fastrupee")),  # P6 Fast Rupees
)


def _trackier_url(campaign_id):
    return (
        "https://profuse.gotrackier.com/click"
        f"?campaign_id={campaign_id}"
        f"&pub_id={TRACKIER_PUB_ID}"
    )


def append_email_remarketing_params(url, application_id):
    separator = "&" if "?" in url else "?"
    return (
        f"{url}{separator}source={EMAIL_REMARKETING_SOURCE}"
        f"&p1={application_id}"
    )


# lender_id → redirect URL (from moneyfatafat apply.tsx / partners.tsx)
LENDER_REDIRECT_URLS = {
    1: _trackier_url(211),  # Ram Fincorp
    2: _trackier_url(210),  # Poonawalla Fincorp
    3: _trackier_url(212),  # Emergency Paisa
    4: _trackier_url(200),  # Salary Top Up
    5: _trackier_url(134),  # Salary On Time
    6: _trackier_url(187),  # Surya Loan
    7: _trackier_url(211),  # Ram Fincorp (alt product)
    8: _trackier_url(210),  # Poonawalla Fincorp (alt product)
    9: _trackier_url(221),  # mPokket
    10: "https://www.mymoneybazaar.com",  # My Money Bazaar
    11: _trackier_url(227),  # CASHe
    12: _trackier_url(235),  # CreditSea
    13: _trackier_url(234),  # PayMe
    14: _trackier_url(236),  # Rupeedhan
}


def resolve_offer_url(lender_id, application_id, lender_name=None):
    """Per-lender CTA URL with email remarketing tracking params."""
    url = LENDER_REDIRECT_URLS.get(int(lender_id)) if lender_id is not None else None
    if not url:
        url = FALLBACK_OFFER_URL
    return append_email_remarketing_params(url, application_id)

EMAIL_SUBJECT_TEMPLATE = "{name}, your ₹{amount} pre-qualified offer from {lendername} expires in 2 days. Claim it now."

EMAIL_BODY_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Your Pre-Qualified Loan Offer</title>
</head>

<body style="margin: 0; padding: 0; background-color: #f4f6f8; font-family: Arial, Helvetica, sans-serif; color: #222222;">

    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="background-color: #f4f6f8;">
        <tr>
            <td align="center" style="padding: 30px 15px;">

                <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0"
                       style="max-width: 600px; background-color: #ffffff; border-radius: 12px; overflow: hidden;">

                    <tr>
                        <td align="center" style="background-color: #0b57d0; padding: 24px;">
                            <h1 style="margin: 0; color: #ffffff; font-size: 26px; line-height: 34px;">
                                MoneyFatafat
                            </h1>
                        </td>
                    </tr>

                    <tr>
                        <td style="padding: 32px 30px;">

                            <p style="margin: 0 0 18px; font-size: 16px; line-height: 26px;">
                                Hey {name},
                            </p>

                            <p style="margin: 0 0 22px; font-size: 16px; line-height: 26px;">
                                Good news! You have a pre-qualified loan offer specially curated for you.
                            </p>

                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0"
                                   style="margin-bottom: 24px; background-color: #f1f6ff; border: 1px solid #d6e5ff; border-radius: 10px;">
                                <tr>
                                    <td align="center" style="padding: 24px 20px;">

                                        <p style="margin: 0 0 8px; color: #555555; font-size: 14px;">
                                            Pre-Qualified Loan Offer
                                        </p>

                                        <p style="margin: 0 0 12px; color: #0b57d0; font-size: 32px; font-weight: bold;">
                                            ₹{xxxx}/-
                                        </p>

                                        <p style="margin: 0; color: #333333; font-size: 15px; line-height: 23px;">
                                            Offered by <strong>{lendername}</strong>
                                        </p>

                                    </td>
                                </tr>
                            </table>

                            <p style="margin: 0 0 22px; font-size: 16px; line-height: 26px;">
                                This offer is valid only until <strong>{date}</strong>. Complete your application journey before the offer expires.
                            </p>

                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0">
                                <tr>
                                    <td align="center" style="padding: 4px 0 26px;">
                                        <a href="{url}"
                                           style="display: inline-block; background-color: #0b57d0; color: #ffffff;
                                                  text-decoration: none; font-size: 16px; font-weight: bold;
                                                  padding: 14px 30px; border-radius: 8px;">
                                            Complete Your Application
                                        </a>
                                    </td>
                                </tr>
                            </table>

                            <p style="margin: 0 0 22px; color: #555555; font-size: 14px; line-height: 22px; text-align: center;">
                                The process is quick, simple, and completely digital.
                            </p>

                            <p style="margin: 0; font-size: 16px; line-height: 25px;">
                                Warm regards,<br>
                                <strong>Team MoneyFatafat</strong>
                            </p>

                        </td>
                    </tr>

                    <tr>
                        <td align="center" style="background-color: #f8f9fa; padding: 20px 25px; border-top: 1px solid #eeeeee;">
                            <p style="margin: 0; color: #777777; font-size: 12px; line-height: 19px;">
                                The loan amount, interest rate, tenure, and final approval are subject to the lender's eligibility criteria and verification process.
                            </p>
                        </td>
                    </tr>

                </table>

            </td>
        </tr>
    </table>

</body>
</html>
""".strip()

# Set to False to only print recipients without sending
SEND_EMAILS = True
CAMPAIGN_CHANNEL = "Email"
CAMPAIGN_TEMPLATE = "TEMPL-1"
CAMPAIGN_NAME = "D-1 Remarketing"

# Correlation id sent as personalizations.token_to (v5 name for X-APIHEADER).
# Format (hyphen-separated): mf-{user_id}-{application_id}-{lender_id}-{send_uuid12}
# Echoed back on Events Pull as xapiheader → join to mf_email_sends.
XAPIHEADER_PREFIX = "mf"

ENSURE_EMAIL_SENDS_SQL = """
CREATE TABLE IF NOT EXISTS mf_email_sends (
    id BIGINT NOT NULL AUTO_INCREMENT,
    channel VARCHAR(32) NOT NULL,
    campaign_name VARCHAR(128) DEFAULT NULL,
    campaign_id BIGINT DEFAULT NULL,
    user_id BIGINT DEFAULT NULL,
    application_id BIGINT DEFAULT NULL,
    lender_id INT DEFAULT NULL,
    email VARCHAR(255) NOT NULL,
    xapiheader VARCHAR(255) NOT NULL,
    message_id VARCHAR(100) DEFAULT NULL,
    status VARCHAR(32) NOT NULL,
    error_text TEXT,
    created DATETIME NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_email_sends_xapiheader (xapiheader),
    KEY idx_email_sends_email (email),
    KEY idx_email_sends_user (user_id),
    KEY idx_email_sends_campaign (campaign_id),
    KEY idx_email_sends_created (created)
)
"""


def get_clickhouse_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DATABASE,
    )


def fetch_lenders(mysql_conn):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT id, lender_name, product_offering, lender_type
            FROM mf_lenders
            WHERE status = 1
            ORDER BY id
            """
        )
        return cursor.fetchall()


def format_lender_display_name(lender_name, product_offering):
    name = (lender_name or "Unknown").strip() or "Unknown"
    offering = (product_offering or "").strip()
    if offering:
        return f"{name} - {offering}"
    return name


def format_user_name(name):
    if not name or not str(name).strip():
        return "User"
    return " ".join(word.capitalize() for word in str(name).strip().split())


def format_offer_amount(loan_amount):
    try:
        base = float(loan_amount)
    except (TypeError, ValueError):
        base = 0.0
    if base <= 0:
        base = 50000.0
    amount = int(round(base * random.uniform(OFFER_FACTOR_MIN, OFFER_FACTOR_MAX)))
    amount = max(OFFER_AMOUNT_MIN, min(OFFER_AMOUNT_MAX, amount))
    amount = int(round(amount / 1000) * 1000)
    amount = max(OFFER_AMOUNT_MIN, min(OFFER_AMOUNT_MAX, amount))
    return f"{amount:,}"


def format_offer_expiry_date():
    return (date.today() + timedelta(days=7)).strftime("%d %b %Y")


def fetch_utm_eligible_application_ids(ch_client, lender_id, target_dates):
    if not target_dates:
        return set()
    date_literals = ", ".join(f"toDate('{d.isoformat()}')" for d in target_dates)
    query = f"""
        SELECT DISTINCT application_id
        FROM application_bre_logs
        WHERE lender_id = {{lender_id:UInt64}}
          AND toDate(created) IN ({date_literals})
          AND replaceRegexpAll(trimBoth(ifNull(criteria_missed, '')), '\\s', '')
              IN ('{{}}', '[]', '')
    """
    result = ch_client.query(
        query,
        parameters={"lender_id": int(lender_id)},
    )
    return {int(row[0]) for row in result.result_rows if row[0] is not None}


def fetch_api_eligible_application_ids(mysql_conn, lender_id, target_dates):
    if not target_dates:
        return set()
    placeholders = ", ".join(["%s"] * len(target_dates))
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT DISTINCT application_id
            FROM lead_master
            WHERE lender_id = %s
              AND status = 1
              AND application_id IS NOT NULL
              AND application_id != 0
              AND DATE(created) IN ({placeholders})
            """,
            (lender_id, *target_dates),
        )
        return {int(row["application_id"]) for row in cursor.fetchall()}


def fetch_redirected_application_ids(mysql_conn, lender_id):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT DISTINCT application_id
            FROM mf_lender_rediections_stats
            WHERE lender_id = %s
              AND application_id IS NOT NULL
              AND application_id != 0
            """,
            (lender_id,),
        )
        return {int(row["application_id"]) for row in cursor.fetchall()}


def fetch_disbursed_user_ids(mysql_conn, lender_ids):
    """Users with Success/DISBURSED in mf_disbursals for the given lender_ids."""
    if not lender_ids:
        return set()
    lender_placeholders = ", ".join(["%s"] * len(lender_ids))
    status_placeholders = ", ".join(["%s"] * len(DISBURSAL_EXCLUDE_STATUSES))
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT DISTINCT user_id
            FROM mf_disbursals
            WHERE lender_id IN ({lender_placeholders})
              AND user_id IS NOT NULL
              AND user_id != 0
              AND LOWER(TRIM(IFNULL(d_status, ''))) IN ({status_placeholders})
            """,
            (*lender_ids, *DISBURSAL_EXCLUDE_STATUSES),
        )
        return {int(row["user_id"]) for row in cursor.fetchall()}


def fetch_disbursed_application_ids(mysql_conn, lender_ids):
    """Applications with Success/DISBURSED in mf_disbursals for the given lender_ids."""
    if not lender_ids:
        return set()
    lender_placeholders = ", ".join(["%s"] * len(lender_ids))
    status_placeholders = ", ".join(["%s"] * len(DISBURSAL_EXCLUDE_STATUSES))
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT DISTINCT application_id
            FROM mf_disbursals
            WHERE lender_id IN ({lender_placeholders})
              AND application_id IS NOT NULL
              AND application_id != 0
              AND LOWER(TRIM(IFNULL(d_status, ''))) IN ({status_placeholders})
            """,
            (*lender_ids, *DISBURSAL_EXCLUDE_STATUSES),
        )
        return {int(row["application_id"]) for row in cursor.fetchall()}


def fetch_application_user_details(mysql_conn, application_ids):
    if not application_ids:
        return {}

    placeholders = ", ".join(["%s"] * len(application_ids))
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                am.id AS application_id,
                am.userid AS user_id,
                am.loan_amount,
                {email_col},
                u.name
            FROM application_master AS am
            JOIN mf_users AS u ON u.id = am.userid
            WHERE am.id IN ({placeholders})
            """.format(
                email_col=sql_aes_decrypt("u.email", "email"),
                placeholders=placeholders,
            ),
            tuple(application_ids),
        )
        return {int(row["application_id"]): row for row in cursor.fetchall()}


def build_personalized_subject(name, lendername, offer_amount):
    first_name = (name or "User").strip().split()[0]
    return EMAIL_SUBJECT_TEMPLATE.format(
        name=first_name,
        lendername=lendername,
        amount=offer_amount,
    )


def build_personalized_html(lendername, name, offer_amount, expiry_date, url):
    return EMAIL_BODY_TEMPLATE.format(
        lendername=lendername,
        name=name,
        xxxx=offer_amount,
        date=expiry_date,
        url=url,
    )


def build_xapiheader(user_id, application_id, lender_id, send_uuid=None):
    """Build Netcore X-APIHEADER for submit ↔ events correlation.

    Example: mf-12345-67890-14-a1b2c3d4e5f6
    Hyphens are header-safer than pipes; join uses the full string (indexed).
    """
    token = (send_uuid or uuid.uuid4().hex)[:12]
    return (
        f"{XAPIHEADER_PREFIX}-"
        f"{int(user_id)}-"
        f"{int(application_id)}-"
        f"{int(lender_id)}-"
        f"{token}"
    )


def ensure_email_sends_table(mysql_conn):
    with mysql_conn.cursor() as cursor:
        cursor.execute(ENSURE_EMAIL_SENDS_SQL)
    mysql_conn.commit()


def extract_message_id(result):
    """Best-effort parse of Pepipost/Netcore submit response message_id."""
    if result is None:
        return None
    if isinstance(result, dict):
        data = result.get("data") if isinstance(result.get("data"), dict) else {}
        for key in ("message_id", "messageId", "msgid", "msg_id"):
            value = result.get(key) or data.get(key)
            if value:
                return str(value).strip()[:100]
        return None
    text = str(result)
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError, json.JSONDecodeError):
        return None
    return extract_message_id(parsed)


def insert_email_send(
    mysql_conn,
    *,
    email,
    xapiheader,
    user_id=None,
    application_id=None,
    lender_id=None,
    campaign_id=None,
    message_id=None,
    status="submitted",
    error_text=None,
):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO mf_email_sends
                (channel, campaign_name, campaign_id, user_id, application_id,
                 lender_id, email, xapiheader, message_id, status, error_text, created)
            VALUES
                (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            """,
            (
                CAMPAIGN_CHANNEL,
                CAMPAIGN_NAME,
                campaign_id,
                user_id,
                application_id,
                lender_id,
                email,
                xapiheader,
                message_id,
                status,
                (str(error_text)[:2000] if error_text else None),
            ),
        )
        send_id = cursor.lastrowid
    mysql_conn.commit()
    return send_id


def build_send_request(to_email, subject, html_body, xapiheader=None):
    body = Send()
    body.mfrom = From()
    body.mfrom.email = PEPIPOST_FROM_EMAIL
    body.mfrom.name = PEPIPOST_FROM_NAME
    body.subject = subject

    body.content = [Content()]
    body.content[0].mtype = TypeEnum.HTML
    body.content[0].value = html_body

    personalization = Personalizations()
    recipient = EmailStruct()
    recipient.email = to_email
    recipient.name = to_email.split("@")[0]
    personalization.to = [recipient]
    if xapiheader:
        # v5+ API: X-APIHEADER is personalizations.token_to (not headers).
        # Events Pull / webhooks echo it as xapiheader / X-APIHEADER.
        personalization.token_to = xapiheader

    body.personalizations = [personalization]
    body.tags = ["MoneyFatafat", "EligibleNotRedirected"]
    return body


def send_email_via_pepipost(to_email, subject, html_body, xapiheader=None):
    if not PEPIPOST_API_KEY:
        raise RuntimeError("PEPIPOST_API_KEY is not configured in .env")

    client = PepipostClient(PEPIPOST_API_KEY)
    mail_send_controller = client.mail_send
    body = build_send_request(to_email, subject, html_body, xapiheader=xapiheader)
    return mail_send_controller.create_generatethemailsendrequest(body)


def collect_eligible_not_redirected(mysql_conn, ch_client, target_dates):
    """Return list of {lender_id, lender_name, application_id} for A - B."""
    lenders = fetch_lenders(mysql_conn)
    targets = []

    disbursed_user_ids = fetch_disbursed_user_ids(
        mysql_conn, DISBURSAL_EXCLUDE_LENDER_IDS
    )
    disbursed_application_ids = fetch_disbursed_application_ids(
        mysql_conn, DISBURSAL_EXCLUDE_LENDER_IDS
    )
    print(
        f"mf_disbursals Success/DISBURSED for lenders "
        f"{list(DISBURSAL_EXCLUDE_LENDER_IDS)}: "
        f"users={len(disbursed_user_ids)}, "
        f"applications={len(disbursed_application_ids)}"
    )

    print(f"Loaded {len(lenders)} lender(s)")
    print(
        "Target dates: "
        + ", ".join(d.isoformat() for d in target_dates)
    )
    print()

    for lender in lenders:
        lender_id = lender["id"]
        lender_name = (lender.get("lender_name") or "Unknown").strip() or "Unknown"
        lender_label = format_lender_display_name(
            lender.get("lender_name"),
            lender.get("product_offering"),
        )
        lender_type = int(lender["lender_type"] or 0)

        if lender_type == LENDER_TYPE_UTM:
            eligible_ids = fetch_utm_eligible_application_ids(
                ch_client, lender_id, target_dates
            )
        elif lender_type == LENDER_TYPE_API:
            eligible_ids = fetch_api_eligible_application_ids(
                mysql_conn, lender_id, target_dates
            )
        else:
            print(
                f"Skipping lender_id={lender_id} ({lender_label}): "
                f"unknown lender_type={lender_type}"
            )
            continue

        redirected_ids = fetch_redirected_application_ids(mysql_conn, lender_id)
        not_redirected_ids = eligible_ids - redirected_ids

        excluded_disbursed_count = 0
        if int(lender_id) in DISBURSAL_EXCLUDE_LENDER_IDS:
            before = len(not_redirected_ids)
            not_redirected_ids -= disbursed_application_ids
            excluded_disbursed_count = before - len(not_redirected_ids)

        print(
            f"lender_id={lender_id} ({lender_label}): "
            f"eligible={len(eligible_ids)}, "
            f"redirected={len(eligible_ids & redirected_ids)}, "
            f"excluded_disbursed={excluded_disbursed_count}, "
            f"eligible_not_redirected={len(not_redirected_ids)}"
        )

        for application_id in sorted(not_redirected_ids):
            targets.append(
                {
                    "lender_id": lender_id,
                    "lender_name": lender_name,
                    "application_id": application_id,
                }
            )

    return targets, disbursed_user_ids


def normalize_lender_key(lender_name):
    return re.sub(r"[^a-z0-9]", "", (lender_name or "").lower())


def lender_priority_rank(lender_id, lender_name):
    """Lower rank = higher priority. Unlisted lenders sort after P1–P6 by lender_id."""
    key = normalize_lender_key(lender_name)
    for index, (priority_id, names) in enumerate(LENDER_PRIORITY):
        if priority_id is not None and int(lender_id) == int(priority_id):
            return index
        if any(name in key for name in names):
            return index
    return len(LENDER_PRIORITY) + int(lender_id)


def lender_choice_sort_key(lender_id, lender_name, application_id):
    """Prefer higher priority, then lower lender_id, then newer application."""
    return (
        lender_priority_rank(lender_id, lender_name),
        int(lender_id),
        -int(application_id),
    )


def build_send_jobs(targets, details_by_app, disbursed_user_ids=None):
    """Build at most one email job per user_id.

    Multi-lender users: LENDER_PRIORITY (P1→P6) first; others by lowest
    lender_id. Same lender: latest application_id for amount + Trackier p1.
    """
    jobs = []
    skipped_no_email = 0
    skipped_missing_app = 0
    skipped_disbursed_user = 0
    skipped_duplicate_user = 0
    expiry_date = format_offer_expiry_date()
    disbursed_user_ids = disbursed_user_ids or set()

    best_by_user = {}
    for target in targets:
        application_id = target["application_id"]
        detail = details_by_app.get(application_id)
        if not detail:
            skipped_missing_app += 1
            continue

        user_id = detail.get("user_id")
        if user_id is None:
            skipped_missing_app += 1
            continue
        user_id = int(user_id)
        lender_id = int(target["lender_id"])
        lender_name = target.get("lender_name")

        if (
            lender_id in DISBURSAL_EXCLUDE_LENDER_IDS
            and user_id in disbursed_user_ids
        ):
            skipped_disbursed_user += 1
            continue

        email = (detail.get("email") or "").strip()
        if not email:
            skipped_no_email += 1
            continue

        new_key = lender_choice_sort_key(lender_id, lender_name, application_id)
        existing = best_by_user.get(user_id)
        if existing is not None:
            skipped_duplicate_user += 1
            existing_key = lender_choice_sort_key(
                int(existing["target"]["lender_id"]),
                existing["target"].get("lender_name"),
                existing["application_id"],
            )
            if new_key >= existing_key:
                continue

        best_by_user[user_id] = {
            "target": target,
            "detail": detail,
            "application_id": application_id,
            "user_id": user_id,
            "email": email,
        }

    for item in best_by_user.values():
        target = item["target"]
        detail = item["detail"]
        application_id = item["application_id"]
        lendername = target["lender_name"]
        name = format_user_name(detail.get("name"))
        offer_amount = format_offer_amount(detail.get("loan_amount"))
        offer_url = resolve_offer_url(
            target["lender_id"], application_id, lendername
        )
        subject = build_personalized_subject(name, lendername, offer_amount)
        html_body = build_personalized_html(
            lendername=lendername,
            name=name,
            offer_amount=offer_amount,
            expiry_date=expiry_date,
            url=offer_url,
        )

        jobs.append(
            {
                "email": item["email"],
                "user_id": item["user_id"],
                "application_id": application_id,
                "lender_id": target["lender_id"],
                "lender_name": lendername,
                "name": name,
                "offer_amount": offer_amount,
                "offer_url": offer_url,
                "subject": subject,
                "html_body": html_body,
            }
        )

    jobs.sort(key=lambda job: int(job["user_id"]))
    return (
        jobs,
        skipped_no_email,
        skipped_missing_app,
        skipped_disbursed_user,
        skipped_duplicate_user,
    )


def build_lender_stats(sent_jobs):
    counts = Counter(
        (job.get("lender_name") or "Unknown").strip() or "Unknown"
        for job in sent_jobs
    )
    return dict(sorted(counts.items(), key=lambda item: item[0].lower()))


def insert_campaign_record(mysql_conn, submitted_count, stats):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO mf_campaigns
                (channel, submitted_count, stats, created, template, campaign_name)
            VALUES
                (%s, %s, CAST(%s AS JSON), NOW(), %s, %s)
            """,
            (
                CAMPAIGN_CHANNEL,
                int(submitted_count),
                json.dumps(stats, ensure_ascii=False),
                CAMPAIGN_TEMPLATE,
                CAMPAIGN_NAME,
            ),
        )
        campaign_id = cursor.lastrowid
    mysql_conn.commit()
    return campaign_id


def format_pepipost_response(result):
    """Print Pepipost response body as-is (JSON when possible)."""
    if result is None:
        return "null"
    if isinstance(result, (dict, list)):
        return json.dumps(result, ensure_ascii=False, default=str)
    text = str(result)
    try:
        return json.dumps(json.loads(text), ensure_ascii=False, default=str)
    except (TypeError, ValueError, json.JSONDecodeError):
        return text


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Email users eligible for a lender on selected past days "
            "but not redirected"
        )
    )
    parser.add_argument(
        "-n",
        "--days",
        type=int,
        default=None,
        metavar="N",
        help=(
            "Optional continuous lookback of last N past days "
            f"(default: exact offsets {list(DEFAULT_DAY_OFFSETS)})"
        ),
    )
    parser.add_argument(
        "--user-id",
        type=int,
        default=None,
        metavar="ID",
        help="Send only to this mf_users.id (after eligibility filters)",
    )
    args = parser.parse_args(argv)
    if args.days is not None and args.days < 1:
        parser.error("-n/--days must be >= 1")
    if args.user_id is not None and args.user_id < 1:
        parser.error("--user-id must be >= 1")
    return args


def resolve_target_dates(days=None):
    """Return sorted target dates.

    Default: exact D-1, D-2, D-3, D-5, D-7, D-10, D-15.
    With -n N: continuous [today-N … today-1].
    """
    today = date.today()
    if days is None:
        return sorted(today - timedelta(days=offset) for offset in DEFAULT_DAY_OFFSETS)
    return sorted(today - timedelta(days=offset) for offset in range(1, days + 1))


def process_eligible_not_redirected_emails(argv=None):
    args = parse_args(argv)
    target_dates = resolve_target_dates(args.days)
    mysql_conn = pymysql.connect(**MYSQL_CONFIG)
    ch_client = get_clickhouse_client()

    try:
        targets, disbursed_user_ids = collect_eligible_not_redirected(
            mysql_conn, ch_client, target_dates
        )
        print()
        print(f"Total eligible-not-redirected lender/app pairs: {len(targets)}")

        app_ids = sorted({item["application_id"] for item in targets})
        details_by_app = fetch_application_user_details(mysql_conn, app_ids)
        (
            jobs,
            skipped_no_email,
            skipped_missing_app,
            skipped_disbursed_user,
            skipped_duplicate_user,
        ) = build_send_jobs(targets, details_by_app, disbursed_user_ids)
        print(
            f"Emails to send: {len(jobs)} "
            f"(skipped missing email={skipped_no_email}, "
            f"missing application/user={skipped_missing_app}, "
            f"disbursed users={skipped_disbursed_user}, "
            f"duplicate users={skipped_duplicate_user})"
        )

        if args.user_id is not None:
            before = len(jobs)
            jobs = [job for job in jobs if int(job["user_id"]) == args.user_id]
            print(
                f"Filtered to --user-id={args.user_id}: "
                f"{len(jobs)} of {before} job(s)"
            )

        if not jobs:
            print("No recipients found. Nothing to send.")
            return []

        ensure_email_sends_table(mysql_conn)

        if not SEND_EMAILS:
            print("SEND_EMAILS=False — listing recipients only:")
            for job in jobs:
                preview_header = build_xapiheader(
                    job["user_id"],
                    job["application_id"],
                    job["lender_id"],
                )
                print(
                    f"  would send → {job['email']} | "
                    f"lender={job['lender_name']} | "
                    f"user_id={job['user_id']} | "
                    f"name={job['name']} | "
                    f"offer=₹{job['offer_amount']} | "
                    f"url={job['offer_url']} | "
                    f"app={job['application_id']} | "
                    f"xapiheader={preview_header}"
                )
            return []

        # Campaign row first so send-log rows can reference campaign_id.
        campaign_id = insert_campaign_record(mysql_conn, 0, {})

        sent_jobs = []
        failed = 0
        for job in jobs:
            send_to = job["email"]
            xapiheader = build_xapiheader(
                job["user_id"],
                job["application_id"],
                job["lender_id"],
            )
            job["xapiheader"] = xapiheader
            print(
                f"Sending to {send_to} "
                f"(lender={job['lender_name']}, "
                f"user_id={job['user_id']}, "
                f"app={job['application_id']}, "
                f"offer=₹{job['offer_amount']}, "
                f"url={job['offer_url']}, "
                f"xapiheader={xapiheader})..."
            )
            try:
                result = send_email_via_pepipost(
                    send_to,
                    job["subject"],
                    job["html_body"],
                    xapiheader=xapiheader,
                )
                print("  Pepipost response (raw):")
                print(f"    {format_pepipost_response(result)}")
                message_id = extract_message_id(result)
                insert_email_send(
                    mysql_conn,
                    email=send_to,
                    xapiheader=xapiheader,
                    user_id=job["user_id"],
                    application_id=job["application_id"],
                    lender_id=job["lender_id"],
                    campaign_id=campaign_id,
                    message_id=message_id,
                    status="submitted",
                )
                job["message_id"] = message_id
                sent_jobs.append(job)
            except APIException as exc:
                failed += 1
                raw = getattr(exc, "response", None) or getattr(exc, "reason", None)
                print(
                    f"  Pepipost error for {send_to}: {exc}",
                    file=sys.stderr,
                )
                if raw is not None:
                    print("  Pepipost response (raw):", file=sys.stderr)
                    print(f"    {format_pepipost_response(raw)}", file=sys.stderr)
                try:
                    insert_email_send(
                        mysql_conn,
                        email=send_to,
                        xapiheader=xapiheader,
                        user_id=job["user_id"],
                        application_id=job["application_id"],
                        lender_id=job["lender_id"],
                        campaign_id=campaign_id,
                        status="failed",
                        error_text=str(exc),
                    )
                except Exception as log_exc:
                    print(
                        f"  Failed logging send for {send_to}: {log_exc}",
                        file=sys.stderr,
                    )

        stats = build_lender_stats(sent_jobs)
        with mysql_conn.cursor() as cursor:
            cursor.execute(
                """
                UPDATE mf_campaigns
                SET submitted_count = %s,
                    stats = CAST(%s AS JSON)
                WHERE id = %s
                """,
                (
                    len(sent_jobs),
                    json.dumps(stats, ensure_ascii=False),
                    campaign_id,
                ),
            )
        mysql_conn.commit()
        print()
        print(
            f"Done. Sent={len(sent_jobs)}, Failed={failed}, "
            f"mf_campaigns.id={campaign_id}, "
            f"mf_email_sends logged, stats={stats}"
        )
        return [job["email"] for job in sent_jobs]
    finally:
        mysql_conn.close()


if __name__ == "__main__":
    try:
        process_eligible_not_redirected_emails()
    except Exception as exc:
        print(
            f"Eligible-not-redirected email job failed: {exc}",
            file=sys.stderr,
        )
        sys.exit(1)
