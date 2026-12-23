"""WhatsApp remarketing for users inactive for 60+ days.

Audience:
  Users who have at least one application in application_master, but none
  created in the last 60 days.

For each such user:
  1. Run BRE against mf_lenders with status=1 using mf_lender_rules
     (same evaluateRule logic as mf-api apply loan). CAMPAIGN_OPTION sets
     which lenders are used.
  2. Keep only eligible lenders; order them with campaign_lender_priority:
     priority and newly created lenders first in random order, then the
     other lenders in random order (fixed per user per day).
  3. Need at least 2 eligible lenders — otherwise skip the user.
  4. Send WA template with placeholders [name, lender1, lender2].

CAMPAIGN_OPTION:
  "A" = all active lenders, at most DAILY_LIMIT messages a day, and nobody
        messaged by this campaign in the last REPEAT_GAP_DAYS days.
        Each send is saved in the mf_wa_sends table (created on first send).
  "B" = only the 8 lenders in WA_TARGET_LENDER_*, no daily limit, no skipping.

WA template 1181630751135733 :
  placeholders = [Name, LenderName1, LenderName2]
  button.url = fixed Trackier campaign with source=WA_60_days

WhatsApp failover activates after 50 matching HTTP 422 / code 1353 errors.
Configure INACTIVE_60_DAYS_WA_FAILOVER_TEMPLATE_ID and
INACTIVE_60_DAYS_WA_FAILOVER_API_KEY (or WA_FAILOVER_API_KEY).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections import defaultdict

import pymysql

from campaign_lender_priority import IS_NEW_SQL, order_lender_ids
from config import db_config
from mf_user_crypto import sql_aes_decrypt
from wa_failover import (
    WA_FAILOVER_THRESHOLD,
    WhatsAppAPIError,
    WhatsAppFailoverConfigurationError,
    ensure_wa_failover_state,
    send_whatsapp_with_failover,
)

MYSQL_CONFIG = db_config()

# REPLACE these 3 lines with the same 3 lines from your current server file.
WA_API_URL = "https://utilsapi.smsmsg.in/waba/sendmessage"
WA_API_KEY = "e6eb44d10c5bea3233cf88e6dfa2b234"
WA_TEMPLATE_ID = "1181630751135733"
WA_FAILOVER_STATE_KEY = "inactive_60_days_wa"
WA_PRIMARY_ACCOUNT = {
    "api_url": WA_API_URL,
    "api_key": WA_API_KEY,
    "template_id": WA_TEMPLATE_ID,
}
WA_FAILOVER_ACCOUNT = {
    "api_url": os.getenv("WA_FAILOVER_API_URL") or WA_API_URL,
    "api_key": (
        os.getenv("INACTIVE_60_DAYS_WA_FAILOVER_API_KEY")
        or os.getenv("WA_FAILOVER_API_KEY")
    ),
    "template_id": os.getenv("INACTIVE_60_DAYS_WA_FAILOVER_TEMPLATE_ID"),
}
SEND_MESSAGES = True
CAMPAIGN_CHANNEL = "WA"
CAMPAIGN_NAME = "60 Days Inactive"

INACTIVE_DAYS = 60

# "A" = all lenders + daily limit + skip recently messaged. "B" = 8 lenders only.
CAMPAIGN_OPTION = "A"
DAILY_LIMIT = 8000  # option A only
REPEAT_GAP_DAYS = 30  # option A only
if CAMPAIGN_OPTION not in ("A", "B"):
    raise ValueError('CAMPAIGN_OPTION must be "A" or "B"')

# Option B only targets these lenders (status=1 still required).
# IDs from mf_lenders / sync_trackier_clicks; names are fallback match keys.
WA_TARGET_LENDER_IDS = frozenset({4, 12, 14, 15, 16, 18, 21, 23})
WA_TARGET_LENDER_NAME_KEYS = (
    "toofan",  # Toofanloan
    "actoloan",
    "salarybrother",
    "salarytopup",
    "rupeedhan",
    "creditsea",
    "b4salary",  # B4Salary / B$Salary
    "paytrust",
)
OFFER_URL = (
    "https://profuse.gotrackier.com/click"
    "?campaign_id=231&pub_id=304&source=WA_60_days&utm_channel=WA&p2=60_days"
)

INACTIVE_USERS_QUERY = f"""
SELECT
    u.id AS user_id,
    u.name,
    TIMESTAMPDIFF(YEAR, u.dob, CURDATE()) AS age,
    u.monthly_income,
    u.employment_type,
    u.salary_mode,
    u.res_pincode,
    u.total_exp,
    u.current_exp,
    u.emp_name,
    {sql_aes_decrypt("u.mobile", "mobile")},
    last_app.id AS application_id,
    last_app.loan_amount,
    last_app.loan_tenure,
    last_app.created AS last_application_created
FROM (
    SELECT
        userid,
        MAX(id) AS last_app_id,
        MAX(created) AS last_created
    FROM application_master
    WHERE userid IS NOT NULL
      AND userid != 0
    GROUP BY userid
    HAVING MAX(created) < NOW() - INTERVAL %s DAY
) AS inactive
JOIN mf_users AS u ON u.id = inactive.userid
JOIN application_master AS last_app ON last_app.id = inactive.last_app_id
ORDER BY u.id
"""


def format_user_name(name):
    if not name or not str(name).strip():
        return "User"
    return " ".join(word.capitalize() for word in str(name).strip().split())


def format_phone(mobile):
    digits = re.sub(r"\D", "", str(mobile or ""))
    if digits.startswith("91") and len(digits) == 12:
        digits = digits[2:]
    if digits.startswith("0") and len(digits) == 11:
        digits = digits[1:]
    if len(digits) != 10:
        return None
    return digits


def _extract_leading_int(value):
    if value is None:
        return None
    match = re.search(r"\d+", str(value))
    if not match:
        return None
    try:
        return int(match.group(0))
    except ValueError:
        return None


def is_wa_target_lender(lender_id, lender_name):
    if int(lender_id) in WA_TARGET_LENDER_IDS:
        return True
    key = re.sub(r"[^a-z0-9]", "", (lender_name or "").lower())
    return any(token in key for token in WA_TARGET_LENDER_NAME_KEYS)


def sort_lenders_by_priority(user_id, lenders):
    """Order this user's eligible lenders with the shared campaign rule."""
    lenders_by_id = {int(row["id"]): row for row in lenders}
    ordered_ids = order_lender_ids(
        user_id,
        [
            {
                "lender_id": lender_id,
                "lender_name": row.get("lender_name"),
                "is_new": row["is_new"],
            }
            for lender_id, row in lenders_by_id.items()
        ],
    )
    return [lenders_by_id[lender_id] for lender_id in ordered_ids]


def build_user_object(user_row):
    """Profile fields used by mf-api BRE evaluateRule."""
    return {
        "age": user_row.get("age"),
        "monthly_income": user_row.get("monthly_income"),
        "employment_type": user_row.get("employment_type"),
        "salary_mode": user_row.get("salary_mode"),
        "res_pincode": user_row.get("res_pincode"),
        "total_exp": _extract_leading_int(user_row.get("total_exp")),
        "emp_name": user_row.get("emp_name"),
        # API special-case recognised_company_list reads current_org.
        "current_org": user_row.get("emp_name"),
        "total_current_exp": _extract_leading_int(user_row.get("current_exp")),
        "loan_amount": user_row.get("loan_amount"),
        "loan_tenure": user_row.get("loan_tenure"),
    }


def fetch_inactive_users(mysql_conn):
    with mysql_conn.cursor() as cursor:
        cursor.execute(INACTIVE_USERS_QUERY, (INACTIVE_DAYS,))
        return cursor.fetchall()


def fetch_active_lenders(mysql_conn):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT id, lender_name, lender_type, product_offering, {IS_NEW_SQL}
            FROM mf_lenders
            WHERE status = 1
            ORDER BY id
            """
        )
        rows = cursor.fetchall()
    if CAMPAIGN_OPTION == "A":
        return rows
    return [
        row for row in rows if is_wa_target_lender(row["id"], row.get("lender_name"))
    ]


def ensure_wa_sends_table(mysql_conn):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS mf_wa_sends (
                id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
                campaign_name VARCHAR(100) NOT NULL,
                user_id BIGINT UNSIGNED NOT NULL,
                created DATETIME NOT NULL,
                KEY idx_campaign_created (campaign_name, created)
            )
            """
        )
    mysql_conn.commit()


def fetch_recent_sends(mysql_conn):
    """Return (user_ids messaged in the last REPEAT_GAP_DAYS days, sent today)."""
    with mysql_conn.cursor() as cursor:
        # A dry run never creates the table, so it may not exist yet.
        cursor.execute("SHOW TABLES LIKE 'mf_wa_sends'")
        if not cursor.fetchall():
            return set(), 0
        cursor.execute(
            """
            SELECT user_id, DATE(created) = CURDATE() AS is_today
            FROM mf_wa_sends
            WHERE campaign_name = %s
              AND created >= NOW() - INTERVAL %s DAY
            """,
            (CAMPAIGN_NAME, REPEAT_GAP_DAYS),
        )
        rows = cursor.fetchall()
    return {int(row["user_id"]) for row in rows}, sum(int(row["is_today"]) for row in rows)


def record_wa_send(mysql_conn, user_id):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO mf_wa_sends (campaign_name, user_id, created)
            VALUES (%s, %s, NOW())
            """,
            (CAMPAIGN_NAME, int(user_id)),
        )
    mysql_conn.commit()


def fetch_active_lender_rules(mysql_conn, lender_ids):
    if not lender_ids:
        return []
    placeholders = ", ".join(["%s"] * len(lender_ids))
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT r.*
            FROM mf_lender_rules r
            INNER JOIN mf_lenders l ON l.id = r.lender_id
            WHERE r.status = 1
              AND l.status = 1
              AND r.lender_id IN ({placeholders})
            ORDER BY r.lender_id, r.id
            """,
            tuple(lender_ids),
        )
        return cursor.fetchall()


def evaluate_rule(cursor, user_object, rule):
    """Port of mf-api user.controller.js evaluateRule (boolean result)."""
    attribute_code = rule.get("attribute_code")
    lender_id = rule.get("lender_id")

    if attribute_code == "servicable_pincodes_list":
        pincode = user_object.get("res_pincode")
        if not pincode:
            return False
        try:
            safe_lender_id = int(lender_id)
        except (TypeError, ValueError):
            return False
        table_name = f"servicable_pincodes_{safe_lender_id}"
        # Table name is derived from integer lender_id only.
        try:
            cursor.execute(
                f"SELECT id FROM `{table_name}` WHERE pincode = %s LIMIT 1",
                (pincode,),
            )
            return cursor.fetchone() is not None
        except Exception:
            return False

    if attribute_code == "recognised_company_list":
        company_name = user_object.get("current_org")
        if not company_name:
            return False
        cursor.execute(
            """
            SELECT id
            FROM company_master
            WHERE lenderid = %s
              AND company_name = %s
            LIMIT 1
            """,
            (lender_id, company_name),
        )
        return cursor.fetchone() is not None

    user_value = user_object.get(attribute_code)
    if user_value is None or user_value == "":
        return False

    operator = str(rule.get("operator") or "").upper()
    try:
        numeric_user = float(user_value)
    except (TypeError, ValueError):
        numeric_user = None
    try:
        numeric_v1 = float(rule.get("value1")) if rule.get("value1") is not None else None
    except (TypeError, ValueError):
        numeric_v1 = None
    try:
        numeric_v2 = float(rule.get("value2")) if rule.get("value2") is not None else None
    except (TypeError, ValueError):
        numeric_v2 = None

    if operator in ("=", "=="):
        return str(user_value).lower() == str(rule.get("value1") or "").lower()
    if operator == "!=":
        return str(user_value).lower() != str(rule.get("value1") or "").lower()
    if operator == ">":
        return numeric_user is not None and numeric_v1 is not None and numeric_user > numeric_v1
    if operator == ">=":
        return numeric_user is not None and numeric_v1 is not None and numeric_user >= numeric_v1
    if operator == "<":
        return numeric_user is not None and numeric_v2 is not None and numeric_user < numeric_v2
    if operator == "<=":
        return numeric_user is not None and numeric_v2 is not None and numeric_user <= numeric_v2
    if operator == "BETWEEN":
        return (
            numeric_user is not None
            and numeric_v1 is not None
            and numeric_v2 is not None
            and numeric_v1 <= numeric_user <= numeric_v2
        )
    if operator == "IN":
        options = [
            part.strip().lower()
            for part in str(rule.get("value1") or "").split(",")
            if part.strip()
        ]
        return str(user_value).lower() in options
    return False


def find_eligible_lenders(cursor, user_object, active_lenders, rules_by_lender):
    """Return eligible active lenders (mf-api: no rules ⇒ eligible)."""
    eligible = []
    for lender in active_lenders:
        lender_id = int(lender["id"])
        rules = rules_by_lender.get(lender_id) or []
        if not rules:
            eligible.append(lender)
            continue
        if all(evaluate_rule(cursor, user_object, rule) for rule in rules):
            eligible.append(lender)
    return eligible


def build_send_jobs(mysql_conn, users, active_lenders, rules_by_lender):
    jobs = []
    skipped_invalid_mobile = 0
    skipped_lt_two_lenders = 0

    with mysql_conn.cursor() as cursor:
        for user in users:
            phone = format_phone(user.get("mobile"))
            if not phone:
                skipped_invalid_mobile += 1
                continue

            user_object = build_user_object(user)
            eligible = find_eligible_lenders(
                cursor, user_object, active_lenders, rules_by_lender
            )
            prioritized = sort_lenders_by_priority(user["user_id"], eligible)
            if len(prioritized) < 2:
                skipped_lt_two_lenders += 1
                continue

            lender1 = (prioritized[0].get("lender_name") or "").strip() or "Lender"
            lender2 = (prioritized[1].get("lender_name") or "").strip() or "Lender"

            jobs.append(
                {
                    "user_id": int(user["user_id"]),
                    "application_id": int(user["application_id"]),
                    "phone": phone,
                    "name": format_user_name(user.get("name")),
                    "lender_name_1": lender1,
                    "lender_name_2": lender2,
                    "eligible_count": len(prioritized),
                    "offer_url": OFFER_URL,
                    "last_application_created": user.get("last_application_created"),
                }
            )

    return jobs, skipped_invalid_mobile, skipped_lt_two_lenders


def send_whatsapp(job, mysql_conn):
    payload = {
        "phone": job["phone"],
        "is_short_url": "0",
        "message": {
            "placeholders": [
                job["name"],
                job["lender_name_1"],
                job["lender_name_2"],
            ],
            "button": {"url": job["offer_url"]},
        },
    }
    return send_whatsapp_with_failover(
        mysql_conn,
        WA_FAILOVER_STATE_KEY,
        payload,
        WA_PRIMARY_ACCOUNT,
        WA_FAILOVER_ACCOUNT,
    )


def insert_campaign_record(mysql_conn, submitted_count, stats=None, template=None):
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
                json.dumps(stats or {}, ensure_ascii=False),
                template or WA_TEMPLATE_ID,
                CAMPAIGN_NAME,
            ),
        )
        campaign_id = cursor.lastrowid
    mysql_conn.commit()
    return campaign_id


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="WhatsApp remarketing for 60+ day inactive applicants"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List recipients only; do not send",
    )
    parser.add_argument(
        "--user-id",
        type=int,
        default=None,
        metavar="ID",
        help="Process only this mf_users.id",
    )
    return parser.parse_args(argv)


def process_inactive_60_days_whatsapp(argv=None):
    args = parse_args(argv)
    send_messages = SEND_MESSAGES and not args.dry_run
    mysql_conn = pymysql.connect(**MYSQL_CONFIG)

    try:
        users = fetch_inactive_users(mysql_conn)
        if args.user_id is not None:
            users = [u for u in users if int(u["user_id"]) == args.user_id]
            print(f"Filtered to --user-id={args.user_id}: {len(users)} user(s)")

        inactive_count = len(users)
        skipped_recent = 0
        sent_today = 0
        if CAMPAIGN_OPTION == "A":
            recent_user_ids, sent_today = fetch_recent_sends(mysql_conn)
            users = [u for u in users if int(u["user_id"]) not in recent_user_ids]
            skipped_recent = inactive_count - len(users)

        active_lenders = fetch_active_lenders(mysql_conn)
        lender_ids = [int(row["id"]) for row in active_lenders]
        rules = fetch_active_lender_rules(mysql_conn, lender_ids)
        rules_by_lender = defaultdict(list)
        for rule in rules:
            rules_by_lender[int(rule["lender_id"])].append(rule)

        print(f"Inactive window: no applications in last {INACTIVE_DAYS} days")
        print(f"Campaign option: {CAMPAIGN_OPTION}")
        print(f"Inactive users found: {inactive_count}")
        if CAMPAIGN_OPTION == "A":
            print(
                f"Skipped, messaged in last {REPEAT_GAP_DAYS} days: {skipped_recent}"
            )
        print(
            f"Active lenders={len(active_lenders)}, "
            f"active rules={len(rules)}"
        )
        for row in active_lenders:
            # A lender with 0 rules counts as eligible for every user.
            print(
                f"  lender_id={row['id']} ({row.get('lender_name')}): "
                f"rules={len(rules_by_lender.get(int(row['id']), []))}, "
                f"new={int(bool(row['is_new']))}"
            )
        print(f"Template: {WA_TEMPLATE_ID}")
        print(f"Button URL: {OFFER_URL}")

        jobs, skipped_invalid_mobile, skipped_lt_two = build_send_jobs(
            mysql_conn, users, active_lenders, rules_by_lender
        )
        eligible_users = len(jobs)
        if CAMPAIGN_OPTION == "A":
            jobs = jobs[: max(0, DAILY_LIMIT - sent_today)]
            print(
                f"Eligible users: {eligible_users}, daily limit: {DAILY_LIMIT}, "
                f"already sent today: {sent_today}, "
                f"left for later days: {eligible_users - len(jobs)}"
            )
        print(
            f"Messages to send: {len(jobs)} "
            f"(invalid mobile={skipped_invalid_mobile}, "
            f"lt_2_eligible_lenders={skipped_lt_two})"
        )

        if not jobs:
            print("No recipients found. Nothing to send.")
            return []

        if not send_messages:
            print("DRY RUN / SEND_MESSAGES=False — listing recipients only:")
            for job in jobs:
                print(
                    f"  would send → {job['phone']} | "
                    f"user={job['user_id']} | "
                    f"last_app={job['application_id']} | "
                    f"name={job['name']} | "
                    f"lenders={job['lender_name_1']}, {job['lender_name_2']} | "
                    f"eligible={job['eligible_count']}"
                )
            print()
            print(f"Total recipients: {len(jobs)}")
            return []

        ensure_wa_failover_state(mysql_conn, WA_FAILOVER_STATE_KEY)
        if CAMPAIGN_OPTION == "A":
            ensure_wa_sends_table(mysql_conn)
        sent_jobs = []
        wa_templates_used = []
        failed = 0
        for job in jobs:
            print(
                f"Sending to {job['phone']} "
                f"(user={job['user_id']}, "
                f"lenders={job['lender_name_1']}/{job['lender_name_2']})..."
            )
            try:
                result, wa_account = send_whatsapp(job, mysql_conn)
                print(f"  Sent: {result}")
                if wa_account["template_id"] not in wa_templates_used:
                    wa_templates_used.append(wa_account["template_id"])
                sent_jobs.append(job)
            except WhatsAppFailoverConfigurationError:
                raise
            except Exception as exc:
                failed += 1
                print(f"  Failed: {exc}", file=sys.stderr)
                if isinstance(exc, WhatsAppAPIError) and exc.failover_state:
                    state = exc.failover_state
                    print(
                        "  Matching WhatsApp error (HTTP 422, code 1353): "
                        f"{state['failure_count']}/{WA_FAILOVER_THRESHOLD}"
                    )
                    if state["failover_active"]:
                        print(
                            "  WhatsApp failover threshold reached; "
                            "the backup account will be used for subsequent sends."
                        )
            else:
                # Not caught: if sends can't be saved, stop instead of repeating them.
                if CAMPAIGN_OPTION == "A":
                    record_wa_send(mysql_conn, job["user_id"])

        stats = {
            "eligible_pair_users": eligible_users,
            "skipped_lt_two_lenders": skipped_lt_two,
            "skipped_invalid_mobile": skipped_invalid_mobile,
        }
        template_label = " -> ".join(wa_templates_used) or WA_TEMPLATE_ID
        campaign_id = insert_campaign_record(
            mysql_conn, len(sent_jobs), stats, template_label
        )
        print(
            f"Done. Sent={len(sent_jobs)}, Failed={failed}, "
            f"mf_campaigns.id={campaign_id}, stats={stats}"
        )
        return [job["phone"] for job in sent_jobs]
    finally:
        mysql_conn.close()


if __name__ == "__main__":
    try:
        process_inactive_60_days_whatsapp()
    except Exception as exc:
        print(f"Inactive-60-days WhatsApp job failed: {exc}", file=sys.stderr)
        sys.exit(1)
