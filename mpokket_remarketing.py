import logging
import time

import pymysql
import requests

from config import (
    MPOKKET_WA_TEMPLATE_ID,
    db_config,
    mpokket_wa_settings,
    require_wa_config,
)
from mf_user_crypto import sql_aes_decrypt
from wa_dlr import record_wa_sent

DB_CONFIG = db_config(autocommit=False)

MPOKKET_LENDER_ID = 9
TEMPLATE_ID = MPOKKET_WA_TEMPLATE_ID
TRACKIER_URL = "https://profuse.gotrackier.com/click?campaign_id=221&pub_id=218"
HARDCODED_MOBILE = "8867188207"
LEAD_LIMIT = 5
STALE_DAYS = 15

LEADS_QUERY = f"""
SELECT
    lm.application_id,
    lm.user_id,
    am.loan_amount,
    u.name,
    {sql_aes_decrypt("u.mobile", "mobile")}
FROM lead_master AS lm
JOIN application_master AS am ON am.id = lm.application_id
JOIN mf_users AS u ON u.id = lm.user_id
WHERE lm.lender_id = %s
  AND lm.status = 1
  AND lm.disburse_status = 'Initiated'
  AND lm.created > NOW() - INTERVAL %s DAY
LIMIT %s
"""

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def format_name(name):
    if not name or not str(name).strip():
        return "User"
    return " ".join(word.capitalize() for word in str(name).strip().split())


def send_message(name, phone, url, api_url, api_key, platform):
    payload = {
        "template": TEMPLATE_ID,
        "phone": str(phone).replace("+", ""),
        "message": {
            "placeholders": [name, url],
        },
    }
    if platform:
        payload["platform"] = platform

    headers = {
        "api_key": api_key,
        "Content-Type": "application/json",
    }

    try:
        response = requests.post(api_url, json=payload, headers=headers, timeout=10)
        body = response.json() if response.text else {}
        if response.status_code == 200 and body.get("status") in (True, "true", "success"):
            return body

        logging.error(
            "Failed → %s | %s | %s | payload=%s",
            phone,
            response.status_code,
            response.text,
            {**payload, "platform": platform or "(not set)"},
        )
        if body.get("code") == "1353":
            logging.error(
                "Whistle error 1353: template %s is not on the WABA tied to this API key. "
                "Set MPOKKET_WA_PLATFORM in .env (from Whistle dashboard), or set "
                "MPOKKET_WA_USE_MF_CREDENTIALS=1 to use Moneyfatafat WA_API_KEY if the "
                "template was created there. Contact Whistle/Ananta support if unsure.",
                TEMPLATE_ID,
            )
        return None
    except Exception as exc:
        logging.error(f"Exception → {phone} | {exc}")
        return None


def main():
    api_url, api_key, platform = mpokket_wa_settings()
    require_wa_config(api_url=api_url, api_key=api_key)
    if not platform:
        logging.warning(
            "WhatsApp platform not set (MPOKKET_WA_PLATFORM or WA_PLATFORM). "
            "Whistle will likely return error 1353 for template %s.",
            TEMPLATE_ID,
        )
    connection = None

    try:
        connection = pymysql.connect(**DB_CONFIG)

        with connection.cursor() as cursor:
            cursor.execute(
                LEADS_QUERY,
                (MPOKKET_LENDER_ID, STALE_DAYS, LEAD_LIMIT),
            )
            leads = cursor.fetchall()

            logging.info(f"Total leads fetched: {len(leads)}")

            for lead in leads:
                user_id = lead["user_id"]
                name = format_name(lead.get("name"))
                loan_amount = lead.get("loan_amount")
                phone = HARDCODED_MOBILE

                logging.info(
                    f"Processing user_id={user_id}, loan_amount={loan_amount}, "
                    f"name={name}, mobile={phone}"
                )

                success = send_message(name, phone, TRACKIER_URL, api_url, api_key, platform)

                if success:
                    record_wa_sent(connection, success)
                    try:
                        cursor.execute(
                            """
                            INSERT INTO wa_logs (userid, mobile, templateid, created)
                            VALUES (%s, %s, %s, NOW())
                            """,
                            (user_id, phone, TEMPLATE_ID),
                        )
                        connection.commit()
                        logging.info(f"Sent and logged → user_id: {user_id}")
                    except Exception as exc:
                        connection.rollback()
                        logging.error(f"Log insert failed → user_id: {user_id} | {exc}")

                time.sleep(0.3)

    except Exception as exc:
        logging.error(f"DB Error: {exc}")

    finally:
        if connection:
            connection.close()


if __name__ == "__main__":
    main()
