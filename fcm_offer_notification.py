"""Send the scheduled MoneyFatafat offer push to every active FCM token.

Cron (IST):
  0 10 * * *  IDFC FIRST Earn Credit Card
  0 17 * * *  AU Small Finance Bank NOMO Credit Card
  0 20 * * *  Zapcash PL

The slot is chosen from the current IST hour, so the same script can be
scheduled three times a day. Override with --slot 10|17|20.

Tokens:
  Every non-empty mf_installs.fcmtoken is included, including installs
  linked to a user whose status is not 1. Also included: status=1
  mf_users.fcmtoken values that are not already on an install. One
  device is notified once even if the token is stored in both tables.

If FCM says the token is unregistered or invalid, that token is set to
empty in every table that held it.

Firebase Admin needs the MoneyFatafat service-account JSON
(project moneyfatafat-b1387), not the client google-services.json:
  FIREBASE_CRED_PATH, or config/firebase-service-account.json

Examples:
  python3 fcm_offer_notification.py --dry-run
  python3 fcm_offer_notification.py --slot 10 --user-id 1
  python3 fcm_offer_notification.py --slot 17
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import pymysql

from config import db_config

IST = ZoneInfo("Asia/Kolkata")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
FIREBASE_CRED_PATH = os.getenv(
    "FIREBASE_CRED_PATH",
    os.path.join(BASE_DIR, "config", "firebase-service-account.json"),
)
ANDROID_CHANNEL_ID = "default"
ANDROID_COLOR = "#0F766E"
BATCH_SIZE = 500
SEND_RETRIES = 3

# FCM accepts the message or rejects the token. "Undelivered" here means
# the token is gone or unusable, not a temporary network failure.
DEAD_TOKEN_MARKERS = (
    "unregistered",
    "notregistered",
    "not-registered",
    "registration-token-not-registered",
    "invalid-registration-token",
    "invalid registration",
    "requested entity was not found",
)

OFFERS = {
    10: {
        "offer_name": "IDFC FIRST Earn Credit Card",
        "banner_url": "https://offer-banners-523357677904-ap-south-1-an.s3.ap-south-1.amazonaws.com/idfc_first_earn_inly_deal_1080x420.jpg",
        "redirect_url": "https://track.techtrack.in/click?campaign_id=416&pub_id=1524",
        "subject": "Roz ke spends ko earn banao",
        "description": "Get the IDFC FIRST Earn Credit Card and earn on groceries, UPI, and everyday spends. Tap to apply in minutes.",
    },
    17: {
        "offer_name": "AU Small Finance Bank NOMO Credit Card",
        "banner_url": "https://offer-banners-523357677904-ap-south-1-an.s3.ap-south-1.amazonaws.com/AU_NOMO_CreditCard_deal_1080x432_v3.png",
        "redirect_url": "https://cashkaro.gotrackier.com/click?campaign_id=84&pub_id=1524",
        "subject": "Holiday travel sorted?",
        "description": "Apply for AU Small Finance Bank NOMO Credit Card for your holiday travel plans. Tap to apply in minutes.",
    },
    20: {
        "offer_name": "Zapcash PL",
        "banner_url": "https://offer-banners-523357677904-ap-south-1-an.s3.ap-south-1.amazonaws.com/zapcash_deal.jpg",
        "redirect_url": "https://track.techtrack.in/click?campaign_id=995&pub_id=1524",
        "subject": "Apply for Zapcash personal loan on Moneyfatafat",
        "description": "Check your eligibility for a Zapcash personal loan on Inly and apply online in minutes. Tap to proceed.",
    },
}


def connect():
    cfg = db_config()
    cfg["connect_timeout"] = 20
    return pymysql.connect(**cfg)


def resolve_slot(slot):
    if slot is not None:
        if slot not in OFFERS:
            raise SystemExit(f"--slot must be one of {sorted(OFFERS)}")
        return slot
    hour = datetime.now(IST).hour
    if hour not in OFFERS:
        raise SystemExit(
            f"No offer for IST hour {hour}. Cron runs at 10, 17 and 20, "
            "or pass --slot."
        )
    return hour


def fetch_active_tokens(conn, user_id=None):
    """Return [{token, user_id}] for active devices, one row per token."""
    user_filter_install = ""
    user_filter_user = ""
    params = []
    if user_id is not None:
        user_filter_install = "AND i.userid = %s"
        user_filter_user = "AND u.id = %s"
        params = [user_id, user_id]

    sql = f"""
        SELECT token, user_id FROM (
            SELECT
                TRIM(i.fcmtoken) AS token,
                NULLIF(i.userid, 0) AS user_id
            FROM mf_installs i
            WHERE i.fcmtoken IS NOT NULL
              AND TRIM(i.fcmtoken) <> ''
              {user_filter_install}

            UNION

            SELECT
                TRIM(u.fcmtoken) AS token,
                u.id AS user_id
            FROM mf_users u
            WHERE u.status = 1
              AND u.fcmtoken IS NOT NULL
              AND TRIM(u.fcmtoken) <> ''
              AND NOT EXISTS (
                    SELECT 1 FROM mf_installs i
                    WHERE TRIM(IFNULL(i.fcmtoken, '')) = TRIM(u.fcmtoken)
              )
              {user_filter_user}
        ) t
        GROUP BY token, user_id
    """
    with conn.cursor() as cursor:
        cursor.execute(sql, tuple(params) if params else None)
        rows = cursor.fetchall()

    # Same token can appear twice if user_id differs across the UNION.
    by_token = {}
    for row in rows:
        token = (row.get("token") or "").strip()
        if not token or token in by_token:
            continue
        by_token[token] = {
            "token": token,
            "user_id": int(row["user_id"]) if row.get("user_id") else None,
        }
    return list(by_token.values())


def init_firebase():
    import firebase_admin
    from firebase_admin import credentials

    if firebase_admin._apps:
        return
    if not os.path.isfile(FIREBASE_CRED_PATH):
        raise FileNotFoundError(
            "Firebase service-account JSON not found at "
            f"{FIREBASE_CRED_PATH}. Set FIREBASE_CRED_PATH to the "
            "MoneyFatafat admin key (project moneyfatafat-b1387)."
        )
    cred = credentials.Certificate(FIREBASE_CRED_PATH)
    firebase_admin.initialize_app(cred)
    project_id = firebase_admin.get_app().project_id
    if project_id and project_id != "moneyfatafat-b1387":
        raise RuntimeError(
            f"Firebase credential is for project {project_id}, "
            "expected moneyfatafat-b1387"
        )


def build_message(token, offer):
    from firebase_admin import messaging

    data = {
        "type": "offer",
        "offer_name": offer["offer_name"],
        "url": offer["redirect_url"],
        "redirect_url": offer["redirect_url"],
        "image_url": offer["banner_url"],
        "title": offer["subject"],
        "body": offer["description"],
    }
    return messaging.Message(
        token=token,
        notification=messaging.Notification(
            title=offer["subject"],
            body=offer["description"],
            image=offer["banner_url"],
        ),
        data=data,
        android=messaging.AndroidConfig(
            priority="high",
            notification=messaging.AndroidNotification(
                channel_id=ANDROID_CHANNEL_ID,
                color=ANDROID_COLOR,
                image=offer["banner_url"],
            ),
        ),
        apns=messaging.APNSConfig(
            payload=messaging.APNSPayload(
                aps=messaging.Aps(mutable_content=True, sound="default"),
            ),
            fcm_options=messaging.APNSFCMOptions(image=offer["banner_url"]),
        ),
    )


def is_dead_token(exc):
    if exc is None:
        return False
    name = type(exc).__name__.lower()
    if "unregistered" in name or "senderidmismatch" in name:
        return True
    text = str(exc).lower()
    return any(marker in text for marker in DEAD_TOKEN_MARKERS)


def clear_token(conn, token):
    with conn.cursor() as cursor:
        cursor.execute(
            "UPDATE mf_installs SET fcmtoken = '' WHERE TRIM(fcmtoken) = %s",
            (token,),
        )
        installs = cursor.rowcount
        cursor.execute(
            "UPDATE mf_users SET fcmtoken = '' WHERE TRIM(fcmtoken) = %s",
            (token,),
        )
        users = cursor.rowcount
    conn.commit()
    return installs, users


def send_batch(messages):
    from firebase_admin import messaging

    last_error = None
    for attempt in range(1, SEND_RETRIES + 1):
        try:
            return messaging.send_each(messages)
        except Exception as exc:
            last_error = exc
            if attempt == SEND_RETRIES:
                raise
            time.sleep(2 * attempt)
    raise last_error


def parse_args():
    parser = argparse.ArgumentParser(
        description="Send the IST-slot offer notification to active FCM tokens"
    )
    parser.add_argument("--slot", type=int, choices=sorted(OFFERS))
    parser.add_argument("--user-id", type=int, help="Send only to this user")
    parser.add_argument("--limit", type=int, help="Send to at most N tokens")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Load tokens and print the offer; do not call FCM or clear tokens",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    slot = resolve_slot(args.slot)
    offer = OFFERS[slot]

    conn = connect()
    try:
        targets = fetch_active_tokens(conn, user_id=args.user_id)
        if args.limit:
            targets = targets[: args.limit]

        print(
            f"slot={slot} offer={offer['offer_name']} "
            f"tokens={len(targets)} dry_run={args.dry_run}"
        )
        if args.dry_run:
            for item in targets[:10]:
                token = item["token"]
                print(
                    f"  user_id={item['user_id']} token=...{token[-8:]}"
                )
            if len(targets) > 10:
                print(f"  ... and {len(targets) - 10} more")
            return 0
        if not targets:
            print("No active FCM tokens.")
            return 0

        init_firebase()

        sent = failed = cleared = 0
        for start in range(0, len(targets), BATCH_SIZE):
            batch = targets[start : start + BATCH_SIZE]
            messages = [build_message(item["token"], offer) for item in batch]
            response = send_batch(messages)
            for item, result in zip(batch, response.responses):
                if result.success:
                    sent += 1
                    continue
                failed += 1
                if is_dead_token(result.exception):
                    installs, users = clear_token(conn, item["token"])
                    cleared += 1
                    print(
                        f"cleared token user_id={item['user_id']} "
                        f"installs={installs} users={users} "
                        f"reason={result.exception}"
                    )
                else:
                    print(
                        f"send failed user_id={item['user_id']} "
                        f"reason={result.exception}"
                    )
            print(
                f"[{min(start + BATCH_SIZE, len(targets))}/{len(targets)}] "
                f"sent={sent} failed={failed} cleared={cleared}"
            )

        print(f"Done. sent={sent} failed={failed} cleared={cleared}")
        return 0 if failed == 0 or sent > 0 else 1
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
