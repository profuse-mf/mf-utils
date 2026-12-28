"""Sends new in-app notifications as phone push notifications through Firebase.

loan_status_notifier.py saves each notification in mf_notifications. This script
sends the saved ones to the user's phone. It is separate from the status update,
so a slow or failed Firebase call can never affect a loan status.

Install:  pip install firebase-admin
Cron:     * * * * * cd /path/to/folder && python3 send_push_notifications.py >> push.log 2>&1
Each run sends everything that is waiting, then exits.

Each notification is tried once and is retried only when Firebase had a temporary
problem. Notifications older than MAX_AGE_MINUTES are never pushed.
"""

import os
import re
from datetime import datetime

import firebase_admin
import pymysql
from firebase_admin import credentials, exceptions, messaging

from config import db_config

# The Firebase service account file. Keep it out of git and any public folder.
SERVICE_ACCOUNT_FILE = os.environ.get("FIREBASE_SERVICE_ACCOUNT", "firebase-service-account.json")

# Where the phone tokens are stored. Change these to match your table.
TOKEN_TABLE = "mf_users"
TOKEN_USER_COLUMN = "id"
TOKEN_COLUMN = "fcmtoken"

# A user id: only this user gets pushes.
# None = live, every user gets pushes.
# 0 = nobody gets pushes (the starting value).
PUSH_TEST_USER_ID = None

MAX_AGE_MINUTES = 360
MAX_TRIES = 5
BATCH_SIZE = 200
LOCK_NAME = "mf_push_notifications"

TEMPORARY_ERRORS = (
    exceptions.UnavailableError,
    exceptions.InternalError,
    exceptions.DeadlineExceededError,
    exceptions.ResourceExhaustedError,
)


def log(text):
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S} {text}", flush=True)


def fetch_waiting(cursor):
    cursor.execute(
        """
        SELECT n.id, n.user_id, n.type, n.title, n.message, n.application_id, n.new_status
        FROM mf_notifications n
        LEFT JOIN mf_push_sends p ON p.notification_id = n.id
        WHERE n.created >= NOW() - INTERVAL %s MINUTE
          AND (p.notification_id IS NULL OR (p.status = 'retry' AND p.updated <= NOW() - INTERVAL 30 SECOND))
        ORDER BY n.id
        LIMIT %s
        """,
        (MAX_AGE_MINUTES, BATCH_SIZE),
    )
    return cursor.fetchall()


def fetch_tokens(cursor, user_ids):
    cursor.execute(
        f"""
        SELECT DISTINCT `{TOKEN_USER_COLUMN}` AS user_id, `{TOKEN_COLUMN}` AS token
        FROM `{TOKEN_TABLE}`
        WHERE `{TOKEN_USER_COLUMN}` IN %s AND `{TOKEN_COLUMN}` IS NOT NULL
        """,
        (list(user_ids),),
    )
    tokens = {}
    for row in cursor.fetchall():
        token = str(row["token"]).strip()
        if token:
            tokens.setdefault(row["user_id"], []).append(token)
    return tokens


def set_status(cursor, notification_ids, status, error=None):
    if notification_ids:
        cursor.execute(
            "UPDATE mf_push_sends SET status = %s, error_text = %s, updated = NOW() "
            "WHERE notification_id IN %s",
            (status, error and error[:255], list(notification_ids)),
        )


def build_message(row, token):
    return messaging.Message(
        token=token,
        notification=messaging.Notification(title=row["title"], body=row["message"]),
        # The app can use these to open the right screen. Firebase needs text values.
        data={
            "type": row["type"],
            "notification_id": str(row["id"]),
            "application_id": str(row["application_id"] or ""),
            "status": row["new_status"] or "",
        },
        android=messaging.AndroidConfig(
            priority="high",
            # Loan details stay hidden on a locked screen if the phone hides private content.
            notification=messaging.AndroidNotification(visibility="private"),
        ),
        apns=messaging.APNSConfig(
            payload=messaging.APNSPayload(aps=messaging.Aps(sound="default"))
        ),
    )


def send_batch(cursor):
    """Send the waiting notifications. Returns how many were handled."""
    rows = fetch_waiting(cursor)
    if not rows:
        return 0

    # Claimed before sending, so a crash can never send the same push twice.
    cursor.executemany(
        """
        INSERT INTO mf_push_sends (notification_id, status, tries, updated)
        VALUES (%s, 'sending', 1, NOW())
        ON DUPLICATE KEY UPDATE status = 'sending', tries = tries + 1, updated = NOW()
        """,
        [(row["id"],) for row in rows],
    )

    allowed = [r for r in rows if PUSH_TEST_USER_ID is None or r["user_id"] == PUSH_TEST_USER_ID]
    allowed_ids = {r["id"] for r in allowed}
    set_status(cursor, [r["id"] for r in rows if r["id"] not in allowed_ids], "test_skipped")
    if not allowed:
        return len(rows)

    tokens = fetch_tokens(cursor, {r["user_id"] for r in allowed})
    set_status(cursor, [r["id"] for r in allowed if r["user_id"] not in tokens], "no_token")

    # A user can have more than one phone, so one notification can need several sends.
    sends = [(r["id"], build_message(r, t)) for r in allowed for t in tokens.get(r["user_id"], [])]
    results = {}
    for start in range(0, len(sends), 500):  # Firebase takes at most 500 at once
        part = sends[start:start + 500]
        try:
            responses = messaging.send_each([m for _, m in part]).responses
            outcomes = [(r.success, r.exception) for r in responses]
        except exceptions.FirebaseError as error:
            outcomes = [(False, error)] * len(part)
        except Exception as error:
            # For example a missing or wrong service account file.
            log(f"Firebase could not be used, trying again later: {type(error).__name__}")
            outcomes = [(False, exceptions.UnavailableError(str(error)))] * len(part)
        for (notification_id, _), outcome in zip(part, outcomes):
            results.setdefault(notification_id, []).append(outcome)

    sent = [i for i, outcomes in results.items() if any(ok for ok, _ in outcomes)]
    set_status(cursor, sent, "sent")
    failed = 0
    for notification_id, outcomes in results.items():
        if any(ok for ok, _ in outcomes):
            continue
        failed += 1
        errors = [error for _, error in outcomes]
        # Long codes are hidden, so a phone token is never stored in the error.
        text = re.sub(r"[\w:-]{60,}", "...", f"{type(errors[0]).__name__}: {errors[0]}")
        temporary = any(isinstance(error, TEMPORARY_ERRORS) for error in errors)
        cursor.execute(
            "UPDATE mf_push_sends SET status = IF(%s AND tries < %s, 'retry', 'failed'), "
            "error_text = %s, updated = NOW() WHERE notification_id = %s",
            (temporary, MAX_TRIES, text[:255], notification_id),
        )
    log(f"{len(rows)} notification(s): {len(sent)} sent, {failed} not sent, "
        f"{len(allowed) - len(results)} without a token, {len(rows) - len(allowed)} skipped by test mode")
    return len(rows)


def main():
    firebase_admin.initialize_app(credentials.Certificate(SERVICE_ACCOUNT_FILE))
    settings = dict(db_config(), cursorclass=pymysql.cursors.DictCursor, autocommit=True)
    connection = pymysql.connect(**settings)
    try:
        with connection.cursor() as cursor:
            # If the previous run is still sending, leave the rest to it.
            cursor.execute("SELECT GET_LOCK(%s, 0) AS ok", (LOCK_NAME,))
            if cursor.fetchone()["ok"] != 1:
                return
            while send_batch(cursor) == BATCH_SIZE:
                pass  # a full batch: more may be waiting
    finally:
        connection.close()  # also frees the lock


if __name__ == "__main__":
    main()
