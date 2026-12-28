"""Saves a notification when a loan's status changes.

upsert_mf_disbursal calls notify_status_change right after it saves the status,
on the same database connection. The notification is therefore saved together
with the status when the caller commits, and dropped if the caller rolls back.

d_status is free text from many lenders, with credit scores, fraud notes and API
errors in it. That text is never shown to a user. STATUS_GROUPS turns it into a
short label, and the user is notified when the group changes.

send_push_notifications.py sends the saved notifications to the user's phone.
"""

import logging
import re

logger = logging.getLogger(__name__)

# A user id: only this user gets notifications.
# None = live, every user gets notifications.
# 0 = nobody gets notifications (the starting value).
TEST_USER_ID = None

TITLE = "Loan application update"
MESSAGE = (
    "Dear {name}, you have an update from {lender} on your application ID - {id}. "
    "New status is {status}"
)
# Used when the loan has no application ID.
MESSAGE_WITHOUT_ID = (
    "Dear {name}, you have an update from {lender} on your application. "
    "New status is {status}"
)

# The first pattern that matches is used. The status is compared in lower case.
# To stop one kind of notification, move its pattern to SILENT_STATUSES.
STATUS_GROUPS = [
    # (group, pattern, the {status} text the user sees)
    ("disbursed", r"^(disbursed|success)$", "Disbursed"),
    ("approved", r"^approved$", "Approved"),
    ("not_approved", r"^(system-)?reject", "Not approved"),
    ("eligible", r"^eligible$", "Eligible"),
    ("closed", r"^(expired|auto_withdrawal)$", "Closed"),
    ("pending_mobile", r"^pending.*mobile_num_verify", "Mobile verification pending"),
    ("pending_location", r"^pending.*geo_location", "Location check pending"),
    ("pending_aadhaar", r"^pending.*aadhaar", "Aadhaar verification pending"),
    ("pending_pan", r"^pending.*pan_verify", "PAN verification pending"),
    ("pending_employment", r"^pending.*employment_details", "Employment details pending"),
    ("pending_income", r"^pending.*income_proof", "Income proof pending"),
    ("pending_signing", r"^pending.*signing", "Loan agreement signing pending"),
    ("pending_details", r"^incomplete user$", "Application incomplete"),
    ("pending", r"^pending", "In progress"),
]

# Known statuses that tell the user nothing useful. No notification.
SILENT_STATUSES = (
    r"^(no lead found|loan data fetched|user created$|otp done$|fresh lead$|received$"
    r"|no[_ ]answer$|not[_ ]interested$|\{)"
)

MYSQL_DEADLOCK = 1213


def _clean(status):
    return str(status or "").strip().lower()


def _find_group(status):
    text = _clean(status)
    return next((g for g in STATUS_GROUPS if re.search(g[1], text)), None)


def _build_message(name, lender_name, application_id, label):
    name = " ".join(str(name or "").split())[:60].title() or "Customer"
    lender = str(lender_name or "").strip()[:100] or "your lender"
    template = MESSAGE if application_id else MESSAGE_WITHOUT_ID
    return template.format(name=name, lender=lender, id=application_id, status=label)


def _save(cursor, disbursal_id, user_id, application_id, lender_id, old_status, new_status):
    old = _find_group(old_status)
    old_name = old[0] if old else None
    new = _find_group(new_status)

    if new is None:
        text = _clean(new_status)
        if text and not re.search(SILENT_STATUSES, text):
            # Digits are hidden, because this text can hold phone numbers.
            logger.warning(
                "Loan status not in the list, not notified: %s",
                re.sub(r"\d", "#", text[:80]),
            )
        if old_name:
            # Remember the group, so disbursed -> API error -> disbursed
            # does not notify twice.
            cursor.execute(
                """
                INSERT INTO mf_loan_last_group (disbursal_id, last_group, updated)
                VALUES (%s, %s, NOW())
                ON DUPLICATE KEY UPDATE last_group = VALUES(last_group), updated = NOW()
                """,
                (disbursal_id, old_name),
            )
        return

    group, _, label = new
    if old_name is None:
        cursor.execute(
            "SELECT last_group FROM mf_loan_last_group WHERE disbursal_id = %s",
            (disbursal_id,),
        )
        row = cursor.fetchone()
        old_name = row["last_group"] if row else None
    if group == old_name:
        return

    if not user_id and application_id:
        cursor.execute(
            "SELECT userid FROM application_master WHERE id = %s", (application_id,)
        )
        row = cursor.fetchone()
        user_id = row["userid"] if row else None
    if not user_id:
        logger.warning("No user for mf_disbursals id %s, not notified", disbursal_id)
        return
    if TEST_USER_ID is not None and int(user_id) != TEST_USER_ID:
        return

    cursor.execute("SELECT lender_name FROM mf_lenders WHERE id = %s", (lender_id,))
    row = cursor.fetchone()
    lender_name = row["lender_name"] if row else None
    cursor.execute("SELECT name FROM mf_users WHERE id = %s", (user_id,))
    row = cursor.fetchone()
    message = _build_message(row["name"] if row else None, lender_name, application_id, label)
    cursor.execute(
        """
        INSERT INTO mf_notifications
            (user_id, type, title, message, lender_id, application_id,
             old_status, new_status, created)
        VALUES (%s, 'loan_status', %s, %s, %s, %s, %s, %s, NOW())
        """,
        (user_id, TITLE, message, lender_id,
         application_id, old_name, group),
    )


def notify_status_change(
    cursor, disbursal_id, user_id, application_id, lender_id, old_status, new_status
):
    """Call right after the status is saved. A problem here is logged and the
    status update carries on as normal."""
    if new_status is None or _clean(new_status) == _clean(old_status):
        return  # the status did not change
    try:
        # A second cursor, so the caller's lastrowid and rowcount stay as they were.
        with cursor.connection.cursor(type(cursor)) as own:
            own.execute("SAVEPOINT loan_notify")
            try:
                _save(own, disbursal_id, user_id, application_id, lender_id,
                      old_status, new_status)
            except Exception as error:
                if error.args and error.args[0] == MYSQL_DEADLOCK:
                    raise
                own.execute("ROLLBACK TO SAVEPOINT loan_notify")
                raise
    except Exception as error:
        # In a deadlock MySQL has already undone the status update too. The caller
        # must know, or it would commit nothing and think the status was saved.
        if error.args and error.args[0] == MYSQL_DEADLOCK:
            raise
        logger.exception("Loan notification failed for mf_disbursals id %s", disbursal_id)
