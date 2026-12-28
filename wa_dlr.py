"""Record WhatsApp messages accepted by Whistle in mf_whatsapp_dlr.

Every sender calls record_wa_sent after a successful Whistle response. The
row starts as SENT; delivery-report updates change status later. A failure to
record never raises, so it cannot make an already-sent message look failed
and get re-sent.
"""

import logging

WA_SENT_STATUS = "SENT"

_MSGID_KEYS = ("message_id", "msgid", "messageId", "msg_id")


def extract_msgid(response_body):
    if not isinstance(response_body, dict):
        return None
    for key in _MSGID_KEYS:
        value = response_body.get(key)
        if value:
            return str(value).strip()
    data = response_body.get("data")
    if isinstance(data, dict):
        return extract_msgid(data)
    return None


def record_wa_sent(mysql_conn, response_body):
    """Insert a SENT row for the Whistle message id. Returns True if stored."""
    msgid = extract_msgid(response_body)
    if not msgid:
        logging.warning(
            "mf_whatsapp_dlr: no message id in Whistle response, not recorded: %s",
            response_body,
        )
        return False
    try:
        with mysql_conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT IGNORE INTO mf_whatsapp_dlr (msgid, status, created, updated)
                VALUES (%s, %s, NOW(), NOW())
                """,
                (msgid, WA_SENT_STATUS),
            )
        mysql_conn.commit()
        return True
    except Exception as exc:
        logging.error("mf_whatsapp_dlr insert failed for msgid=%s: %s", msgid, exc)
        try:
            mysql_conn.rollback()
        except Exception:
            pass
        return False
