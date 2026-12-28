"""Shared persistent failover for WhatsApp campaigns.

Use a unique campaign key and campaign-specific primary/failover account
settings in each sender. Initialize the key once, then call
send_whatsapp_with_failover for each message.
"""

import json

import requests

from wa_dlr import record_wa_sent

WA_FAILOVER_STATE_TABLE = "mf_wa_failover_state"
WA_FAILOVER_THRESHOLD = 50


class WhatsAppAPIError(RuntimeError):
    def __init__(self, message, status_code, response_body):
        super().__init__(message)
        self.status_code = status_code
        self.response_body = response_body
        self.failover_state = None


class WhatsAppFailoverConfigurationError(RuntimeError):
    pass


def ensure_wa_failover_state(mysql_conn, campaign_key):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            f"""
            INSERT IGNORE INTO {WA_FAILOVER_STATE_TABLE} (campaign_key)
            VALUES (%s)
            """,
            (campaign_key,),
        )
    mysql_conn.commit()


def get_wa_failover_state(mysql_conn, campaign_key):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT failure_count, failover_active
            FROM {WA_FAILOVER_STATE_TABLE}
            WHERE campaign_key = %s
            """,
            (campaign_key,),
        )
        row = cursor.fetchone()
    mysql_conn.commit()
    if row is None:
        raise RuntimeError(
            f"WhatsApp failover state row is missing for {campaign_key!r}"
        )
    return {
        "failure_count": int(row["failure_count"]),
        "failover_active": bool(row["failover_active"]),
    }


def record_wa_failover_error(
    mysql_conn, campaign_key, threshold=WA_FAILOVER_THRESHOLD
):
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            f"""
            UPDATE {WA_FAILOVER_STATE_TABLE}
            SET failover_active = CASE
                    WHEN failure_count + 1 >= %s THEN 1
                    ELSE failover_active
                END,
                failure_count = failure_count + 1
            WHERE campaign_key = %s
            """,
            (threshold, campaign_key),
        )
        if cursor.rowcount != 1:
            raise RuntimeError(
                f"WhatsApp failover state row is missing for {campaign_key!r}"
            )
    mysql_conn.commit()
    return get_wa_failover_state(mysql_conn, campaign_key)


def get_whatsapp_account(mysql_conn, campaign_key, primary, failover):
    state = get_wa_failover_state(mysql_conn, campaign_key)
    if not state["failover_active"]:
        return {**primary, "is_failover": False}

    missing = [
        name
        for name, value in (
            ("api_url", failover.get("api_url")),
            ("api_key", failover.get("api_key")),
            ("template_id", failover.get("template_id")),
        )
        if not value
    ]
    if missing:
        raise WhatsAppFailoverConfigurationError(
            "WhatsApp failover is active but backup configuration is missing: "
            + ", ".join(missing)
        )
    return {**failover, "is_failover": True}


def is_wa_failover_error(exc):
    return (
        isinstance(exc, WhatsAppAPIError)
        and exc.status_code == 422
        and str(exc.response_body.get("code")) == "1353"
    )


def post_whatsapp_message(api_url, api_key, payload, timeout=30):
    response = requests.post(
        api_url,
        json=payload,
        headers={"api_key": api_key, "Content-Type": "application/json"},
        timeout=timeout,
    )
    try:
        body = response.json() if response.text else {}
    except json.JSONDecodeError:
        body = {}
    if response.status_code != 200:
        raise WhatsAppAPIError(
            f"HTTP {response.status_code}: {response.text}",
            response.status_code,
            body if isinstance(body, dict) else {},
        )
    if body and (
        not isinstance(body, dict)
        or body.get("status") not in (True, "true", "success")
    ):
        raise WhatsAppAPIError(
            f"WA API rejected message: {response.text}",
            response.status_code,
            body if isinstance(body, dict) else {},
        )
    return body if body else {"http_status": response.status_code}


def send_whatsapp_with_failover(
    mysql_conn,
    campaign_key,
    payload,
    primary,
    failover,
    threshold=WA_FAILOVER_THRESHOLD,
):
    account = get_whatsapp_account(mysql_conn, campaign_key, primary, failover)
    outbound_payload = {**payload, "template": account["template_id"]}
    try:
        result = post_whatsapp_message(
            account["api_url"], account["api_key"], outbound_payload
        )
    except WhatsAppAPIError as exc:
        if not account["is_failover"] and is_wa_failover_error(exc):
            exc.failover_state = record_wa_failover_error(
                mysql_conn, campaign_key, threshold
            )
        raise
    record_wa_sent(mysql_conn, result)
    return result, account
