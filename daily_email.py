import argparse
import html
import re
import sys
from datetime import datetime, timedelta
from urllib.parse import urlsplit, urlunsplit

import pymysql
from pepipost.exceptions.api_exception import APIException
from pepipost.models.content import Content
from pepipost.models.email_struct import EmailStruct
from pepipost.models.mfrom import From
from pepipost.models.personalizations import Personalizations
from pepipost.models.send import Send
from pepipost.models.type_enum import TypeEnum
from pepipost.pepipost_client import PepipostClient

from config import PEPIPOST_API_KEY, PEPIPOST_FROM_EMAIL, PEPIPOST_FROM_NAME, db_config
from mf_user_crypto import sql_aes_decrypt

FROM_EMAIL = PEPIPOST_FROM_EMAIL
FROM_NAME = PEPIPOST_FROM_NAME
SUBJECT = "Your eligible loan offers from MoneyFatafat"
ALL_OFFERS_URL = "https://moneyfatafat.com/"

DB_CONFIG = db_config()


def set_welcome_mail_source(url):
    parts = urlsplit(url.strip())
    query = re.sub(
        r"(^|&)source=[^&#]*",
        r"\1source=welcome_mail",
        parts.query,
    )
    if not re.search(r"(^|&)source=", query):
        query = f"{query}&source=welcome_mail" if query else "source=welcome_mail"
    return urlunsplit(
        (parts.scheme, parts.netloc, parts.path, query, parts.fragment)
    )


def fetch_recent_eligible_offers():
    cutoff = datetime.now() - timedelta(minutes=1)
    conn = pymysql.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cursor:
            query = """
                SELECT
                    u.id AS user_id,
                    u.name,
                    {email_col},
                    bre.lender_id,
                    lender.lender_name,
                    lender.redirect_url
                FROM application_bre_logs AS bre
                INNER JOIN application_master AS am
                    ON am.id = bre.application_id
                INNER JOIN mf_users AS u
                    ON u.id = am.userid
                INNER JOIN mf_lenders AS lender
                    ON lender.id = bre.lender_id
                WHERE u.status = 1
                                    AND u.created >= %s
                  AND bre.created >= %s
                  AND (
                      bre.criteria_missed IS NULL
                      OR JSON_TYPE(bre.criteria_missed) = 'NULL'
                      OR JSON_LENGTH(bre.criteria_missed) = 0
                  )
                  AND lender.redirect_url IS NOT NULL
                  AND TRIM(lender.redirect_url) != ''
                """.format(email_col=sql_aes_decrypt("u.email", "email"))
            params = (cutoff, cutoff)
            print(cursor.mogrify(query, params))
            cursor.execute(query, params)
            return cursor.fetchall()
    finally:
        conn.close()


def get_eligible_recipients(eligible_offers):
    recipients_by_user = {}
    for offer in eligible_offers:
        email_address = (offer.get("email") or "").strip()
        if not email_address or "@" not in email_address:
            continue

        user_id = int(offer["user_id"])
        recipient = recipients_by_user.setdefault(
            user_id,
            {
                "user_id": user_id,
                "name": (offer.get("name") or "").strip() or "there",
                "email": email_address,
                "offers": [],
                "lender_ids": set(),
            },
        )
        lender_id = int(offer["lender_id"])
        if lender_id in recipient["lender_ids"]:
            continue
        recipient["lender_ids"].add(lender_id)
        recipient["offers"].append(
            {
                "lender_name": (offer.get("lender_name") or "Lender").strip(),
                "url": set_welcome_mail_source(offer["redirect_url"]),
            }
        )

    recipients = list(recipients_by_user.values())
    for recipient in recipients:
        recipient.pop("lender_ids")
        print(
            f"Eligible user id={recipient['user_id']}, "
            f"offers={len(recipient['offers'])}"
        )
    return recipients


def build_html_body(recipient):
    offer_links = "\n".join(
        "<li style='margin:0 0 12px;'>"
        f"<strong>{html.escape(offer['lender_name'])}</strong> &ndash; "
        f"<a href='{html.escape(offer['url'], quote=True)}' "
        "style='color:#0F766E; font-weight:bold;'>Explore Offer</a></li>"
        for offer in recipient["offers"]
    )
    return (
        "<html><body style='margin:0; padding:0; background-color:#f3f6f9; "
        "font-family:Arial, sans-serif; line-height:1.6; color:#222;'>"
        "<table role='presentation' width='100%' cellspacing='0' cellpadding='0' "
        "border='0' style='background-color:#f3f6f9;'>"
        "<tr><td align='center' style='padding:24px 12px;'>"
        "<table role='presentation' width='100%' cellspacing='0' cellpadding='0' "
        "border='0' style='max-width:600px; background-color:#ffffff;'>"
        "<tr><td align='center' style='padding:28px; background-color:#ffffff; "
        "border-bottom:3px solid #0F766E;'>"
        "<table role='presentation' align='center' cellspacing='0' cellpadding='0' "
        "border='0'><tr>"
        "<td valign='middle' style='padding-right:10px;'>"
        "<table role='presentation' width='44' height='44' cellspacing='0' "
        "cellpadding='0' border='0' style='width:44px; height:44px; "
        "background-color:#0F766E; background-image:linear-gradient(135deg, "
        "#0F766E 0%, #115E59 100%); border-radius:12px; "
        "box-shadow:0 0 16px rgba(15,118,110,0.28);'>"
        "<tr><td align='center' valign='middle' style='color:#ffffff;'>"
        "<img src='https://moneyfatafat.com/logo-icon.svg' width='24' height='24' "
        "alt='MoneyFatafat' style='display:block; width:24px; height:24px; "
        "border:0; outline:none; text-decoration:none;'>"
        "</td></tr></table></td>"
        "<td valign='middle' align='left'>"
        "<p style='margin:0; color:#0F766E; font-family:Arial,sans-serif; "
        "font-size:24px; line-height:1.15; font-weight:900;'>Moneyfatafat</p>"
        "</td></tr></table>"
        "</td></tr>"
        "<tr><td style='padding:28px; font-size:15px;'>"
        f"<p style='margin:0 0 16px;'>Hello {html.escape(recipient['name'])},</p>"
        "<p style='margin:0 0 16px;'>Thank you for choosing MoneyFatafat!</p>"
        "<p style='margin:0 0 20px;'>Based on the information you shared with us, "
        "you may be eligible to explore loan offers from the following lending partners.</p>"
        "<h2 style='margin:0 0 10px; font-size:20px; color:#222;'>"
        "Explore Your Eligible Loan Offers</h2>"
        "<p style='margin:0 0 16px;'>We've brought your potential loan options together "
        "in one place, making it easier for you to explore and choose an offer that "
        "suits your needs.</p>"
        "<p style='margin:0 0 8px;'><strong>Your lending partners:</strong></p>"
        f"<ul style='margin:0 0 24px; padding-left:22px;'>{offer_links}</ul>"
        "<h2 style='margin:0 0 10px; font-size:20px; color:#222;'>What's Next?</h2>"
        "<ol style='margin:0 0 24px; padding-left:22px;'>"
        "<li style='margin:0 0 8px;'><strong>Explore</strong> &ndash; Click on a "
        "lending partner to view its offer.</li>"
        "<li style='margin:0 0 8px;'><strong>Review</strong> &ndash; Check the "
        "eligibility requirements, interest rate and applicable charges.</li>"
        "<li style='margin:0 0 8px;'><strong>Apply</strong> &ndash; Choose an offer "
        "that works for you and continue directly with the lender.</li></ol>"
        "<p style='margin:0 0 24px; text-align:center;'>"
        f"<a href='{html.escape(ALL_OFFERS_URL, quote=True)}' "
        "style='display:inline-block; padding:12px 24px; background-color:#0F766E; "
        "color:#ffffff; text-decoration:none; font-weight:bold;'>"
        "View All Loan Offers</a></p>"
        "<p style='margin:0 0 18px;'>We're glad to be a part of your financial journey. "
        "Thank you for trusting MoneyFatafat!</p>"
        "<p style='margin:0 0 22px;'>Warm regards,<br><strong>Team MoneyFatafat</strong></p>"
        "<hr style='border:0; border-top:1px solid #dddddd; margin:0 0 16px;'>"
        "<p style='margin:0; color:#666666; font-size:12px; line-height:1.5;'>"
        "<em>Please note: Eligibility is indicative and does not guarantee loan approval. "
        "Final approval, loan amount, interest rate and other terms are subject to the "
        "respective lender's assessment and policies. MoneyFatafat is a loan aggregator "
        "platform, not a direct lender.</em></p>"
        "</td></tr></table></td></tr></table></body></html>"
    )


def build_send_request(recipient, subject, xapiheader=None):
    body = Send()
    body.mfrom = From()
    body.mfrom.email = FROM_EMAIL
    body.mfrom.name = FROM_NAME
    body.subject = subject

    body.content = [Content()]
    body.content[0].mtype = TypeEnum.HTML
    body.content[0].value = build_html_body(recipient)

    personalization = Personalizations()
    personalization.to = []
    email_recipient = EmailStruct()
    email_recipient.email = recipient["email"]
    email_recipient.name = recipient["name"]
    personalization.to.append(email_recipient)
    personalization.token_to = xapiheader or f"WELCM-{datetime.now().strftime('%d-%m-%Y')}"
    body.personalizations = [personalization]
    body.tags = ["MoneyFatafat", "EligibleLenderOffers"]
    return body


def send_email_via_pepipost(recipient, subject,xapiheader=None):
    client = PepipostClient(PEPIPOST_API_KEY)
    mail_send_controller = client.mail_send
    xapiheader = f"WELCM-{datetime.now().strftime('%d-%m-%Y')}"
    body = build_send_request(recipient, subject, xapiheader=xapiheader)
    return mail_send_controller.create_generatethemailsendrequest(body)


def send_eligible_lender_emails(argv=None):
    parser = argparse.ArgumentParser(
        description="Email users with recently eligible lender offers"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview eligible recipients and lender links without sending",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Maximum number of recipients (0 = no limit)",
    )
    parser.add_argument(
        "--test-email",
        help="Send one eligible user's offer email to this address instead",
    )
    args = parser.parse_args(argv)
    if args.limit < 0:
        parser.error("--limit must be >= 0")
    if args.test_email and "@" not in args.test_email:
        parser.error("--test-email must be a valid email address")

    eligible_offers = fetch_recent_eligible_offers()
    recipients = get_eligible_recipients(eligible_offers)

    if args.test_email:
        recipients = recipients[:1]
        if recipients:
            recipients[0]["email"] = args.test_email.strip()
    elif args.limit:
        recipients = recipients[: args.limit]

    if not recipients:
        print("No recently eligible users with lender links. Email not sent.")
        return []

    if args.dry_run:
        print("DRY RUN — no emails will be sent:")
        for recipient in recipients:
            html_body = build_html_body(recipient)
            print(
                f"  user_id={recipient['user_id']} | "
                f"email={recipient['email']} | "
                f"offers={len(recipient['offers'])} | "
                f"html_chars={len(html_body)}"
            )
            for offer in recipient["offers"]:
                print(f"    {offer['lender_name']}: {offer['url']}")
        return []

    sent_recipients = []
    for recipient in recipients:
        print(f"Sending eligible lender offers to {recipient['email']}...")
        try:
            xapiheader = f"WELCM-{datetime.now().strftime('%d-%m-%Y')}"
            result = send_email_via_pepipost(recipient, SUBJECT, xapiheader)
        except APIException as exc:
            raise RuntimeError(
                f"Pepipost API error for {recipient['email']}: {exc}"
            ) from exc

        print(f"Email sent successfully to {recipient['email']}: {result}")
        sent_recipients.append(recipient["email"])

    return sent_recipients


if __name__ == "__main__":
    try:
        send_eligible_lender_emails()
    except Exception as exc:
        print(f"Failed to send email: {exc}", file=sys.stderr)
        sys.exit(1)
