import os

import pymysql
from dotenv import load_dotenv

load_dotenv()


def _env(key, default=None):
    return os.getenv(key, default)


def _env_int(key, default):
    return int(os.getenv(key, str(default)))


def _env_list(key, default=""):
    raw = os.getenv(key, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


DB_HOST = _env("DB_HOST", "172.31.41.11")
DB_USER = _env("DB_USER", "profuse")
DB_PASSWORD = _env("DB_PASSWORD")
DB_NAME = _env("DB_NAME", "mf")
PP_DB_NAME = _env("PP_DB_NAME", "policy_pilot")
MYSQL_PORT = _env_int("MYSQL_PORT", 3306)

CLICKHOUSE_HOST = _env("CLICKHOUSE_HOST", "172.31.9.40")
CLICKHOUSE_PORT = _env_int("CLICKHOUSE_PORT", 8123)
CLICKHOUSE_USER = _env("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = _env("CLICKHOUSE_PASSWORD")
CLICKHOUSE_DATABASE = _env("CLICKHOUSE_DATABASE", "mf")

AWS_ACCESS_KEY_ID = _env("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = _env("AWS_SECRET_ACCESS_KEY")
AWS_REGION = _env("AWS_REGION", "ap-south-1")

S3_BUCKET_SCHEMA_BACKUPS = _env("S3_BUCKET_SCHEMA_BACKUPS")
S3_BUCKET_LENDER_REPORTS = _env("S3_BUCKET_LENDER_REPORTS")

SMTP_HOST = _env("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT = _env_int("SMTP_PORT", 587)
SMTP_USER = _env("SMTP_USER")
SMTP_PASSWORD = _env("SMTP_PASSWORD")
SMTP_FROM = _env("SMTP_FROM", SMTP_USER)

PEPIPOST_API_KEY = _env("PEPIPOST_API_KEY")
PEPIPOST_FROM_EMAIL = _env("PEPIPOST_FROM_EMAIL", "info@moneyfatafat.com")
PEPIPOST_FROM_NAME = _env("PEPIPOST_FROM_NAME", "MoneyFatafat")
# Pepipost / Netcore Email API — Fetch Event Logs
# Docs: https://cpaasdocs.netcorecloud.com/docs/pepipost-api/20c2883924165-fetch-event-logs
#       https://emaildocs.netcorecloud.com/reference/logs
PEPIPOST_EVENTS_BASE_URL = (
    _env("PEPIPOST_EVENTS_BASE_URL") or "https://emailapi.netcorecloud.net/v5.1"
).rstrip("/")
PEPIPOST_EVENTS_PATH = _env("PEPIPOST_EVENTS_PATH", "/events")
PEPIPOST_EVENTS_API_URL = _env("PEPIPOST_EVENTS_API_URL") or (
    f"{PEPIPOST_EVENTS_BASE_URL}{PEPIPOST_EVENTS_PATH}"
)
PEPIPOST_EVENTS_LIMIT = _env_int("PEPIPOST_EVENTS_LIMIT", 1000)
PEPIPOST_EVENTS_LOOKBACK_DAYS = _env_int("PEPIPOST_EVENTS_LOOKBACK_DAYS", 7)
# Netcore events pages can be slow; raise if reads keep timing out.
PEPIPOST_EVENTS_TIMEOUT = _env_int("PEPIPOST_EVENTS_TIMEOUT", 180)
PEPIPOST_EVENTS_RETRIES = _env_int("PEPIPOST_EVENTS_RETRIES", 3)

MPOKKET_API_KEY = _env("MPOKKET_API_KEY")
MPOKKET_API_BASE = _env(
    "MPOKKET_API_BASE",
    "https://api.mpkt.in/acquisition-affiliate/v1/user",
)

MMB_API_KEY = _env(
    "MMB_API_KEY",
    "3a6210cc-e98e-446b-995f-c700d23c699f",
)
MMB_MERCHANT_ID = _env(
    "MMB_MERCHANT_ID",
    "069d367f-8eda-4e4e-a911-de4ef38963a8",
)
MMB_API_URL = _env(
    "MMB_API_URL",
    "https://mm-app-backend.mymoneybazaar.com/api/merchant/lead_details/",
)

# CASHe Status API (checksum matches mf-api cashe.controller.js)
CASHE_BASE_URL = (
    _env("CASHE_BASE_URL") or "https://partners.cashe.co.in"
).rstrip("/")
CASHE_PARTNER_NAME = _env("CASHE_PARTNER_NAME", "Profuses_API")
CASHE_CHECKSUM_SECRET = _env("CASHE_CHECKSUM_SECRET")
CASHE_STATUS_PATH = _env("CASHE_STATUS_PATH", "/partner/customer_status")
CASHE_STATUS_API_URL = _env("CASHE_STATUS_API_URL") or (
    f"{CASHE_BASE_URL}{CASHE_STATUS_PATH}"
)
CASHE_PREAPPROVAL_PATH = _env(
    "CASHE_PREAPPROVAL_PATH",
    "/report/getLoanApprovalDetails",
)
CASHE_PREAPPROVAL_API_URL = _env("CASHE_PREAPPROVAL_API_URL") or (
    f"{CASHE_BASE_URL}{CASHE_PREAPPROVAL_PATH}"
)
CASHE_LENDER_ID = _env_int("CASHE_LENDER_ID", 11)

# Toofan Loan Marketplace Aggregator Status API
# Guide: Marketplace_Aggregator_Integration_Guide.pdf — POST /status
# Auth: x-api-credential = base64(access_key:secret_key)
TOOFAN_BASE_URL = (
    _env("TOOFAN_BASE_URL")
    or "https://apilm.toofanloan.com/api/v1/marketplace/profuse"
).rstrip("/")
TOOFAN_ACCESS_KEY = _env(
    "TOOFAN_ACCESS_KEY",
    "pk_23915370505A7BEEF2F35D1D456C693C",
)
# Raw sk_… secret, OR the full base64(access:secret) credential string.
TOOFAN_SECRET_KEY = _env(
    "TOOFAN_SECRET_KEY",
    "cGtfMjM5MTUzNzA1MDVBN0JFRUYyRjM1RDFENDU2QzY5M0M6c2tfZDc2ZTc4Y2JjY2VkYTMwOWRkMzhkMzlkMmVjNGExNGFjMDY2YmFmOWJlMzIzZjNmZjE1NDUxM2NlNWJjZjYwMg==",
)
TOOFAN_API_CREDENTIAL = _env("TOOFAN_API_CREDENTIAL", "")
TOOFAN_STATUS_PATH = _env("TOOFAN_STATUS_PATH", "/status")
TOOFAN_STATUS_API_URL = _env("TOOFAN_STATUS_API_URL") or (
    f"{TOOFAN_BASE_URL}{TOOFAN_STATUS_PATH}"
)
# Override if mf_lenders.id differs; otherwise script resolves by lender_name.
TOOFAN_LENDER_ID = _env("TOOFAN_LENDER_ID")

# CreditSea DSA Status API (Status_API_Doc.pdf)
# POST /api/v1/dsa/get-loan-status — headers: apiKey, sourceId
CREDITSEA_BASE_URL = (
    _env("CREDITSEA_BASE_URL") or "https://backend.creditsea.com"
).rstrip("/")
CREDITSEA_STATUS_API_KEY = _env(
    "CREDITSEA_STATUS_API_KEY",
    "a7f3e9d2c8b4f6e1a9c3d7b2e5f8a1c4d6e9f2a7b3c8e1f4a9d2c7b5e8f1a3c6",
)
CREDITSEA_SOURCE_ID = _env("CREDITSEA_SOURCE_ID", "19345783")
CREDITSEA_STATUS_PATH = _env(
    "CREDITSEA_STATUS_PATH",
    "/api/v1/dsa/get-loan-status",
)
CREDITSEA_STATUS_API_URL = _env("CREDITSEA_STATUS_API_URL") or (
    f"{CREDITSEA_BASE_URL}{CREDITSEA_STATUS_PATH}"
)
CREDITSEA_LENDER_ID = _env_int("CREDITSEA_LENDER_ID", 12)

# Emergency Paisa Lead Status API (Ep_Lead_Status.pdf)
# GET /api/v1/open-partners/lead-status?leadid=…
# Headers: Authorization: Bearer <token>, Referer
EMERGENCY_PAISA_BASE_URL = (
    _env("EMERGENCY_PAISA_BASE_URL") or "https://journey.crmpaisa.com"
).rstrip("/")
EMERGENCY_PAISA_PARTNER_TOKEN = _env(
    "EMERGENCY_PAISA_PARTNER_TOKEN",
    "b565ec70a756d0492791c6ca41866e59417ba4592c5588d8747df8b389c25b8b",
)
EMERGENCY_PAISA_REFERER = _env(
    "EMERGENCY_PAISA_REFERER",
    "https://emergencypaisa.com",
)
EMERGENCY_PAISA_STATUS_PATH = _env(
    "EMERGENCY_PAISA_STATUS_PATH",
    "/api/v1/open-partners/lead-status",
)
EMERGENCY_PAISA_STATUS_API_URL = _env("EMERGENCY_PAISA_STATUS_API_URL") or (
    f"{EMERGENCY_PAISA_BASE_URL}{EMERGENCY_PAISA_STATUS_PATH}"
)
EMERGENCY_PAISA_LENDER_ID = _env_int("EMERGENCY_PAISA_LENDER_ID", 3)

# RupeeDhan Lead Status API
# GET /lead/status?mobile=… — header: x-api-key
RUPEEDHAN_BASE_URL = (
    _env("RUPEEDHAN_BASE_URL") or "https://api-backend.rupeedhan.com"
).rstrip("/")
RUPEEDHAN_API_KEY = _env(
    "RUPEEDHAN_API_KEY",
    "rd_partner_2d4c5703c3a055aa",
)
RUPEEDHAN_STATUS_PATH = _env("RUPEEDHAN_STATUS_PATH", "/lead/status")
RUPEEDHAN_STATUS_API_URL = _env("RUPEEDHAN_STATUS_API_URL") or (
    f"{RUPEEDHAN_BASE_URL}{RUPEEDHAN_STATUS_PATH}"
)
RUPEEDHAN_LENDER_ID = _env_int("RUPEEDHAN_LENDER_ID", 14)
RUPEEDHAN_PARTNER_ID = _env("RUPEEDHAN_PARTNER_ID", "Profuse")

# Turant Loan Lead Status API
# POST /partner/check-lead-status — header: X-Api-Key
# Body: partner_id, phone, pan
TURANT_BASE_URL = (
    _env("TURANT_BASE_URL") or "https://api.turantloan.com"
).rstrip("/")
TURANT_API_KEY = _env("TURANT_API_KEY")
TURANT_PARTNER_ID = _env("TURANT_PARTNER_ID", "affpf")
TURANT_STATUS_PATH = _env(
    "TURANT_STATUS_PATH",
    "/partner/check-lead-status",
)
TURANT_STATUS_API_URL = _env("TURANT_STATUS_API_URL") or (
    f"{TURANT_BASE_URL}{TURANT_STATUS_PATH}"
)
TURANT_LENDER_ID = _env_int("TURANT_LENDER_ID", 24)

# Ram Fincorp Status API (aligns with mf-api RAM_FINCORP_* env names)
RAMFINCORP_BASE_URL = (
    _env("RAM_FINCORP_BASE_URL")
    or _env("RAMFINCORP_BASE_URL")
    or "https://loans-api.ramfincorp.com"
).rstrip("/")
RAMFINCORP_STATUS_PATH = _env(
    "RAMFINCORP_STATUS_PATH",
    "/customers/check_ongoing_status",
)
RAMFINCORP_STATUS_API_URL = _env("RAMFINCORP_STATUS_API_URL") or (
    f"{RAMFINCORP_BASE_URL}{RAMFINCORP_STATUS_PATH}"
)
RAMFINCORP_BASIC_AUTH_TOKEN = _env("RAM_FINCORP_BASIC_AUTH_TOKEN") or _env(
    "RAMFINCORP_BASIC_AUTH_TOKEN",
    "UHJvZnVzZV85NDZiOTBjMTVkNWQzOWYyMzYzMzI2M2UxYmYyZDRlOToyNDhiZTM3OTNlMTU1ODg4YWI3ZDMzY2MyZWYzNzUzYTA2MTBjOTY2",
)
RAMFINCORP_BASIC_USER = _env(
    "RAMFINCORP_BASIC_USER",
    "Profuse_946b90c15d5d39f23633263e1bf2d4e9",
)
RAMFINCORP_BASIC_PASSWORD = _env(
    "RAMFINCORP_BASIC_PASSWORD",
    "248be3793e155888ab7d33cc2ef3753a0610c966",
)
RAMFINCORP_CLIENT_ID = (
    _env("RAM_FINCORP_CLIENT_ID")
    or _env("RAMFINCORP_CLIENT_ID")
    or "Profuse_946b90c15d5d39f23633263e1bf2d4e9"
)
RAMFINCORP_UTM_SOURCE = _env("RAMFINCORP_UTM_SOURCE", "Profuse")
# Status API.pdf sample cURL uses application/json on this endpoint.
# Prod /customers/check_ongoing_status accepts JSON + Basic; JOSE was returning 401.
# Set RAMFINCORP_USE_JOSE=1 only if the lender requires application/jose.
RAMFINCORP_USE_JOSE = _env("RAMFINCORP_USE_JOSE", "0").lower() in ("1", "true", "yes")
RAMFINCORP_PUBLIC_PEM_PATH = _env("RAMFINCORP_PUBLIC_PEM_PATH")
# Prod EC P-256 server public key (override via RAM_FINCORP_PUBLIC_KEY_PEM)
RAMFINCORP_DEFAULT_PUBLIC_KEY_PEM = """-----BEGIN PUBLIC KEY-----
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAElSiKv/y6LQtPDP4yosH3ppftoRiY
P3kmgVZ5nYamFlY0NnFpPhndXJ1KFWkygJvtgS+nPeOLZsjulXSDSSKTLA==
-----END PUBLIC KEY-----"""
_raw_pem = _env("RAM_FINCORP_PUBLIC_KEY_PEM") or _env("RAMFINCORP_PUBLIC_KEY_PEM")
if _raw_pem:
    _raw_pem = _raw_pem.strip()
    if (_raw_pem.startswith('"') and _raw_pem.endswith('"')) or (
        _raw_pem.startswith("'") and _raw_pem.endswith("'")
    ):
        _raw_pem = _raw_pem[1:-1]
    RAMFINCORP_PUBLIC_KEY_PEM = _raw_pem.replace("\\n", "\n")
else:
    RAMFINCORP_PUBLIC_KEY_PEM = RAMFINCORP_DEFAULT_PUBLIC_KEY_PEM
RAMFINCORP_JWE_TTL_SEC = int(
    _env("RAM_FINCORP_JWE_TTL_SEC") or _env("RAMFINCORP_JWE_TTL_SEC") or "300"
)

# Meta Conversions API (CAPI) — Success disbursal "Disbursed" events
META_PIXEL_ID = _env("META_PIXEL_ID") or _env("META_DATASET_ID")
META_DATASET_ID = _env("META_DATASET_ID") or META_PIXEL_ID
META_CAPI_ACCESS_TOKEN = _env("META_CAPI_ACCESS_TOKEN")
META_CAPI_TEST_EVENT_CODE = _env("META_CAPI_TEST_EVENT_CODE")
META_CAPI_API_VERSION = _env("META_CAPI_API_VERSION", "v21.0")
META_CAPI_ENABLED = _env("META_CAPI_ENABLED", "1").lower() in (
    "1",
    "true",
    "yes",
)

# Trackier Clicks Report API
# Docs: https://api-docs.trackier.io/docs/perf-admin-api-docs/e4a1e1388a249-clicks-report
TRACKIER_API_KEY = _env("TRACKIER_API_KEY")
TRACKIER_CLICKS_API_URL = _env(
    "TRACKIER_CLICKS_API_URL",
    "https://api.trackier.com/v2/reports/clicks",
)
# Comma-separated publisher IDs, e.g. "218,219"
TRACKIER_PUB_IDS = _env_list("TRACKIER_PUB_IDS")
TRACKIER_CLICKS_LOOKBACK_DAYS = _env_int("TRACKIER_CLICKS_LOOKBACK_DAYS", 2)
TRACKIER_TIMEZONE = _env("TRACKIER_TIMEZONE", "Asia/Kolkata")
TRACKIER_CLICKS_LIMIT = _env_int("TRACKIER_CLICKS_LIMIT", 5000)

# Legacy wa_reminder scripts used API_URL / API_KEY in .env
WA_API_URL = _env("WA_API_URL") or _env("API_URL")
WA_API_KEY = _env("WA_API_KEY") or _env("API_KEY")
WA_TEMPLATE_ID = _env("WA_TEMPLATE_ID")
WA_PLATFORM = _env("WA_PLATFORM")

# Whistle/Ananta (utilsapi.smsmsg.in): MPokket remarketing WABA
MPOKKET_WA_API_URL = _env("MPOKKET_WA_API_URL") or WA_API_URL
MPOKKET_WA_API_KEY = _env("MPOKKET_WA_API_KEY") or WA_API_KEY
# Platform ID is WABA-specific — do not fall back to WA_PLATFORM
MPOKKET_WA_PLATFORM = _env("MPOKKET_WA_PLATFORM")
MPOKKET_WA_TEMPLATE_ID = _env(
    "MPOKKET_WA_TEMPLATE_ID",
    "1341052670909718",
)
# Set to 1 to send via Moneyfatafat WA_API_KEY (if template lives on that WABA)
MPOKKET_WA_USE_MF_CREDENTIALS = _env("MPOKKET_WA_USE_MF_CREDENTIALS", "").lower() in (
    "1",
    "true",
    "yes",
)


def mpokket_wa_settings():
    if MPOKKET_WA_USE_MF_CREDENTIALS:
        return WA_API_URL, WA_API_KEY, WA_PLATFORM
    return MPOKKET_WA_API_URL, MPOKKET_WA_API_KEY, MPOKKET_WA_PLATFORM


def require_wa_config(api_url=None, api_key=None, platform=None, require_platform=False):
    missing = []
    if not (api_url or WA_API_URL):
        missing.append("WA_API_URL (or legacy API_URL)")
    if not (api_key or WA_API_KEY):
        missing.append("WA_API_KEY (or legacy API_KEY)")
    if require_platform and not platform:
        missing.append("MPOKKET_WA_PLATFORM (or WA_PLATFORM)")
    if missing:
        raise RuntimeError(
            "WhatsApp API not configured. Set in .env: " + ", ".join(missing)
        )

MF_REPORT_EMAIL_TO = _env_list("MF_REPORT_EMAIL_TO")
PP_REPORT_EMAIL_TO = _env_list("PP_REPORT_EMAIL_TO")
DISBURSAL_ALERT_EMAIL_TO = _env_list("DISBURSAL_ALERT_EMAIL_TO")

MF_REPORT_PDF_PATH = _env("MF_REPORT_PDF_PATH", "/var/moneyfatafat_daily_report.pdf")
PP_REPORT_PDF_PATH = _env("PP_REPORT_PDF_PATH", "/var/policypilot_daily_report.pdf")


def db_config(database=None, autocommit=None):
    config = {
        "host": DB_HOST,
        "user": DB_USER,
        "password": DB_PASSWORD,
        "database": database or DB_NAME,
        "cursorclass": pymysql.cursors.DictCursor,
    }
    if autocommit is not None:
        config["autocommit"] = autocommit
    return config


# mf_users.mobile / email / pan are AES_ENCRYPT'd at rest (MySQL).
MF_USERS_AES_KEY = _env("MF_USERS_AES_KEY", "tripleseven7")

#Fastsalary lead status api details
FASTSALARY_BASE_URL =(_env("FASTSALARY_BASE_URL")
    or "https://apilm.fastsalary.com/api/v1/marketplace/profuse"
).rstrip("/")
FASTSALARY_STATUS_PATH = _env("FASTSALARY_STATUS_PATH", "/status")
FASTSALARY_API_CREDENTIAL= _env("FASTSALARY_API_CREDENTIAL","cGtfQ0EyOUJCNTVCNDAwNkI3RDY5RDVGQUNGQkE5MzlFNEI6c2tfMzIwMDhhN2Y2MGEwZGJmYzk1MGUzMGNlMzQwN2Q3YzUzYzNjYWJmMWUyODNmMjc2NTcyYzMwOWU2ZmQwZDBkZg==")
FASTSALARY_STATUS_API_URL = _env("FASTSALARY_STATUS_API_URL") or (
    f"{FASTSALARY_BASE_URL}{FASTSALARY_STATUS_PATH}"
)
# Override if mf_lenders.id differs; otherwise script resolves by lender_name.
FASTSALARY_LENDER_ID = _env("FASTSALARY_LENDER_ID",30)

#Fastrupees lead status api details
FAST_RUPEES_BASE_URL = _env("FAST_RUPEES_BASE_URL") or "https://apilm.fastrupees.com/api/v1/marketplace/profuse"
FAST_RUPEES_STATUS_PATH = _env("FAST_RUPEES_STATUS_PATH", "/status")
FAST_RUPEES_API_CREDENTIAL = _env("FAST_RUPEES_API_CREDENTIAL","cGtfMjYwQkQxOEVBNTA4MzcxRDVBM0E4M0U1RTU0M0I2Njg6c2tfMzg5NTA3YjdiNTNkMjBmNzRjYTQzM2U0MjA3YmI1NjdlZWQ5YTBkMmRmZmJjNjgyNDRiMjRiOTk4ZTBhYzNiNA==")
FAST_RUPEES_STATUS_API_URL = _env("FAST_RUPEES_STATUS_API_URL") or (
    f"{FAST_RUPEES_BASE_URL}{FAST_RUPEES_STATUS_PATH}"
)
# Override if mf_lenders.id differs; otherwise script resolves by lender_name.
FAST_RUPEES_LENDER_ID = _env("FAST_RUPEES_LENDER_ID",20)

# CallMe Loan lead status API details
CALLME_LOAN_BASE_URL = _env("CALLME_LOAN_BASE_URL", "") or "https://ydopy.com/cmlext"
CALLME_LOAN_STATUS_PATH = _env("CALLME_LOAN_STATUS_PATH", "/api/lead/status")
CALLME_LOAN_API_KEY = _env("CALLME_LOAN_API_KEY", "qWuiEVyJ44qVQnOXGAECU-BnhtYrmNZ5tXu1DyLoO5Y")
CALLME_LOAN_STATUS_API_URL = _env("CALLME_LOAN_STATUS_API_URL") or (
    f"{CALLME_LOAN_BASE_URL}{CALLME_LOAN_STATUS_PATH}"
)
CALLME_LOAN_LENDER_ID = _env("CALLME_LOAN_LENDER_ID",35)

# PaySalaryLoan lead status API details
PAYSALARY_LOAN_BASE_URL = _env("PAYSALARY_LOAN_BASE_URL", "") or "https://be-lms.paysalaryloan.com/profuse"
PAYSALARY_LOAN_PARTNER = _env("PAYSALARY_LOAN_PARTNER", "MONEYFATAFAT")
PAYSALARY_LOAN_API_KEY = _env("PAYSALARY_LOAN_API_KEY", "pk_8Qi6oIj4TRjrLSFNjXB38tYq")
PAYSALARY_LOAN_ACCESS_KEY = _env("PAYSALARY_LOAN_ACCESS_KEY", "ak_tjN0Uymz0Lpee5vchKPz_0Sv")
PAYSALARY_LOAN_SECRET = _env("PAYSALARY_LOAN_SECRET", "sk_Zywi0GReapUL-63_9BiWKKFFJqb-lBHyRHvK7x7-pD8")

PAYSALARY_LOAN_LENDER_ID = _env("PAYSALARY_LOAN_LENDER_ID",36)

#Kreditbuddha lead status api details
KREDITBUDDHA_BASE_URL = _env("KREDITBUDDHA_BASE_URL") or "https://partner-api.kreditbuddha.com/api/v1"
KREDITBUDDHA_STATUS_PATH = _env("KREDITBUDDHA_STATUS_PATH", "/leads/get-lead-status")
KREDITBUDDHA_API_KEY = _env("KREDITBUDDHA_API_KEY","fb52408aee58d48d76a03a2dbadc606392bf26c1")
KREDITBUDDHA_LEADS_USERNAME = _env("KREDITBUDDHA_LEADS_USERNAME","PROFUSE_LEADS_BLS")
KREDITBUDDHA_STATUS_API_URL = _env("KREDITBUDDHA_STATUS_API_URL") or (
    f"{KREDITBUDDHA_BASE_URL}{KREDITBUDDHA_STATUS_PATH}"
)

KREDITBUDDHA_LENDER_ID = _env("KREDITBUDDHA_LENDER_ID", 32)

# RuleMudra lead status API details
RULEMUDRA_BASE_URL = _env("RULEMUDRA_BASE_URL") or "https://api-backend-web.rulemudra.com/partner/v1"
RULEMUDRA_API_KEY = _env("RULEMUDRA_API_KEY","rm_live_9c052f090a1e705d30f6f14f5e4cf8e5")
RULEMUDRA_LENDER_ID = _env("RULEMUDRA_LENDER_ID")

# Salarytopup lead status API details
SALARYTOPUP_BASE_URL = _env("SALARYTOPUP_BASE_URL") or ""
SALARYTOPUP_PARTNER_USERNAME= _env("SALARYTOPUP_PARTNER_USERNAME") or ""
SALARYTOPUP_PARTNER_API_KEY = _env("SALARYTOPUP_PARTNER_API_KEY", "")
SALARYTOPUP_STATUS_PATH = _env("SALARYTOPUP_STATUS_PATH", "/v1/check-lead-status")
SALARYTOPUP_STATUS_API_URL = _env("SALARYTOPUP_STATUS_API_URL") or (
    f"{SALARYTOPUP_BASE_URL}{SALARYTOPUP_STATUS_PATH}"  
)
SALARYTOPUP_LENDER_ID = _env("SALARYTOPUP_LENDER_ID",4)

#Urjape lead status api details
URJAPE_BASE_URL =(_env("URJAPE_BASE_URL")
    or "https://apilm.urjape.com/api/v1/marketplace/profuse"
).rstrip("/")
URJAPE_STATUS_PATH = _env("URJAPE_STATUS_PATH", "/status")
URJAPE_API_CREDENTIAL= _env("URJAPE_API_CREDENTIAL","cGtfQjJCNUI5RTFENDdDMDkwQzM5RkVFMzQ4RERDNkU5NjM6c2tfMWE3NDQzMTA5ZmZlMGJmNGY5OTM5YzE1OTg2NDI4MzRmYjcyOGQxNTY0NTFmYTQ4NGZlNGZlOTRkOWE4YzE5Ng==")
URJAPE_STATUS_API_URL = _env("URJAPE_STATUS_API_URL") or (
    f"{URJAPE_BASE_URL}{URJAPE_STATUS_PATH}"
)
# Override if mf_lenders.id differs; otherwise script resolves by lender_name.
URJAPE_LENDER_ID = _env("URJAPE_LENDER_ID",39)


