"""One-time: call Inly persona-profile API for every mobile in mf_users.

  POST {INLY_PERSONA_API_URL}
  Body: {"mobile": "<10 digits>", "apitoken": ..., "apisecret": ...}

Credentials come from .env (INLY_API_TOKEN, INLY_API_SECRET, INLY_PERSONA_API_URL).

Every result is appended as one JSON line to inly_persona_profile_results.jsonl:
  {"user_id", "mobile", "http_status", "ok", "response", "error", "fetched_at"}

The script is resumable: re-running skips users whose last attempt was a
final outcome (HTTP 2xx, or 4xx other than 429). Use --retry-failed to
re-attempt network errors / 429 / 5xx rows as well as the rest.

Examples:
  python3 inly_persona_profile.py --user-id 1            # single test call
  python3 inly_persona_profile.py --limit 20 --dry-run   # list who would be called
  python3 inly_persona_profile.py --workers 5            # full run
  python3 inly_persona_profile.py --workers 5 --retry-failed
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import pymysql

from config import db_config
from mf_user_crypto import sql_aes_decrypt

MYSQL_CONFIG = db_config()

INLY_PERSONA_API_URL = os.getenv(
    "INLY_PERSONA_API_URL", "https://inly-api.appkhichadi.com/api/persona-profile"
)
INLY_API_TOKEN = os.getenv("INLY_API_TOKEN")
INLY_API_SECRET = os.getenv("INLY_API_SECRET")

RESULTS_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "inly_persona_profile_results.jsonl"
)
REQUEST_TIMEOUT_SECONDS = 30
MAX_ATTEMPTS = 3
BACKOFF_SECONDS = 2
PROGRESS_EVERY = 100

_write_lock = threading.Lock()

USERS_QUERY_TEMPLATE = """
SELECT u.id AS user_id, {mobile_col}
FROM mf_users AS u
WHERE u.mobile IS NOT NULL
  {user_filter}
ORDER BY u.id
"""


def require_config():
    missing = [
        name
        for name, value in (
            ("INLY_API_TOKEN", INLY_API_TOKEN),
            ("INLY_API_SECRET", INLY_API_SECRET),
        )
        if not value
    ]
    if missing:
        raise RuntimeError("Inly config missing. Set in .env: " + ", ".join(missing))


def normalize_phone(mobile):
    digits = re.sub(r"\D", "", str(mobile or ""))
    last10 = digits[-10:]
    if not re.fullmatch(r"[6-9]\d{9}", last10):
        return None
    return last10


def fetch_users(user_id=None):
    user_filter = "AND u.id = %s" if user_id else ""
    query = USERS_QUERY_TEMPLATE.format(
        mobile_col=sql_aes_decrypt("u.mobile", "mobile"),
        user_filter=user_filter,
    )
    params = (user_id,) if user_id else ()
    conn = pymysql.connect(**MYSQL_CONFIG)
    try:
        with conn.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.fetchall()
    finally:
        conn.close()


def is_final_result(record):
    """Final = do not retry by default (2xx, or 4xx other than 429)."""
    status = record.get("http_status")
    if status is None:
        return False
    return 200 <= status < 300 or (400 <= status < 500 and status != 429)


def load_done_user_ids(retry_failed):
    """user_ids already handled. Later lines override earlier ones."""
    last_by_user = {}
    if not os.path.exists(RESULTS_FILE):
        return set()
    with open(RESULTS_FILE, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            last_by_user[record.get("user_id")] = record
    if retry_failed:
        return {
            uid
            for uid, rec in last_by_user.items()
            if rec.get("ok")
        }
    return {uid for uid, rec in last_by_user.items() if is_final_result(rec)}


def call_persona_profile(mobile):
    """Returns (http_status|None, parsed_response|None, error|None)."""
    payload = json.dumps(
        {
            "mobile": mobile,
            "apitoken": INLY_API_TOKEN,
            "apisecret": INLY_API_SECRET,
        }
    ).encode("utf-8")
    headers = {"Content-Type": "application/json", "Accept": "application/json"}

    last_error = None
    last_status = None
    last_body = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        request = urllib.request.Request(
            INLY_PERSONA_API_URL, data=payload, headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(
                request, timeout=REQUEST_TIMEOUT_SECONDS
            ) as response:
                status = response.status
                raw = response.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            status = exc.code
            raw = exc.read().decode("utf-8", errors="replace")
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            last_status, last_body = None, None
            if attempt < MAX_ATTEMPTS:
                time.sleep(BACKOFF_SECONDS * attempt)
            continue

        try:
            body = json.loads(raw) if raw.strip() else None
        except json.JSONDecodeError:
            body = {"raw": raw[:2000]}

        # Retry only on rate limit / server errors.
        if status == 429 or status >= 500:
            last_status, last_body, last_error = status, body, f"HTTP {status}"
            if attempt < MAX_ATTEMPTS:
                time.sleep(BACKOFF_SECONDS * attempt)
            continue
        return status, body, None

    return last_status, last_body, last_error


def process_user(row):
    user_id = int(row["user_id"])
    mobile = normalize_phone(row.get("mobile"))
    if not mobile:
        return {
            "user_id": user_id,
            "mobile": None,
            "http_status": None,
            "ok": False,
            "response": None,
            "error": "invalid_mobile",
            "skipped_invalid": True,
            "fetched_at": datetime.now().isoformat(timespec="seconds"),
        }

    status, body, error = call_persona_profile(mobile)
    return {
        "user_id": user_id,
        "mobile": mobile,
        "http_status": status,
        "ok": status is not None and 200 <= status < 300,
        "response": body,
        "error": error,
        "fetched_at": datetime.now().isoformat(timespec="seconds"),
    }


def append_result(handle, record):
    line = json.dumps(record, ensure_ascii=False, default=str)
    with _write_lock:
        handle.write(line + "\n")
        handle.flush()


def parse_args():
    parser = argparse.ArgumentParser(
        description="One-time Inly persona-profile enrichment for mf_users mobiles"
    )
    parser.add_argument("--user-id", type=int, help="Only this mf_users.id")
    parser.add_argument("--limit", type=int, help="Process at most N pending users")
    parser.add_argument(
        "--workers", type=int, default=3, help="Parallel requests (default 3)"
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="Seconds each worker sleeps after a request (throttle)",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Also retry users whose previous attempt was not a 2xx",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="List pending users, no API calls"
    )
    return parser.parse_args()


def main():
    args = parse_args()
    if not args.dry_run:
        require_config()

    rows = fetch_users(user_id=args.user_id)
    print(f"mf_users rows with mobile: {len(rows)}")

    done = load_done_user_ids(args.retry_failed)
    seen_mobiles = set()
    pending = []
    skipped_invalid = 0
    skipped_dup = 0
    for row in rows:
        user_id = int(row["user_id"])
        if user_id in done:
            continue
        mobile = normalize_phone(row.get("mobile"))
        if not mobile:
            skipped_invalid += 1
            continue
        # Same number on multiple users -> call API once.
        if mobile in seen_mobiles:
            skipped_dup += 1
            continue
        seen_mobiles.add(mobile)
        pending.append({"user_id": user_id, "mobile": mobile})
        if args.limit and len(pending) >= args.limit:
            break

    print(
        f"Already done: {len(done)} | pending: {len(pending)} | "
        f"invalid mobile skipped: {skipped_invalid} | duplicate mobile skipped: {skipped_dup}"
    )

    if args.dry_run:
        for item in pending[:20]:
            print(f"  user_id={item['user_id']} mobile=******{item['mobile'][-4:]}")
        if len(pending) > 20:
            print(f"  ... and {len(pending) - 20} more")
        return 0
    if not pending:
        print("Nothing to do.")
        return 0

    ok_count = 0
    fail_count = 0
    processed = 0
    started = time.time()

    with open(RESULTS_FILE, "a", encoding="utf-8") as handle:

        def worker(item):
            record = process_user(item)
            if args.delay:
                time.sleep(args.delay)
            return record

        with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
            futures = [pool.submit(worker, item) for item in pending]
            try:
                for future in as_completed(futures):
                    record = future.result()
                    append_result(handle, record)
                    processed += 1
                    if record["ok"]:
                        ok_count += 1
                    else:
                        fail_count += 1
                    if args.user_id or processed % PROGRESS_EVERY == 0:
                        elapsed = time.time() - started
                        rate = processed / elapsed if elapsed else 0
                        print(
                            f"[{processed}/{len(pending)}] ok={ok_count} "
                            f"failed={fail_count} ({rate:.1f}/s)"
                        )
                    if args.user_id:
                        print(json.dumps(record, indent=2, ensure_ascii=False))
            except KeyboardInterrupt:
                print("\nInterrupted — cancelling pending requests (progress is saved).")
                for future in futures:
                    future.cancel()
                pool.shutdown(wait=False, cancel_futures=True)
                return 130

    print(f"Done. ok={ok_count} failed={fail_count} results -> {RESULTS_FILE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
