"""One-time: fetch Inly persona-profile for every mobile in mf_users and store it
in mf_user_persona.

For each mf_users mobile the Inly persona-profile API is called:
  - {"success": false, "code": "USER_NOT_FOUND", ...}  -> nothing is stored, loop continues
  - persona details returned                           -> row upserted into mf_user_persona
  - any other failure (network / 5xx / other error)    -> nothing stored, counted as failed
                                                          (picked up again on the next run)

Table (auto-created, see CREATE_TABLE_SQL):
  mf_user_persona(id, user_id UNIQUE, persona_json JSON, created_at, updated_at)

Credentials come from .env (same keys as inly_persona_profile.py):
  INLY_API_TOKEN, INLY_API_SECRET, [INLY_PERSONA_API_URL]

Resumable: users already in mf_user_persona, and users previously confirmed
USER_NOT_FOUND (tracked in inly_persona_not_found.txt), are skipped.
Use --refresh to re-call everyone.

Examples:
  python3 inly_persona_to_db.py --create-table-only
  python3 inly_persona_to_db.py --user-id 1                # single test call
  python3 inly_persona_to_db.py --limit 20 --dry-run       # who would be called
  python3 inly_persona_to_db.py --workers 5                # full run
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import pymysql

import inly_persona_profile as inly
from config import db_config

NOT_FOUND_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "inly_persona_not_found.txt"
)
PROGRESS_EVERY = 100

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS mf_user_persona (
    id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    user_id       INT NOT NULL,
    persona_json  JSON NOT NULL,
    created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_mf_user_persona_user_id (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

UPSERT_SQL = """
INSERT INTO mf_user_persona (user_id, persona_json, created_at, updated_at)
VALUES (%s, %s, NOW(), NOW())
ON DUPLICATE KEY UPDATE
    persona_json = VALUES(persona_json),
    updated_at   = NOW()
"""


def classify(status, body):
    """Returns 'found' | 'not_found' | 'error'."""
    if isinstance(body, dict) and body.get("code") == "USER_NOT_FOUND":
        return "not_found"
    if (
        status is not None
        and 200 <= status < 300
        and isinstance(body, dict)
        and body
        and body.get("success") is not False
    ):
        return "found"
    return "error"


def fetch_persona(item):
    status, body, error = inly.call_persona_profile(item["mobile"])
    return item, classify(status, body), status, body, error


def load_not_found_ids():
    if not os.path.exists(NOT_FOUND_FILE):
        return set()
    with open(NOT_FOUND_FILE, "r", encoding="utf-8") as handle:
        return {int(line) for line in handle if line.strip().isdigit()}


def load_existing_persona_ids(conn):
    with conn.cursor() as cursor:
        cursor.execute("SELECT user_id FROM mf_user_persona")
        return {int(row["user_id"]) for row in cursor.fetchall()}


def parse_args():
    parser = argparse.ArgumentParser(
        description="One-time Inly persona-profile -> mf_user_persona loader"
    )
    parser.add_argument("--user-id", type=int, help="Only this mf_users.id")
    parser.add_argument(
        "--user-ids",
        help="Comma-separated mf_users.id list (implies --refresh for these users)",
    )
    parser.add_argument("--limit", type=int, help="Process at most N pending mobiles")
    parser.add_argument(
        "--workers", type=int, default=3, help="Parallel API requests (default 3)"
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="Seconds each worker sleeps after a request (throttle)",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Re-call users already stored / previously USER_NOT_FOUND",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="List pending users, no API calls"
    )
    parser.add_argument(
        "--create-table-only",
        action="store_true",
        help="Create mf_user_persona and exit",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    conn = pymysql.connect(**db_config())
    try:
        with conn.cursor() as cursor:
            cursor.execute(CREATE_TABLE_SQL)
        conn.commit()
        print("mf_user_persona: table ready")
        if args.create_table_only:
            return 0

        if not args.dry_run:
            inly.require_config()

        if args.user_ids:
            ids = sorted({int(x) for x in args.user_ids.replace(" ", "").split(",") if x})
            args.refresh = True
            placeholders = ", ".join(["%s"] * len(ids))
            query = inly.USERS_QUERY_TEMPLATE.format(
                mobile_col=inly.sql_aes_decrypt("u.mobile", "mobile"),
                user_filter=f"AND u.id IN ({placeholders})",
            )
            with conn.cursor() as cursor:
                cursor.execute(query, tuple(ids))
                rows = cursor.fetchall()
        else:
            rows = inly.fetch_users(user_id=args.user_id)
        print(f"mf_users rows with mobile: {len(rows)}")

        done_ids = set() if args.refresh else load_existing_persona_ids(conn)
        not_found_ids = set() if args.refresh else load_not_found_ids()

        # mobile -> [user_ids]; the same number on several users costs one API call.
        users_by_mobile = {}
        skipped_invalid = 0
        skipped_done = 0
        for row in rows:
            user_id = int(row["user_id"])
            if user_id in done_ids or user_id in not_found_ids:
                skipped_done += 1
                continue
            mobile = inly.normalize_phone(row.get("mobile"))
            if not mobile:
                skipped_invalid += 1
                continue
            users_by_mobile.setdefault(mobile, []).append(user_id)

        pending = [
            {"mobile": mobile, "user_ids": user_ids}
            for mobile, user_ids in users_by_mobile.items()
        ]
        if args.limit:
            pending = pending[: args.limit]

        print(
            f"pending mobiles: {len(pending)} | already handled: {skipped_done} | "
            f"invalid mobile: {skipped_invalid}"
        )

        if args.dry_run:
            for item in pending[:20]:
                print(
                    f"  user_ids={item['user_ids']} mobile=******{item['mobile'][-4:]}"
                )
            if len(pending) > 20:
                print(f"  ... and {len(pending) - 20} more")
            return 0
        if not pending:
            print("Nothing to do.")
            return 0

        stored = not_found = failed = processed = 0
        error_samples = []
        started = time.time()

        def worker(item):
            result = fetch_persona(item)
            if args.delay:
                time.sleep(args.delay)
            return result

        with open(NOT_FOUND_FILE, "a", encoding="utf-8") as nf_handle:
            with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
                futures = [pool.submit(worker, item) for item in pending]
                try:
                    for future in as_completed(futures):
                        item, outcome, status, body, error = future.result()
                        processed += 1

                        if outcome == "found":
                            payload = json.dumps(body, ensure_ascii=False)
                            with conn.cursor() as cursor:
                                for user_id in item["user_ids"]:
                                    cursor.execute(UPSERT_SQL, (user_id, payload))
                            conn.commit()
                            stored += len(item["user_ids"])
                        elif outcome == "not_found":
                            # Nothing is stored; only remembered locally so a re-run
                            # does not hit the API for them again.
                            not_found += 1
                            for user_id in item["user_ids"]:
                                nf_handle.write(f"{user_id}\n")
                            nf_handle.flush()
                        else:
                            failed += 1
                            if len(error_samples) < 5:
                                error_samples.append(
                                    f"user_ids={item['user_ids']} http={status} "
                                    f"error={error} body={json.dumps(body)[:200]}"
                                )

                        if args.user_id or processed % PROGRESS_EVERY == 0:
                            elapsed = time.time() - started
                            rate = processed / elapsed if elapsed else 0
                            print(
                                f"[{processed}/{len(pending)}] stored={stored} "
                                f"not_found={not_found} failed={failed} ({rate:.1f}/s)"
                            )
                except KeyboardInterrupt:
                    print("\nInterrupted - progress is saved; re-run to resume.")
                    pool.shutdown(wait=False, cancel_futures=True)
                    return 130

        print(
            f"Done. stored={stored} not_found={not_found} failed={failed} "
            f"(failed users are retried on the next run)"
        )
        for sample in error_samples:
            print("  failed sample:", sample)
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
