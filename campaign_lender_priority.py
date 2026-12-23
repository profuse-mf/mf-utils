"""Shared lender priority for all campaigns (email, WhatsApp, ...).

A = fixed priority lenders (PRIORITY_LENDERS below)
B = lenders created within the last NEW_LENDER_WINDOW_DAYS days
C = A + B
D = all other lenders

Each user's lenders are ordered as C in random order, then D in random order.
Campaigns that show one lender use the first; others can use the first few.
The order is fixed per user per day, so re-runs do not change it, and campaigns
with the same eligible lenders for a user get the same order.

Usage in a campaign:
    from campaign_lender_priority import IS_NEW_SQL, choose_lender_id, order_lender_ids

    1. Add IS_NEW_SQL to the SELECT on mf_lenders:
         f"SELECT id, lender_name, {IS_NEW_SQL} FROM mf_lenders WHERE status = 1"
    2. For each user, pass every lender they are eligible for:
         lender_id = choose_lender_id(user_id, [
             {"lender_id": 14, "lender_name": "Rupeedhan", "is_new": 0},
             ...
         ])
       For more than one lender, use order_lender_ids(user_id, [...])[:2]
"""
import random
import re
from datetime import date

# Pool A: (mf_lenders.id or None, names to match). Change P1-P3 only here.
PRIORITY_LENDERS = (
    (23, ("salarybrother",)),  # P1 Salarybrother
    (32, ("kreditbuddha",)),  # P2 Kreditbuddha
    (1, ("ramfincorp",)),  # P3 Ramfincorp
)
NEW_LENDER_WINDOW_DAYS = 30

# The database compares the dates, so there are no time zone differences.
IS_NEW_SQL = f"(created >= NOW() - INTERVAL {NEW_LENDER_WINDOW_DAYS} DAY) AS is_new"


def is_priority_lender(lender_id, lender_name):
    key = re.sub(r"[^a-z0-9]", "", (lender_name or "").lower())
    return any(
        (priority_id is not None and int(lender_id) == priority_id)
        or any(name in key for name in names)
        for priority_id, names in PRIORITY_LENDERS
    )


def order_lender_ids(user_id, lenders):
    """Return this user's lender_ids in order: C shuffled, then D shuffled.

    lenders: dicts with lender_id, lender_name and is_new. Repeated lenders
    (several applications) count once. A missing is_new raises KeyError, so a
    forgotten IS_NEW_SQL stops the campaign instead of quietly ignoring pool B.
    """
    pool_c, everyone = set(), set()
    for lender in lenders:
        lender_id = int(lender["lender_id"])
        everyone.add(lender_id)
        if lender["is_new"] or is_priority_lender(lender_id, lender["lender_name"]):
            pool_c.add(lender_id)
    rng = random.Random(f"{date.today().isoformat()}:{int(user_id)}")
    first, rest = sorted(pool_c), sorted(everyone - pool_c)
    rng.shuffle(first)
    rng.shuffle(rest)
    return first + rest


def choose_lender_id(user_id, lenders):
    """Return the one lender_id to send to this user, or None if there are none."""
    ordered = order_lender_ids(user_id, lenders)
    return ordered[0] if ordered else None