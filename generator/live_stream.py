"""Live transaction stream with injected fraud - the "card network" feeding the bank.

Usage (from project root):
    uv run python generator/live_stream.py                 # ~5 txns/sec, forever (Ctrl+C to stop)
    uv run python generator/live_stream.py --rate 20       # busier
    uv run python generator/live_stream.py --minutes 5

Every transaction is a real INSERT into core.transactions. Debezium picks each one up
from the Postgres WAL within milliseconds and publishes it to Kafka.

Fraud scenarios (ground truth goes to core.fraud_labels, which the detector never sees):
  CARD_TESTING      many tiny POS payments within ~1 minute (criminal checks a stolen card works)
  ACCOUNT_TAKEOVER  unusually large transfers out via mobile/internet (stolen login)
  ATM_CITY_HOP      ATM withdrawals in far-apart cities within minutes (cloned card)
Plus realistic NOISE: ~5% of honest customers transact in another city (travel),
so a naive "different city = fraud" rule produces false positives - like real life.
"""
import argparse
import heapq
import random
import signal
import time
from datetime import datetime, timedelta

import numpy as np
from common import CITIES, TXN_TYPES, get_conn

SCENARIOS = ["CARD_TESTING", "ACCOUNT_TAKEOVER", "ATM_CITY_HOP"]
CITY_NAMES = [c[0] for c in CITIES]
INSERT_SQL = """
    INSERT INTO core.transactions
        (account_id, txn_ts, txn_type, channel, direction, amount, description, location_city, created_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
    RETURNING transaction_id"""


def load_accounts(conn):
    """Active transactional accounts + home city + typical spend (from history)."""
    rows = conn.execute("""
        SELECT a.account_id, c.city, c.segment,
               coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY t.amount), 5000) AS median_amt
        FROM core.accounts a
        JOIN core.customers c USING (customer_id)
        LEFT JOIN core.transactions t ON t.account_id = a.account_id AND t.direction = 'DR'
        WHERE a.status = 'ACTIVE' AND a.account_type <> 'TERM_DEPOSIT'
        GROUP BY 1, 2, 3""").fetchall()
    return [dict(account_id=r[0], city=r[1].title(), segment=r[2], median=float(r[3])) for r in rows]


def normal_txn(acct, now):
    types = list(TXN_TYPES)
    p = np.array([TXN_TYPES[t][4] for t in types])
    t = np.random.choice(types, p=p / p.sum())
    direction, channels, mu, sigma, _ = TXN_TYPES[t]
    ch = random.choice(channels)
    amt = round(max(float(np.random.lognormal(mu, sigma)), 10.0), 2)
    city = acct["city"] if random.random() > 0.05 else random.choice(CITY_NAMES)   # 5% travel noise
    return (acct["account_id"], now, t, ch, direction, amt, f"{t.title()} via {ch.lower()}", city)


def fraud_events(acct, scenario, now):
    """Return a list of (due_time, txn_row) - a scenario plays out over seconds/minutes."""
    aid, ev = acct["account_id"], []
    if scenario == "CARD_TESTING":
        city = random.choice(CITY_NAMES)
        for _ in range(random.randint(8, 15)):
            due = now + timedelta(seconds=random.uniform(0, 60))
            ev.append((due, (aid, due, "POS", "POS", "DR", round(random.uniform(50, 500), 2),
                             "Pos via pos", city)))
    elif scenario == "ACCOUNT_TAKEOVER":
        for _ in range(random.randint(2, 3)):
            due = now + timedelta(seconds=random.uniform(0, 120))
            amt = round(acct["median"] * random.uniform(15, 40), 2)
            ch = random.choice(["MOBILE", "INTERNET"])
            ev.append((due, (aid, due, "TRANSFER_OUT", ch, "DR", amt, f"Transfer out via {ch.lower()}",
                             acct["city"])))
    else:  # ATM_CITY_HOP
        cities = random.sample([c for c in CITY_NAMES if c != acct["city"]], k=3)
        for i, city in enumerate(cities):
            due = now + timedelta(seconds=60 * i + random.uniform(0, 30))
            ev.append((due, (aid, due, "ATM", "ATM", "DR", round(random.uniform(20000, 40000), -2),
                             "Atm via atm", city)))
    return ev


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=5.0, help="normal transactions per second")
    ap.add_argument("--fraud-every", type=float, default=30.0, help="avg seconds between fraud scenarios")
    ap.add_argument("--minutes", type=float, default=0, help="stop after N minutes (0 = forever)")
    args = ap.parse_args()

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))

    with get_conn() as conn:
        conn.autocommit = True     # every INSERT is its own committed transaction -> appears in WAL at once
        accounts = load_accounts(conn)
        print(f"Streaming from {len(accounts):,} accounts at ~{args.rate}/s "
              f"(fraud every ~{args.fraud_every:.0f}s). Ctrl+C to stop.")
        pending: list = []          # min-heap of (due_time, seq, row, scenario)
        seq, counts = 0, {"normal": 0, **{s: 0 for s in SCENARIOS}}
        started = last_report = time.time()

        while not stop["flag"]:
            now = datetime.now()
            if args.minutes and time.time() - started > args.minutes * 60:
                break

            # 1. maybe start a fraud scenario (Poisson process)
            if random.random() < 1.0 / (args.fraud_every * args.rate):
                scenario = random.choice(SCENARIOS)
                victim = random.choice(accounts)
                for due, row in fraud_events(victim, scenario, now):
                    seq += 1
                    heapq.heappush(pending, (due, seq, row, scenario))
                print(f"  !! {now:%H:%M:%S} started {scenario} on account {victim['account_id']}")

            # 2. release fraud transactions that are due
            while pending and pending[0][0] <= now:
                _, _, row, scenario = heapq.heappop(pending)
                row = (row[0], now, *row[2:])            # stamp with actual insert time
                txn_id = conn.execute(INSERT_SQL, row).fetchone()[0]
                conn.execute("INSERT INTO core.fraud_labels (transaction_id, scenario) VALUES (%s, %s)",
                             (txn_id, scenario))
                counts[scenario] += 1

            # 3. one normal transaction
            conn.execute(INSERT_SQL, normal_txn(random.choice(accounts), now))
            counts["normal"] += 1

            if time.time() - last_report > 10:
                print(f"  {now:%H:%M:%S} " + "  ".join(f"{k}={v}" for k, v in counts.items()))
                last_report = time.time()
            time.sleep(1.0 / args.rate)

    print("Stopped. Totals: " + ", ".join(f"{k}={v}" for k, v in counts.items()))


if __name__ == "__main__":
    main()
