#!/usr/bin/env python3
"""Times BusMender's command line against Dispatched's on the same queue.

    pip install azure-servicebus
    export BUSMENDER_CONNECTION_STRING="Endpoint=sb://..."
    python3 bench/compare.py ./target/busmender /path/to/dispatched

It creates a queue named bench-*, and deletes it at the end. The two take turns, and swap who goes
first in every round. After each purge and replay, Microsoft's own library counts what is left: a
tool that is fast but loses messages stops the benchmark.
"""
import argparse
import json
import os
import statistics
import subprocess
import time
import uuid

from azure.servicebus import ServiceBusClient, ServiceBusMessage, ServiceBusSubQueue
from azure.servicebus.management import ServiceBusAdministrationClient

QUEUE = "bench-" + uuid.uuid4().hex[:8]
PAUSE = 1.2  # Seconds between runs, as Azure limits how much a namespace may do per second.


def clients(connection):
    return ServiceBusClient.from_connection_string(connection), ServiceBusAdministrationClient.from_connection_string(connection)


def fail_all(client, count):
    """Moves `count` waiting messages to the dead letters, with two reasons."""
    with client.get_queue_receiver(QUEUE) as r:
        while count > 0:
            for m in r.receive_messages(200, max_wait_time=5):
                r.dead_letter_message(m, reason=["TooManyTries", "BadJson"][count % 2])
                count -= 1


def fill(client, count):
    """Adds dead letters of about 1 KB."""
    with client.get_queue_sender(QUEUE) as s:
        for start in range(0, count, 100):
            s.send_messages([
                ServiceBusMessage(json.dumps({"id": n, "pad": "x" * 1000}), message_id=f"m{n}", content_type="application/json")
                for n in range(start, min(count, start + 100))])
    fail_all(client, count)


def left(client, **where):
    count, start = 0, 1
    with client.get_queue_receiver(QUEUE, **where) as r:
        while got := r.peek_messages(250, sequence_number=start):
            count += len(got)
            start = got[-1].sequence_number + 1
    return count


def run(command, env):
    time.sleep(PAUSE)
    start = time.perf_counter()
    done = subprocess.run(command, env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL)
    seconds = time.perf_counter() - start
    if done.returncode:
        raise SystemExit(f"{' '.join(command)}\nfailed: {done.stderr[:400]}")
    return seconds


def compare(title, commands, rounds, env, prepare=lambda: None, check=lambda name: None):
    times = {name: [] for name in commands}
    for n in range(rounds + 1):
        for name in list(commands)[:: 1 if n % 2 else -1]:
            prepare()
            seconds = run(commands[name], env)
            check(name)
            if n:  # The first round only warms up.
                times[name].append(seconds)
    print(title)
    for name, t in times.items():
        print(f"  {name:<11} median {statistics.median(t):6.2f} s   from {min(t):.2f} to {max(t):.2f}   {len(t)} runs", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("busmender")
    p.add_argument("dispatched")
    p.add_argument("--rounds", type=int, default=6)
    p.add_argument("--only", choices=["read", "purge", "replay"])
    args = p.parse_args()
    connection = os.environ["BUSMENDER_CONNECTION_STRING"]
    env = {**os.environ, "DISPATCHED_CONNECTION_STRING": connection}
    client, admin = clients(connection)
    ours, theirs = os.path.abspath(args.busmender), os.path.abspath(args.dispatched)
    failed = {"sub_queue": ServiceBusSubQueue.DEAD_LETTER}

    def both(a, b):
        return {"BusMender": [ours, *a], "Dispatched": [theirs, *b]}

    def expect(waiting, dead):
        def check(name):
            got = left(client), left(client, **failed)
            if got != (waiting, dead):
                raise SystemExit(f"{name} left {got[0]} waiting and {got[1]} dead letters, not {waiting} and {dead}")
        return check

    admin.create_queue(QUEUE, lock_duration="PT5M")
    try:
        if args.only in (None, "purge"):
            compare("Delete 100 dead letters", both(["purge", QUEUE, "--yes"], ["dlq", "purge", QUEUE, "--yes"]),
                    args.rounds, env, lambda: fill(client, 100), expect(0, 0))
        if args.only in (None, "replay"):
            fill(client, 100)
            arrived = expect(100, 0)

            def again(name):
                arrived(name)
                fail_all(client, 100)
            compare("Replay 100 dead letters", both(["replay", QUEUE, "--all", "--yes"], ["dlq", "resubmit", QUEUE, "--all", "--remove-original", "--yes"]),
                    args.rounds, env, check=again)
        if args.only in (None, "read"):
            fill(client, 500 - left(client, **failed))
            compare("List queues and topics", both(["list", "--json"], ["ls", "--topics", "--format", "json"]), args.rounds, env)
            for count in ("50", "500"):
                compare(f"Read {count} dead letters", both(["peek", QUEUE, "--dlq", "--max", count, "--json"], ["peek", QUEUE, "--dlq", "--top", count, "--format", "json"]), args.rounds, env)
            compare("Count 500 dead letters by reason", both(["reasons", QUEUE, "--max", "500", "--json"], ["dlq", "summary", QUEUE, "--format", "json"]), args.rounds, env)
    finally:
        admin.delete_queue(QUEUE)


if __name__ == "__main__":
    main()
