#!/usr/bin/env python3
"""Times BusMender's command line on a queue in Azure.

    pip install azure-servicebus
    export BUSMENDER_CONNECTION_STRING="Endpoint=sb://..."
    python3 bench/speed.py ./target/busmender

It creates a queue named bench-*, and deletes it at the end. After each purge and replay,
Microsoft's own library counts what is left, and lost messages stop the measurement.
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


def run(command):
    time.sleep(PAUSE)
    start = time.perf_counter()
    done = subprocess.run(command, capture_output=True, text=True, stdin=subprocess.DEVNULL)
    seconds = time.perf_counter() - start
    if done.returncode:
        raise SystemExit(f"{' '.join(command)}\nfailed: {done.stderr[:400]}")
    return seconds


def measure(title, command, rounds, prepare=lambda: None, check=lambda: None):
    times = []
    for n in range(rounds + 1):
        prepare()
        seconds = run(command)
        check()
        if n:  # The first round only warms up.
            times.append(seconds)
    print(f"{title:<33} median {statistics.median(times):6.2f} s   from {min(times):.2f} to {max(times):.2f}   {len(times)} runs", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("busmender")
    p.add_argument("--rounds", type=int, default=6)
    p.add_argument("--only", choices=["read", "purge", "replay"])
    args = p.parse_args()
    client, admin = clients(os.environ["BUSMENDER_CONNECTION_STRING"])
    tool = os.path.abspath(args.busmender)
    failed = {"sub_queue": ServiceBusSubQueue.DEAD_LETTER}

    def expect(waiting, dead):
        got = left(client), left(client, **failed)
        if got != (waiting, dead):
            raise SystemExit(f"{got[0]} waiting and {got[1]} dead letters are left, not {waiting} and {dead}")

    admin.create_queue(QUEUE, lock_duration="PT5M")
    try:
        if args.only in (None, "purge"):
            measure("Delete 100 dead letters", [tool, "purge", QUEUE, "--yes"], args.rounds, lambda: fill(client, 100), lambda: expect(0, 0))
        if args.only in (None, "replay"):
            fill(client, 100)

            def again():
                expect(100, 0)
                fail_all(client, 100)
            measure("Replay 100 dead letters", [tool, "replay", QUEUE, "--all", "--yes"], args.rounds, check=again)
        if args.only in (None, "read"):
            fill(client, 500 - left(client, **failed))
            measure("List queues and topics", [tool, "list", "--json"], args.rounds)
            for count in ("50", "500"):
                measure(f"Read {count} dead letters", [tool, "peek", QUEUE, "--dlq", "--max", count, "--json"], args.rounds)
            measure("Count 500 dead letters by reason", [tool, "reasons", QUEUE, "--max", "500", "--json"], args.rounds)
    finally:
        admin.delete_queue(QUEUE)


if __name__ == "__main__":
    main()
