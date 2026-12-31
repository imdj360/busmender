#!/usr/bin/env python3
"""Clicks through BusMender's window on a real Azure namespace and checks the results.

    pip install azure-servicebus azure-identity
    az login
    python3 sb_app/clicks/run.py my-test-namespace.servicebus.windows.net

Your account needs the role "Azure Service Bus Data Owner". Use a namespace for tests, on the
Standard tier or higher. Everything this creates is named clicks-* and is deleted at the end.

Microsoft's own library sends the messages and reads the results, so that a mistake in BusMender
cannot hide itself.
"""
import argparse
import base64
import glob
import json
import os
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from azure.identity import AzureCliCredential
from azure.servicebus import ServiceBusClient, ServiceBusMessage, ServiceBusSubQueue
from azure.servicebus.management import ServiceBusAdministrationClient

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
READ, DEAD, DEDUP, SEED = "clicks-read", "clicks-dead", "clicks-dedup", "clicks-seed"
NEW, FULL, TOPIC, TOPIC2 = "clicks-new", "clicks-full", "clicks-topic", "clicks-topic2"
BINARY = bytes(range(256))
FAILED = ServiceBusSubQueue.DEAD_LETTER


class Azure:
    def __init__(self, host):
        login = AzureCliCredential(process_timeout=60)
        self.admin = ServiceBusAdministrationClient(host, login)
        self.client = ServiceBusClient(host, login)
        self.passed = self.failed = 0
        self.log = []

    def check(self, ok, what, got=None):
        self.passed, self.failed = self.passed + bool(ok), self.failed + (not ok)
        self.log.append(f"  {'ok   ' if ok else 'FAIL '} Azure: {what}" + ("" if ok else f"   got {got}"))

    # Prepare and clean up

    def ours(self):
        queues = [q.name for q in self.admin.list_queues() if q.name.startswith("clicks-")]
        return queues, [t.name for t in self.admin.list_topics() if t.name.startswith("clicks-")]

    def clean(self):
        queues, topics = self.ours()
        for name in queues:
            self.admin.delete_queue(name)
        for name in topics:
            self.admin.delete_topic(name)

    def prepare(self):
        self.admin.create_queue(READ)
        self.admin.create_queue(DEAD)
        self.admin.create_queue(DEDUP, requires_duplicate_detection=True, duplicate_detection_history_time_window=timedelta(hours=1))
        self.admin.create_topic(SEED)
        for name in ("s1", "s2"):
            self.admin.create_subscription(SEED, name)
        text = [message(f"m{n}", n=n) for n in range(1, 121)]
        text[1] = ServiceBusMessage(BINARY, message_id="m2", content_type="application/octet-stream")
        self.send(self.client.get_queue_sender(READ), text)
        self.send(self.client.get_queue_sender(DEAD), [message(f"d{n}", n=n) for n in range(1, 48)])
        self.send(self.client.get_queue_sender(DEDUP), [message(f"u{n}", n=n) for n in range(1, 4)])
        self.send(self.client.get_topic_sender(SEED), [message(f"t{n}", n=n) for n in range(1, 3)])
        self.fail(self.client.get_queue_receiver(DEAD), 47, lambda id: "BadJson" if id in ("d1", "d2") else "Timeout")
        self.fail(self.client.get_queue_receiver(DEDUP), 3)
        self.fail(self.client.get_subscription_receiver(SEED, "s1"), 2)

    @staticmethod
    def send(sender, messages):
        with sender:
            sender.send_messages(messages)

    @staticmethod
    def fail(receiver, count, reason=lambda id: "Timeout"):
        with receiver:
            while count > 0:
                got = receiver.receive_messages(count, max_wait_time=20)
                if not got:
                    raise SystemExit("Azure did not hand out the messages that were just sent")
                for m in got:
                    receiver.dead_letter_message(m, reason=reason(m.message_id), error_description="Made for a test")
                count -= len(got)

    # Look at what the window did

    @staticmethod
    def peek(receiver):
        out, start = [], 1
        with receiver:
            while got := receiver.peek_messages(100, sequence_number=start):
                out += got
                start = got[-1].sequence_number + 1
        return out

    def waiting(self, queue):
        return self.peek(self.client.get_queue_receiver(queue))

    def dead(self, queue):
        return self.peek(self.client.get_queue_receiver(queue, sub_queue=FAILED))


def message(id, n):
    return ServiceBusMessage(
        json.dumps({"n": n}), message_id=id, subject="OrderCreated", content_type="application/json",
        correlation_id=f"c{n}", application_properties={"tenant": "acme", "amount": n})


def body(m):
    return b"".join(m.body)


def props(m):
    text = lambda x: x.decode() if isinstance(x, bytes) else x
    return {text(k): text(v) for k, v in (m.application_properties or {}).items()}


def typed(m):
    return {k: (type(v), v) for k, v in props(m).items()}


def ids(messages):
    return sorted(m.message_id for m in messages)


def kept(m, n):
    """A copy still has what the user did not change."""
    return (m.subject, m.correlation_id, m.content_type, props(m)) == ("OrderCreated", f"c{n}", "application/json", {"tenant": "acme", "amount": n})


def exported(folder):
    files = glob.glob(f"{folder}/*.json")
    if len(files) != 1:
        return f"{len(files)} files"
    with open(files[0]) as f:
        out = json.load(f)
    os.remove(files[0])
    return out


class Checks:
    """One method for each `ask` in steps.blood."""

    def __init__(self, azure, folder):
        self.a, self.folder = azure, folder

    def export_text(self):
        e = exported(self.folder)
        m = e[0]
        got = len(e), m["messageId"], json.loads(m["body"]), m["subject"], m["correlationId"], m["properties"]
        self.a.check(got == (1, "m1", {"n": 1}, "OrderCreated", "c1", {"tenant": "acme", "amount": "1"}), "the file has the message as it was sent", got)

    def export_binary(self):
        m = exported(self.folder)[0]
        self.a.check(m["bodyFormat"] == "base64" and base64.b64decode(m["body"]) == BINARY, "every byte of a binary message is in the file", m)

    def export_shown(self):
        got = [m["messageId"] for m in exported(self.folder)]
        self.a.check(got == [f"m{n}" for n in range(1, 121)], "all 120 messages are in the file, in order", got)

    def export_found(self):
        got = [m["messageId"] for m in exported(self.folder)]
        self.a.check(got == ["m77"], "only the message that was searched for is in the file", got)

    def export_reason(self):
        e = exported(self.folder)
        self.a.check(len(e) == 45 and {m["deadLetterReason"] for m in e} == {"Timeout"}, "the 45 messages with that reason are in the file", len(e))

    def still_the_same(self):
        got = len(self.a.waiting(DEAD)), len(self.a.dead(DEAD)), self.a.admin.get_queue(DEAD).max_delivery_count
        self.a.check(got == (0, 47, 10), "nothing changed while Read-Only was on", got)

    def resent(self):
        m = {x.message_id: x for x in self.a.waiting(READ)}
        self.a.check(len(m) == 122 and body(m["m1"]) == b'{"n": 1}', "the originals are still there", sorted(m))
        copy = m["m1-copy"]
        got = body(copy), copy.subject, copy.correlation_id, typed(copy)
        self.a.check(got == (b'{\n  "fixed": true\n}', "OrderFixed", "c1", {"tenant": (str, "acme"), "amount": (int, 7), "checked": (bool, True)}), "the copy has the new body, subject and properties and keeps the rest", got)
        self.a.check(body(m["m2-copy"]) == BINARY, "the binary copy has the same bytes", body(m["m2-copy"]))

    def replayed_edited(self):
        waiting, dead = self.a.waiting(DEAD), self.a.dead(DEAD)
        n = int(waiting[0].message_id[1:]) if waiting else 0
        good = len(waiting) == 1 and n in (1, 2) and body(waiting[0]) == b'{"repaired":true}' and kept(waiting[0], n)
        self.a.check(good and len(dead) == 46 and f"d{n}" not in ids(dead), "the edited copy arrived and its original is gone", (ids(waiting), len(dead)))

    def group_stopped(self):
        waiting, dead = self.a.waiting(DEAD), self.a.dead(DEAD)
        everything = sorted(f"d{n}" for n in range(1, 48))
        self.a.check(ids(waiting + dead) == everything and 1 < len(waiting) < 46, f"after Stop, {len(waiting) - 1} were replayed and none is lost or doubled", (len(waiting), len(dead)))

    def group_done(self):
        waiting, dead = self.a.waiting(DEAD), self.a.dead(DEAD)
        good = len(waiting) == 46 and len(dead) == 1 and dead[0].dead_letter_reason == "BadJson"
        self.a.check(good and ids(waiting + dead) == sorted(f"d{n}" for n in range(1, 48)), "all 45 arrived once, and the other reason stayed", (len(waiting), len(dead)))
        same = [m.message_id for m in waiting if int(m.message_id[1:]) > 2 and not (kept(m, int(m.message_id[1:])) and json.loads(body(m)) == {"n": int(m.message_id[1:])})]
        self.a.check(not same, "the copies have the same body and properties", same)

    def dedup_replayed(self):
        waiting, dead = self.a.waiting(DEDUP), self.a.dead(DEDUP)
        got = sorted(props(m)["amount"] for m in waiting), len(set(ids(waiting)) - {"u1", "u2", "u3"}), len(dead)
        self.a.check(got == ([1, 2, 3], 3, 0), "all 3 arrived in the queue that drops repeated IDs", got)

    def topic_replayed(self):
        one = self.a.peek(self.a.client.get_subscription_receiver(SEED, "s1"))
        two = self.a.peek(self.a.client.get_subscription_receiver(SEED, "s2"))
        dead = self.a.peek(self.a.client.get_subscription_receiver(SEED, "s1", sub_queue=FAILED))
        self.a.check((len(one), len(two), len(dead)) == (1, 3, 1), "every subscription of the topic got the copy", (len(one), len(two), len(dead)))

    def queue_settings(self, want, what):
        q = self.a.admin.get_queue(FULL)
        got = seconds(q.lock_duration), seconds(q.default_message_time_to_live), q.max_delivery_count, q.dead_lettering_on_message_expiration, q.requires_session, q.requires_duplicate_detection
        self.a.check(got == want, what, got)

    def created(self):
        self.queue_settings((45, 7200, 5, True, True, True), "the new queue has all six settings")

    def settings_changed(self):
        self.queue_settings((30, 10800, 6, False, True, True), "four settings of the queue changed, two stayed")
        t = self.a.admin.get_topic(TOPIC2)
        got = seconds(t.default_message_time_to_live), t.requires_duplicate_detection
        self.a.check(got == (18000, True), "the topic has the new expiry", got)
        s = self.a.admin.get_subscription(TOPIC, "s1")
        got = seconds(s.lock_duration), seconds(s.default_message_time_to_live), s.max_delivery_count, s.dead_lettering_on_message_expiration
        self.a.check(got == (20, 14400, 3, True), "the subscription has the new settings", got)

    def filters_set(self):
        rules = {r.name: r for r in self.a.admin.list_rules(TOPIC, "s1")}
        r = rules.get("orders")
        got = r and (r.filter.label, props_of(r.filter.properties), r.action.sql_expression)
        self.a.check(sorted(rules) == ["big", "orders"] and got == ("OrderCreated", {"tenant": "globex"}, "SET priority = 'urgent'"), "the filter and its action are as typed", got)
        make = lambda id, subject, **p: ServiceBusMessage("x", message_id=id, subject=subject, application_properties=p)
        self.a.send(self.a.client.get_topic_sender(TOPIC), [
            make("match", "OrderCreated", tenant="globex"), make("other-tenant", "OrderCreated", tenant="acme"),
            make("other-subject", "Other", tenant="globex"), make("big", "x", amount=500), make("small", "x", amount=5)])

    def sent_props(self):
        waiting = self.a.waiting(NEW)
        got = {m.message_id: typed(m) for m in waiting}
        want = {"amount": (int, 500), "rate": (float, 1.5), "region": (str, "eu"), "urgent": (bool, True)}
        self.a.check(got == {"sent-1": want, "sent-2": {}, "sent-3": {}}, "the custom properties arrived with their types", got)
        got = [(m.subject, body(m).decode()) for m in waiting if m.message_id == "sent-1"]
        self.a.check(got == [("OrderPaid", "first line!\nzweite Zeile: ü 漢字")], "both lines of the body and the subject arrived", got)

    def dead_letter_two(self):
        self.a.fail(self.a.client.get_queue_receiver(NEW), 2)

    def purged(self):
        got = len(self.a.waiting(NEW)), len(self.a.dead(NEW))
        self.a.check(got == (1, 0), "the failed messages are gone and the waiting one is not", got)

    def fill_new(self):
        self.a.send(self.a.client.get_queue_sender(NEW), [message(f"w{n}", n) for n in range(600)])
        with self.a.client.get_queue_sender(NEW) as sender:
            sender.schedule_messages(message("later", 0), datetime.now(timezone.utc) + timedelta(hours=3))

    def one_more(self):
        self.a.send(self.a.client.get_queue_sender(NEW), [message("after", 1)])

    def emptied(self):
        got = ids(self.a.waiting(NEW))
        self.a.check(got == ["after", "later"], "the 601 are gone; the scheduled one and the one that came after the question are not", got)


def seconds(d):
    return int(d.total_seconds()) if isinstance(d, timedelta) else d


def props_of(p):
    return dict(p or {})


def forget_test_connections():
    """Left behind when an earlier run was interrupted."""
    if sys.platform != "darwin":
        return
    quiet = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    while subprocess.run(["security", "delete-generic-password", "-s", "BusMender click-through"], **quiet).returncode == 0:
        pass


def click(azure, half, host, program):
    """Runs one half of steps.blood. Returns whether every check in the window passed."""
    with tempfile.TemporaryDirectory() as folder:
        checks = Checks(azure, folder)
        run = subprocess.Popen([program, half, host, folder], stdin=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
        try:
            for line in run.stderr:
                if not line.startswith("ASK "):
                    azure.log.append(line.rstrip())
                    continue
                name = line[4:].strip()
                try:
                    getattr(checks, name.replace("-", "_"))()
                except Exception as e:  # The clicks go on, so that one mistake does not hide the next.
                    azure.check(False, name, repr(e))
                run.stdin.write("\n")
        finally:
            run.stdin.close()
            code = run.wait(timeout=30)
        return code == 0


def messages(host, program):
    azure = Azure(host)
    azure.prepare()
    return azure, click(azure, "messages", host, program)


def entities(host, program):
    azure = Azure(host)
    return azure, click(azure, "entities", host, program)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("namespace", help="such as my-test-namespace.servicebus.windows.net")
    p.add_argument("--clean", action="store_true", help="first delete the clicks-* entities of an earlier run")
    args = p.parse_args()

    program = os.path.join(ROOT, "target", "clicks")
    subprocess.run(["blood", "build", "sb_app.clicks.main", "-o", program], cwd=ROOT, check=True)
    azure = Azure(args.namespace)
    if args.clean:
        azure.clean()
    elif any(azure.ours()):
        raise SystemExit(f"{args.namespace} already has entities named clicks-*. Add --clean to delete them.")
    forget_test_connections()
    passed = True
    try:
        with ThreadPoolExecutor() as pool:
            for half in [pool.submit(f, args.namespace, program) for f in (messages, entities)]:
                done, ok = half.result()
                print("\n".join(done.log), flush=True)
                azure.passed, azure.failed, passed = azure.passed + done.passed, azure.failed + done.failed, passed and ok
    finally:
        azure.clean()
        forget_test_connections()
    azure.check(not any(azure.ours()), "nothing is left behind", azure.ours())
    print(f"{azure.log[-1]}\nAZURE {azure.passed} ok, {azure.failed} failed")
    return 0 if passed and not azure.failed else 1


if __name__ == "__main__":
    sys.exit(main())
