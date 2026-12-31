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
import gzip
import json
import os
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from azure.identity import AzureCliCredential
from azure.servicebus import ServiceBusClient, ServiceBusMessage, ServiceBusSubQueue
from azure.servicebus.management import ServiceBusAdministrationClient, SqlRuleFilter

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# Two with the reason BadJson, and more of the other than a group replay takes in one batch.
FAILED_COUNT = 122
READ, DEAD, DEDUP, SEED = "clicks-read", "clicks-dead", "clicks-dedup", "clicks-seed"
PICK = "clicks-pick"
TRIAL, FROM, TO, TODUP, CHAIN = "clicks-trial", "clicks-from", "clicks-to", "clicks-todup", "clicks-chain"
TOOL, TOOL_LIKE, TOOL_FAILED, TOOL_FILE, TOOL_TOPIC = "clicks-tool", "clicks-tool-like", "clicks-tool-failed", "clicks-tool-file", "clicks-tool-topic"
TOOL_SESSIONS = "clicks-tool-sessions"
NEW, FULL, TOPIC, TOPIC2 = "clicks-new", "clicks-full", "clicks-topic", "clicks-topic2"
BINARY = bytes(range(256))
PACKED = gzip.compress(b'{"packed": true}')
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
        text[3] = ServiceBusMessage(PACKED, message_id="m4", content_type="application/json")
        self.send(self.client.get_queue_sender(READ), text)
        self.send(self.client.get_queue_sender(DEAD), [message(f"d{n}", n=n) for n in range(1, FAILED_COUNT + 1)])
        self.send(self.client.get_queue_sender(DEDUP), [message(f"u{n}", n=n) for n in range(1, 4)])
        self.send(self.client.get_topic_sender(SEED), [message(f"t{n}", n=n) for n in range(1, 3)])
        self.fail(self.client.get_queue_receiver(DEAD), FAILED_COUNT, lambda id: "BadJson" if id in ("d1", "d2") else "Timeout")
        self.fail(self.client.get_queue_receiver(DEDUP), 3)
        self.fail(self.client.get_subscription_receiver(SEED, "s1"), 2)

    def prepare_flows(self):
        for name in (TRIAL, FROM, TO, PICK):
            self.admin.create_queue(name)
        self.admin.create_queue(TODUP, requires_duplicate_detection=True, duplicate_detection_history_time_window=timedelta(hours=1))
        self.admin.create_topic(CHAIN)
        for name in ("s1", "s2"):
            self.admin.create_subscription(CHAIN, name)
        self.send(self.client.get_queue_sender(PICK), [message(f"p{n}", n) for n in range(1, 9)])
        self.fail(self.client.get_queue_receiver(PICK), 8, lambda id: "BadJson" if id in ("p3", "p6") else "Timeout")
        self.send(self.client.get_queue_sender(PICK), [message(f"q{n}", n) for n in range(1, 41)])
        self.send(self.client.get_queue_sender(TRIAL), [message(f"t{n}", n) for n in range(1, 13)])
        self.fail(self.client.get_queue_receiver(TRIAL), 12)
        self.send(self.client.get_queue_sender(FROM), [message(f"f{n}", n) for n in range(1, 231)])
        self.fail(self.client.get_queue_receiver(FROM, prefetch_count=100), 230)
        chain = lambda id: ServiceBusMessage("{}", message_id=id, correlation_id="chain-1")
        self.send(self.client.get_queue_sender(FROM), [message(f"w{n}", n) for n in range(1, 70)])
        self.send(self.client.get_queue_sender(FROM), ServiceBusMessage('{"n": 70}', message_id="chain-1", application_properties={"amount": 70}))
        time.sleep(0.2)
        self.send(self.client.get_topic_sender(CHAIN), chain("event"))
        time.sleep(0.2)
        self.send(self.client.get_queue_sender(TO), chain("reply"))
        with self.client.get_queue_sender(FROM) as sender:
            sender.schedule_messages(chain("later"), datetime.now(timezone.utc) + timedelta(hours=3))
        self.fail(self.client.get_subscription_receiver(CHAIN, "s1"), 1)

    def prepare_tools(self):
        self.admin.create_queue(TOOL, max_delivery_count=7, user_metadata="a<b & c")
        self.admin.create_queue(TOOL_FAILED)
        self.admin.create_queue(TOOL_FILE)
        self.admin.create_topic(TOOL_TOPIC)
        self.admin.create_subscription(TOOL_TOPIC, "s1")
        self.send(self.client.get_queue_sender(TOOL), [message(f"t{n}", n) for n in range(1, 4)])
        self.admin.create_queue(TOOL_SESSIONS, requires_session=True)
        self.send(self.client.get_queue_sender(TOOL_SESSIONS), [ServiceBusMessage("{}", message_id=f"e{n}", session_id=f"cust {n % 3}") for n in range(12)])
        with self.client.get_queue_receiver(TOOL_SESSIONS, session_id="cust 1") as receiver:
            receiver.session.set_state('{"step":2}')
            receiver.defer_message(receiver.receive_messages(1, max_wait_time=20)[0])
        self.send(self.client.get_topic_sender(TOOL_TOPIC), [message(f"f{n}", n) for n in range(1, 11)])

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
        self.a.check(len(e) == FAILED_COUNT - 2 and {m["deadLetterReason"] for m in e} == {"Timeout"}, "all messages with that reason are in the file", len(e))

    def still_the_same(self):
        got = len(self.a.waiting(DEAD)), len(self.a.dead(DEAD)), self.a.admin.get_queue(DEAD).max_delivery_count
        self.a.check(got == (0, FAILED_COUNT, 10), "nothing changed while Read-Only was on", got)

    def resent(self):
        m = {x.message_id: x for x in self.a.waiting(READ)}
        self.a.check(len(m) == 124 and body(m["m1"]) == b'{"n": 1}', "the originals are still there", sorted(m))
        copy = m["m1-copy"]
        got = body(copy), copy.subject, copy.correlation_id, typed(copy)
        self.a.check(got == (b'{\n  "fixed": true\n}', "OrderFixed", "c1", {"amount": (int, 7), "checked": (bool, True)}), "the copy has the new body, subject and properties, lacks the removed one and keeps the rest", got)
        self.a.check(body(m["m2-copy"]) == BINARY, "the binary copy has the same bytes", body(m["m2-copy"]))
        self.a.check(body(m["m4-copy"]) == PACKED, "the copy of a compressed message has the same bytes", body(m["m4-copy"]))
        got = m["m3-copy"].subject, props(m["m3-copy"]), m["m3"].subject
        self.a.check(got == (None, {"tenant": "acme", "amount": 3}, "OrderCreated"), "a copy without the subject keeps its properties, and the original keeps its subject", got)

    def replayed_edited(self):
        waiting, dead = self.a.waiting(DEAD), self.a.dead(DEAD)
        n = int(waiting[0].message_id[1:]) if waiting else 0
        good = len(waiting) == 1 and n in (1, 2) and body(waiting[0]) == b'{"repaired":true}' and kept(waiting[0], n)
        self.a.check(good and len(dead) == FAILED_COUNT - 1 and f"d{n}" not in ids(dead), "the edited copy arrived and its original is gone", (ids(waiting), len(dead)))

    def group_stopped(self):
        waiting, dead = self.a.waiting(DEAD), self.a.dead(DEAD)
        everything = sorted(f"d{n}" for n in range(1, FAILED_COUNT + 1))
        self.a.check(ids(waiting + dead) == everything and 1 < len(waiting) < FAILED_COUNT - 1, f"after Stop, {len(waiting) - 1} were replayed and none is lost or doubled", (len(waiting), len(dead)))

    def group_done(self):
        waiting, dead = self.a.waiting(DEAD), self.a.dead(DEAD)
        good = len(waiting) == FAILED_COUNT - 1 and len(dead) == 1 and dead[0].dead_letter_reason == "BadJson"
        self.a.check(good and ids(waiting + dead) == sorted(f"d{n}" for n in range(1, FAILED_COUNT + 1)), "all of them arrived once, and the other reason stayed", (len(waiting), len(dead)))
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


    def work_on_trial(self):
        """Handles two of the five copies, fails one, and leaves two."""
        with self.a.client.get_queue_receiver(TRIAL) as receiver:
            got = []
            while len(got) < 3 and (more := receiver.receive_messages(3 - len(got), max_wait_time=20)):
                got += more
            for m in got[:2]:
                receiver.complete_message(m)
            receiver.dead_letter_message(got[2], reason="StillBroken", error_description="Made for a test")
        self.handled = ids(got[:2])

    def trial_done(self):
        waiting, dead = self.a.waiting(TRIAL), self.a.dead(TRIAL)
        everything = sorted(f"t{n}" for n in range(1, 13))
        got = len(waiting), len(dead), sorted(ids(waiting + dead) + self.handled)
        self.a.check(got == (9, 1, everything), "every message was replayed once, and the one that failed again is still there", got)

    def remember_failed(self):
        self.failed = self.a.dead(FROM)

    def moved_failed(self):
        moved, left = [m for m in self.a.waiting(TO) if m.message_id != "reply"], self.a.dead(FROM)
        got = [m.message_id for m in moved], len(left)
        self.a.check(got == ([m.message_id for m in self.failed], 0), "all 230 are in the other queue, once and in the same order", got)
        bad = [m.message_id for m, old in zip(moved, self.failed)
               if (body(m), m.subject, m.correlation_id, m.content_type, typed(m)) != (body(old), old.subject, old.correlation_id, old.content_type, typed(old))]
        self.a.check(not bad, "the copies have the same body, fields and properties", bad)
        got = {props(m).get("DeadLetterReason") for m in moved}
        self.a.check(got == {"Timeout"}, "they still say why they failed", got)

    def moved_waiting(self):
        moved = self.a.waiting(TODUP)
        got = [props(m)["amount"] for m in moved], len(set(ids(moved)) - {f"w{n}" for n in range(1, 70)} - {"chain-1"}), ids(self.a.waiting(FROM))
        self.a.check(got == (list(range(1, 71)), 70, ["later"]), "all 70 are in the queue that drops repeated IDs, in order and with new IDs, and the scheduled one stayed", got)

    def moved_back(self):
        waiting = self.a.waiting(TRIAL)
        reasons = [m.message_id for m in waiting if "DeadLetterReason" in props(m)]
        got = len(waiting), len(self.a.dead(TRIAL)), reasons
        self.a.check(got == (10, 0, []), "the failed one is back in its own queue, without its old reason", got)

    def moved_to_topic(self):
        got = [len(self.a.peek(self.a.client.get_subscription_receiver(CHAIN, n))) for n in ("s1", "s2")], len(self.a.waiting(TRIAL))
        self.a.check(got == ([10, 11], 0), "every subscription of the topic got the ten", got)

    def picked_failed(self):
        got = sorted(ids(self.a.dead(PICK))), len(self.a.waiting(PICK))
        self.a.check(got == (["p4", "p5", "p7", "p8"], 40), "the four that were ticked are gone, and no other", got)

    def picked_waiting(self):
        left = self.a.waiting(PICK)
        got = ids(left), sorted({m.delivery_count for m in left})
        self.a.check(got == (sorted(f"q{n}" for n in range(1, 41) if n != 30), [0]), "only that one is gone, and the others count no try", got)
        with self.a.client.get_queue_receiver(PICK) as receiver:
            m = receiver.receive_messages(1, max_wait_time=20)
            first = [(x.message_id, x.delivery_count) for x in m]
            for x in m:
                receiver.abandon_message(x)
        self.a.check(first == [("q1", 0)], "the first message can be received at once, as if for the first time", first)

    def moved_from_subscription(self):
        got = len(self.a.peek(self.a.client.get_subscription_receiver(CHAIN, "s1", sub_queue=FAILED))), ids(self.a.waiting(TO)).count("event")
        self.a.check(got == (0, 1), "the failed message of a subscription is in the other queue", got)

    def tool_queue(self, name, want, what):
        def now():
            q = self.a.admin.get_queue(name)
            return q.status, (q.forward_dead_lettered_messages_to or "").split("/")[-1], q.max_delivery_count, q.user_metadata
        got = once(now, lambda x: x == want)
        self.a.check(got == want, what, got)

    def tool_paused(self):
        self.tool_queue(TOOL, ("Disabled", TOOL_FAILED, 7, "a<b & c"), "the queue is paused, forwards its failed messages, and kept the rest")

    def tool_copied(self):
        self.tool_queue(TOOL_LIKE, ("Active", TOOL_FAILED, 7, "a<b & c"), "the new queue has the same settings, and works")

    def tool_working(self):
        self.tool_queue(TOOL, ("Active", "", 7, "a<b & c"), "it works again and forwards nothing")

    def tool_one_more(self):
        self.a.send(self.a.client.get_queue_sender(TOOL), [message("t-new", 9)])

    def tool_schedule(self):
        with self.a.client.get_queue_sender(TOOL) as sender:
            sender.schedule_messages([message(f"s{n}", n) for n in range(60)], datetime.now(timezone.utc) + timedelta(hours=3))

    def tool_cancelled(self):
        got = ids(self.a.waiting(TOOL))
        self.a.check(got == ["t-new", "t1", "t2", "t3"], "the scheduled messages are gone, and no other", got)

    def tool_file(self):
        out = [{"messageId": f"i{n}", "subject": "Imported", "contentType": "application/json", "body": json.dumps({"n": n}), "bodyFormat": "text",
                "properties": {"amount": str(n), "tenant": "acme"}, "propertyTypes": {"amount": "number"}} for n in range(1, 121)]
        with open(f"{self.folder}/tool.json", "w") as f:
            json.dump(out, f)

    def tool_imported(self):
        got = [(m.message_id, m.subject, body(m), typed(m)) for m in self.a.waiting(TOOL_FILE)]
        want = [(f"i{n}", "Imported", json.dumps({"n": n}).encode(), {"amount": (int, n), "tenant": (str, "acme")}) for n in range(1, 121)]
        self.a.check(got == want, "all 120 arrived as they are in the file, in order", got[:2])

    def tool_policy(self):
        rules = once(lambda: self.a.admin.get_queue(TOOL).authorization_rules or [], lambda x: x)
        got = [(r.key_name, sorted(r.rights)) for r in rules]
        self.key = rules[0].primary_key if rules else ""
        self.a.check(got == [("worker", ["Listen", "Manage", "Send"])], "the policy has all three rights", got)

    def tool_renewed(self):
        rules = once(lambda: self.a.admin.get_queue(TOOL).authorization_rules or [], lambda x: x and x[0].primary_key != self.key)
        self.a.check(len(rules) == 1 and rules[0].primary_key != self.key, "it has another key")

    def tool_state_cleared(self):
        with self.a.client.get_queue_receiver(TOOL_SESSIONS, session_id="cust 1") as receiver:
            got = receiver.session.get_state()
        self.a.check(got is None, "the session has no state any more", got)

    def session_queue(self):
        out = []
        for n in range(3):
            out += self.a.peek(self.a.client.get_queue_receiver(TOOL_SESSIONS, session_id=f"cust {n}"))
        return ids(out)

    def tool_aside_deleted(self):
        got = self.session_queue()
        self.a.check(got == sorted(f"e{n}" for n in range(12) if n != 1), "only the message that was set aside is gone", got)

    def tool_sessions_emptied(self):
        got = self.session_queue()
        self.a.check(got == [], "the other eleven are gone, from all three sessions", got)

    def tool_copied_across(self):
        with ServiceBusClient.from_connection_string(os.environ["BUSMENDER_SECOND_NAMESPACE"]) as other:
            got = [(m.message_id, body(m)) for m in self.a.peek(other.get_queue_receiver(TOOL))]
        self.a.check(got == [(f"i{n}", json.dumps({"n": n}).encode()) for n in (1, 2, 3)], "the three are in the other namespace", got)
        self.a.check(len(self.a.waiting(TOOL_FILE)) == 120, "the originals are still there")


def once(read, good):
    """Azure answers from several servers, and some know of a change a moment later."""
    for _ in range(10):
        got = read()
        if good(got):
            break
        time.sleep(0.5)
    return got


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


def click(azure, part, host, program):
    """Runs one part of steps.blood. Returns whether every check in the window passed."""
    with tempfile.TemporaryDirectory() as folder:
        checks = Checks(azure, folder)
        run = subprocess.Popen([program, part, host, folder], stdin=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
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


def flows(host, program):
    azure = Azure(host)
    azure.prepare_flows()
    return azure, click(azure, "flows", host, program)


def tools(host, program):
    azure = Azure(host)
    azure.prepare_tools()
    second = os.environ.get("BUSMENDER_SECOND_NAMESPACE")
    if not second:
        return azure, click(azure, "tools", host, program)
    other = ServiceBusAdministrationClient.from_connection_string(second)
    other.create_queue(TOOL)
    other.create_topic(TOOL_TOPIC)
    other.create_subscription(TOOL_TOPIC, "s1")
    other.create_rule(TOOL_TOPIC, "s1", "eu", filter=SqlRuleFilter("region = 'eu'"))
    other.delete_rule(TOOL_TOPIC, "s1", "$Default")
    try:
        return azure, click(azure, "tools", host, program)
    finally:
        other.delete_queue(TOOL)
        other.delete_topic(TOOL_TOPIC)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("namespace", help="such as my-test-namespace.servicebus.windows.net")
    p.add_argument("--clean", action="store_true", help="first delete the clicks-* entities of an earlier run")
    p.add_argument("--only", choices=["messages", "entities", "flows", "tools"], help="run one of the four parts")
    args = p.parse_args()
    parts = [f for f in (messages, entities, flows, tools) if args.only in (None, f.__name__)]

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
            for part in [pool.submit(f, args.namespace, program) for f in parts]:
                done, ok = part.result()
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
