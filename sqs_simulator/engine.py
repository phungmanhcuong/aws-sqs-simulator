"""The SQS engine: standard and FIFO queues in memory, on a clock that can be moved.

Response shapes, error codes and messages follow recordings of real Amazon SQS (tests/fixtures/real).
"""
from __future__ import annotations

import hashlib
import json
import re
import secrets
import struct
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

ACCOUNT = "123456789012"
NO_QUEUE = ("AWS.SimpleQueueService.NonExistentQueue", "The specified queue does not exist.")
RANGES = {"VisibilityTimeout": (0, 43200), "DelaySeconds": (0, 900), "MaximumMessageSize": (1024, 1048576),
          "MessageRetentionPeriod": (60, 1209600), "ReceiveMessageWaitTimeSeconds": (0, 20),
          "KmsDataKeyReusePeriodSeconds": (60, 86400)}
FREE = {"Policy", "RedrivePolicy", "RedriveAllowPolicy", "KmsMasterKeyId", "SqsManagedSseEnabled",
        "ContentBasedDeduplication", "DeduplicationScope", "FifoThroughputLimit"}
READ_ONLY = ("QueueArn", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible",
             "ApproximateNumberOfMessagesDelayed", "CreatedTimestamp", "LastModifiedTimestamp")
DEFAULTS = {"VisibilityTimeout": "30", "MaximumMessageSize": "1048576", "MessageRetentionPeriod": "345600",
            "DelaySeconds": "0", "ReceiveMessageWaitTimeSeconds": "0", "SqsManagedSseEnabled": "true"}
ENTRY_ID = re.compile(r"[A-Za-z0-9_-]{1,80}")


class SqsError(Exception):
    def __init__(self, code: str, message: str, status: int = 400):
        super().__init__(f"{code}: {message}")
        self.code, self.message, self.status = code, message, status


class NotSimulated(NotImplementedError):
    """The operation or option is outside what this simulator covers (see docs/limits.md)."""


class Clock:
    """Wall-clock time plus whatever you add: `advance(30)` lets a visibility timeout pass without sleeping."""

    def __init__(self):
        self.offset = 0.0

    def now(self) -> float:
        return time.time() + self.offset

    def advance(self, seconds: float):
        self.offset += float(seconds)


def invalid(message: str) -> SqsError:
    return SqsError("InvalidParameterValue", message)


@dataclass
class Message:
    message_id: str
    body: str
    attributes: dict
    sent: float
    visible_at: float
    group: Optional[str] = None
    dedup: Optional[str] = None
    sequence: Optional[str] = None
    receive_count: int = 0
    first_received: Optional[float] = None
    handle: Optional[str] = None


@dataclass
class Queue:
    name: str
    url: str
    arn: str
    attrs: dict
    fifo: bool
    created: float
    modified: float
    messages: list = field(default_factory=list)
    tags: dict = field(default_factory=dict)
    handles: set = field(default_factory=set)
    dedup: dict = field(default_factory=dict)        # dedup id -> (message id, sequence number, until)
    purged: float = -1e18
    sequence: int = 18849496460467696128


def md5_attributes(attrs: dict) -> str:
    """MD5 of message attributes as SQS computes it: name, type and value, each with a 4-byte length, in name order."""
    buf = b""
    for name in sorted(attrs):
        a = attrs[name]
        for text in (name, a["DataType"]):
            raw = text.encode()
            buf += struct.pack(">I", len(raw)) + raw
        if a.get("BinaryValue") is not None and a["DataType"].startswith("Binary"):
            raw = a["BinaryValue"]
            raw = raw.encode() if isinstance(raw, str) else bytes(raw)
            buf += b"\x02" + struct.pack(">I", len(raw)) + raw
        else:
            raw = (a.get("StringValue") or "").encode()
            buf += b"\x01" + struct.pack(">I", len(raw)) + raw
    return hashlib.md5(buf).hexdigest()


class Engine:
    def __init__(self, clock: Optional[Clock] = None):
        self.queues: dict = {}
        self.clock = clock or Clock()
        self.region = "us-east-1"

    def call(self, operation: str, params: dict, request: dict) -> dict:
        method = getattr(self, "op_" + operation, None)
        if method is None:
            raise NotSimulated(f"sqs.{operation} is not simulated")
        self.region = request.get("region") or "us-east-1"
        return method(params)

    # -- helpers
    def _queue(self, p: dict) -> Queue:
        url = p["QueueUrl"]
        q = self.queues.get(url.rstrip("/").rsplit("/", 1)[-1])
        if q is None:
            raise SqsError(*NO_QUEUE)
        return q

    def _check_attrs(self, attrs: dict, fifo: bool, creating: bool) -> dict:
        out = {}
        for name, value in attrs.items():
            if name == "FifoQueue" and creating:
                continue
            if name in RANGES:
                lo, hi = RANGES[name]
                if not str(value).lstrip("-").isdigit() or not lo <= int(value) <= hi:
                    raise SqsError("InvalidAttributeValue", f"Invalid value for the parameter {name}.")
                out[name] = str(int(value))
            elif name == "RedrivePolicy":
                out[name] = self._redrive(value)
            elif name in FREE and (fifo or name not in ("ContentBasedDeduplication", "DeduplicationScope",
                                                         "FifoThroughputLimit")):
                out[name] = str(value)
            else:
                raise SqsError("InvalidAttributeName", f"Unknown Attribute {name}.")
        return out

    def _redrive(self, raw: str) -> str:
        try:
            policy = json.loads(raw)
            arn = policy["deadLetterTargetArn"]
            count = int(policy["maxReceiveCount"])
        except (ValueError, TypeError, KeyError):
            raise SqsError("InvalidAttributeValue", "Invalid value for the parameter RedrivePolicy. Reason: Redrive "
                                                    "policy is not a valid JSON map.") from None
        if arn.split(":")[4:5] != [ACCOUNT]:
            raise invalid(f"Value {raw} for parameter RedrivePolicy is invalid. Reason: Dead-letter target owner should "
                          "be same as the source.")
        if arn.rsplit(":", 1)[-1] not in self.queues:
            raise invalid(f"Value {raw} for parameter RedrivePolicy is invalid. Reason: Dead letter target does not "
                          "exist.")
        if not 1 <= count <= 1000:
            raise invalid(f"Value {raw} for parameter RedrivePolicy is invalid. Reason: Invalid value for "
                          "maxReceiveCount: " + str(count) + ", valid values are from 1 to 1000 both inclusive.")
        return json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": count}, separators=(",", ":"))

    def _counts(self, q: Queue) -> tuple:
        now = self.clock.now()
        delayed = sum(1 for m in q.messages if m.receive_count == 0 and m.visible_at > now)
        hidden = sum(1 for m in q.messages if m.receive_count > 0 and m.visible_at > now)
        return len(q.messages) - delayed - hidden, hidden, delayed

    # -- queues
    def op_CreateQueue(self, p):
        name = p["QueueName"]
        attrs = dict(p.get("Attributes") or {})
        fifo = str(attrs.get("FifoQueue", "false")).lower() == "true"
        if fifo and not re.fullmatch(r"[A-Za-z0-9_-]{1,75}\.fifo", name):
            raise invalid("The name of a FIFO queue can only include alphanumeric characters, hyphens, or underscores, "
                          "must end with .fifo suffix and be 1 to 80 in length.")
        if not fifo and not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", name):
            raise invalid("Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length")
        checked = self._check_attrs(attrs, fifo, creating=True)
        if name in self.queues:
            q = self.queues[name]
            for k, v in checked.items():
                if q.attrs.get(k, DEFAULTS.get(k)) != v:
                    raise SqsError("QueueAlreadyExists", "A queue already exists with the same name and a different "
                                                         f"value for attribute {k}")
            return {"QueueUrl": q.url}
        now = self.clock.now()
        q = Queue(name, f"https://sqs.{self.region}.amazonaws.com/{ACCOUNT}/{name}",
                  f"arn:aws:sqs:{self.region}:{ACCOUNT}:{name}", {**DEFAULTS, **checked}, fifo, now, now)
        if fifo:
            q.attrs.setdefault("ContentBasedDeduplication", "false")
            q.attrs.setdefault("DeduplicationScope", "queue")
            q.attrs.setdefault("FifoThroughputLimit", "perQueue")
        q.tags = dict(p.get("tags") or {})
        self.queues[name] = q
        return {"QueueUrl": q.url}

    def op_DeleteQueue(self, p):
        del self.queues[self._queue(p).name]
        return {}

    def op_GetQueueUrl(self, p):
        q = self.queues.get(p["QueueName"])
        if q is None:
            raise SqsError(*NO_QUEUE)
        return {"QueueUrl": q.url}

    def op_ListQueues(self, p):
        prefix = p.get("QueueNamePrefix") or ""
        urls = [q.url for n, q in sorted(self.queues.items()) if n.startswith(prefix)]
        return {"QueueUrls": urls} if urls else {}

    def op_GetQueueAttributes(self, p):
        q = self._queue(p)
        names = p.get("AttributeNames") or []
        if not names:
            return {}
        visible, hidden, delayed = self._counts(q)
        every = {"QueueArn": q.arn, "ApproximateNumberOfMessages": str(visible),
                 "ApproximateNumberOfMessagesNotVisible": str(hidden),
                 "ApproximateNumberOfMessagesDelayed": str(delayed), "CreatedTimestamp": str(int(q.created)),
                 "LastModifiedTimestamp": str(int(q.modified))}
        every.update({k: q.attrs[k] for k in ("VisibilityTimeout", "MaximumMessageSize", "MessageRetentionPeriod",
                                              "DelaySeconds", "ReceiveMessageWaitTimeSeconds")})
        every.update({k: v for k, v in q.attrs.items() if k not in every and k != "SqsManagedSseEnabled"})
        every["SqsManagedSseEnabled"] = q.attrs.get("SqsManagedSseEnabled", "true")
        if q.fifo:
            every["FifoQueue"] = "true"
        if "All" in names:
            return {"Attributes": every}
        known = set(every) | set(RANGES) | FREE | set(READ_ONLY) | {"FifoQueue"}
        for n in names:
            if n not in known:
                raise SqsError("InvalidAttributeName", f"Unknown Attribute {n}.")
        return {"Attributes": {n: every[n] for n in names if n in every}}

    def op_SetQueueAttributes(self, p):
        q = self._queue(p)
        q.attrs.update(self._check_attrs(dict(p.get("Attributes") or {}), q.fifo, creating=False))
        q.modified = self.clock.now()
        return {}

    def op_PurgeQueue(self, p):
        q = self._queue(p)
        now = self.clock.now()
        if now - q.purged < 60:
            raise SqsError("AWS.SimpleQueueService.PurgeQueueInProgress",
                           f"Only one PurgeQueue operation on {q.name} is allowed every 60 seconds.", 403)
        q.purged = now
        q.messages.clear()
        return {}

    def op_TagQueue(self, p):
        self._queue(p).tags.update(p["Tags"])
        return {}

    def op_UntagQueue(self, p):
        q = self._queue(p)
        for k in p["TagKeys"]:
            q.tags.pop(k, None)
        return {}

    def op_ListQueueTags(self, p):
        q = self._queue(p)
        return {"Tags": dict(q.tags)} if q.tags else {}

    def op_ListDeadLetterSourceQueues(self, p):
        q = self._queue(p)
        urls = [s.url for s in self.queues.values()
                if json.loads(s.attrs.get("RedrivePolicy") or "{}").get("deadLetterTargetArn") == q.arn]
        return {"queueUrls": urls}

    # -- sending
    def _send(self, q: Queue, e: dict) -> dict:
        body = e.get("MessageBody")
        if not body:
            raise SqsError("MissingParameter", "The request must contain the parameter MessageBody.")
        delay = e.get("DelaySeconds")
        if delay is not None and not 0 <= delay <= 900:
            raise invalid(f"Value {delay} for parameter DelaySeconds is invalid. Reason: DelaySeconds must be >= 0 and "
                          "<= 900.")
        attrs = e.get("MessageAttributes") or {}
        for name, a in attrs.items():
            kind = a.get("DataType", "")
            base = kind.split(".", 1)[0]
            if base not in ("String", "Number", "Binary"):
                raise invalid(f"The type of message (user) attribute '{name}' is invalid. You must use only the "
                              "following supported type prefixes: Binary, Number, String.")
            if base == "Binary":
                if a.get("BinaryValue") in (None, b"", ""):
                    raise invalid(f"Message (user) attribute '{name}' must contain a non-empty value of type 'Binary'.")
            elif not a.get("StringValue"):
                raise invalid(f"Message (user) attribute '{name}' must contain a non-empty value of type 'String'.")
            elif base == "Number":
                try:
                    float(a["StringValue"])
                except ValueError:
                    raise invalid(f"Can't cast the value of message (user) attribute '{name}' to a number.") from None
        size = len(body.encode()) + sum(len(n.encode()) + len(a.get("DataType", "")) + len(str(a.get("StringValue") or "").encode())
                                        + len(a.get("BinaryValue") or b"") for n, a in attrs.items())
        if size > int(q.attrs["MaximumMessageSize"]):
            raise invalid("One or more parameters are invalid. Reason: Message must be shorter than "
                          f"{q.attrs['MaximumMessageSize']} bytes.")
        group, dedup = e.get("MessageGroupId"), e.get("MessageDeduplicationId")
        now = self.clock.now()
        out = {"MD5OfMessageBody": hashlib.md5(body.encode()).hexdigest()}
        if attrs:
            out["MD5OfMessageAttributes"] = md5_attributes(attrs)
        if q.fifo:
            if not group:
                raise SqsError("MissingParameter", "The request must contain the parameter MessageGroupId.")
            if dedup is None:
                if q.attrs.get("ContentBasedDeduplication") != "true":
                    raise invalid("The queue should either have ContentBasedDeduplication enabled or "
                                  "MessageDeduplicationId provided explicitly")
                dedup = hashlib.sha256(body.encode()).hexdigest()
            if delay is not None:
                raise invalid(f"Value {delay} for parameter DelaySeconds is invalid. Reason: The request include "
                              "parameter that is not valid for this queue type.")
            seen = q.dedup.get(dedup)
            if seen is not None and seen[2] > now:      # within five minutes: the first message's ids again
                out.update(MessageId=seen[0], SequenceNumber=seen[1])
                return out
        elif dedup is not None:
            raise invalid(f"Value {dedup} for parameter MessageDeduplicationId is invalid. Reason: The request include "
                          "parameter that is not valid for this queue type.")
        wait = delay if delay is not None else int(q.attrs["DelaySeconds"])
        m = Message(str(uuid.uuid4()), body, {k: dict(v) for k, v in attrs.items()}, now, now + wait, group, dedup)
        out["MessageId"] = m.message_id
        if q.fifo:
            q.sequence += 256
            m.sequence = str(q.sequence)
            q.dedup[dedup] = (m.message_id, m.sequence, now + 300)
            out["SequenceNumber"] = m.sequence
        q.messages.append(m)
        return out

    def op_SendMessage(self, p):
        return self._send(self._queue(p), p)

    def _batch(self, p: dict, kind: str) -> list:
        entries = p.get("Entries") or []
        if not entries:
            raise SqsError("AWS.SimpleQueueService.EmptyBatchRequest",
                           f"There should be at least one {kind}BatchRequestEntry in the request.")
        if len(entries) > 10:
            raise SqsError("AWS.SimpleQueueService.TooManyEntriesInBatchRequest",
                           f"Maximum number of entries per request are 10. You have sent {len(entries)}.")
        seen = set()
        for e in entries:
            if not ENTRY_ID.fullmatch(e["Id"]):
                raise SqsError("AWS.SimpleQueueService.InvalidBatchEntryId", "A batch entry id can only contain "
                               "alphanumeric characters, hyphens and underscores. It can be at most 80 letters long.")
            if e["Id"] in seen:
                raise SqsError("AWS.SimpleQueueService.BatchEntryIdsNotDistinct", f"Id {e['Id']} repeated.")
            seen.add(e["Id"])
        return entries

    @staticmethod
    def _batch_result(good: list, bad: list) -> dict:
        out = {}
        if good:
            out["Successful"] = good
        if bad:
            out["Failed"] = bad
        return out

    def _each(self, entries: list, action) -> dict:
        good, bad = [], []
        for e in entries:
            try:
                good.append({"Id": e["Id"], **(action(e) or {})})
            except SqsError as err:
                bad.append({"Id": e["Id"], "SenderFault": True, "Code": err.code, "Message": err.message})
        return self._batch_result(good, bad)

    def op_SendMessageBatch(self, p):
        q = self._queue(p)

        def one(e):
            r = self._send(q, e)
            return {"MessageId": r["MessageId"], "MD5OfMessageBody": r["MD5OfMessageBody"],
                    **{k: r[k] for k in ("MD5OfMessageAttributes", "SequenceNumber") if k in r}}

        return self._each(self._batch(p, "SendMessage"), one)

    # -- receiving
    def op_ReceiveMessage(self, p):
        q = self._queue(p)
        n = p.get("MaxNumberOfMessages", 1)
        if not 1 <= n <= 10:
            raise invalid(f"Value {n} for parameter MaxNumberOfMessages is invalid. Reason: Must be between 1 and 10, "
                          "if provided.")
        wait = p.get("WaitTimeSeconds", int(q.attrs["ReceiveMessageWaitTimeSeconds"]))
        if not 0 <= wait <= 20:
            raise invalid(f"Value {wait} for parameter WaitTimeSeconds is invalid. Reason: Must be >= 0 and <= 20, if "
                          "provided.")
        timeout = p.get("VisibilityTimeout", int(q.attrs["VisibilityTimeout"]))
        if not 0 <= timeout <= 43200:
            raise invalid(f"Value {timeout} for parameter VisibilityTimeout is invalid. Reason: Must be between 0 and "
                          "43200, if provided.")
        picked = self._pick(q, n)
        if not picked and wait:           # long polling: the simulated clock moves to the next message, or by the wait
            soon = [m.visible_at for m in q.messages if m.visible_at <= self.clock.now() + wait]
            self.clock.advance(max(0.0, min(soon) - self.clock.now()) if soon else wait)
            picked = self._pick(q, n)
        system = set(p.get("AttributeNames") or []) | set(p.get("MessageSystemAttributeNames") or [])
        wanted = p.get("MessageAttributeNames") or []
        now = self.clock.now()
        out = []
        for m in picked:
            m.receive_count += 1
            m.first_received = m.first_received or now
            m.visible_at = now + timeout
            m.handle = "sqssim" + secrets.token_urlsafe(48)
            q.handles.add(m.handle)
            row = {"MessageId": m.message_id, "ReceiptHandle": m.handle, "MD5OfBody": hashlib.md5(m.body.encode()).hexdigest(),
                   "Body": m.body}
            every = {"SenderId": ACCOUNT, "ApproximateFirstReceiveTimestamp": str(int(m.first_received * 1000)),
                     "ApproximateReceiveCount": str(m.receive_count), "SentTimestamp": str(int(m.sent * 1000))}
            if q.fifo:
                every.update(MessageDeduplicationId=m.dedup, MessageGroupId=m.group, SequenceNumber=m.sequence)
            elif m.group:
                every["MessageGroupId"] = m.group
            attrs = every if "All" in system else {k: every[k] for k in every if k in system}
            if attrs:
                row["Attributes"] = attrs
            chosen = {k: v for k, v in m.attributes.items()
                      if any(w in ("All", ".*", k) or (w.endswith(".*") and k.startswith(w[:-1])) for w in wanted)}
            if chosen:
                row["MD5OfMessageAttributes"] = md5_attributes(chosen)
                row["MessageAttributes"] = {k: {("BinaryValue" if "BinaryValue" in v and v["DataType"].startswith("Binary")
                                                 else "StringValue"): (self._bytes(v["BinaryValue"]) if "BinaryValue" in v and v["DataType"].startswith("Binary") else v.get("StringValue")),
                                                "DataType": v["DataType"]} for k, v in chosen.items()}
            out.append(row)
        return {"Messages": out} if out else {}

    @staticmethod
    def _bytes(v) -> bytes:
        return v.encode() if isinstance(v, str) else bytes(v)

    def _pick(self, q: Queue, n: int) -> list:
        now = self.clock.now()
        policy = json.loads(q.attrs.get("RedrivePolicy") or "{}")
        target = self.queues.get(policy.get("deadLetterTargetArn", "").rsplit(":", 1)[-1]) if policy else None
        picked, blocked = [], set()
        if q.fifo:
            blocked = {m.group for m in q.messages if m.receive_count > 0 and m.visible_at > now}
        for m in list(q.messages):
            if len(picked) >= n:
                break
            if m.visible_at > now or (q.fifo and m.group in blocked):
                if q.fifo and m.visible_at > now:
                    blocked.add(m.group)
                continue
            if target is not None and m.receive_count >= policy["maxReceiveCount"]:
                q.messages.remove(m)       # received too often: it moves to the dead-letter queue instead
                m.visible_at = now
                target.messages.append(m)
                continue
            picked.append(m)
        return picked

    def _by_handle(self, q: Queue, handle: str, quoted: bool) -> Optional[Message]:
        if handle not in q.handles:
            raise SqsError("ReceiptHandleIsInvalid", f"The input receipt handle \"{handle}\" is not a valid receipt "
                           "handle." if quoted else "The input receipt handle is invalid.", 404)
        return next((m for m in q.messages if m.handle == handle), None)

    def op_DeleteMessage(self, p):
        q = self._queue(p)
        m = self._by_handle(q, p["ReceiptHandle"], quoted=True)
        if m is not None:
            q.messages.remove(m)
        return {}

    def op_DeleteMessageBatch(self, p):
        q = self._queue(p)
        return self._each(self._batch(p, "DeleteMessage"),
                          lambda e: self.op_DeleteMessage({"QueueUrl": q.url, "ReceiptHandle": e["ReceiptHandle"]}))

    def _change(self, q: Queue, handle: str, timeout: int, quoted: bool):
        if not 0 <= timeout <= 43200:
            raise invalid(f"Value {timeout} for parameter VisibilityTimeout is invalid. Reason: VisibilityTimeout must "
                          "be an integer between 0 and 43200.")
        m = self._by_handle(q, handle, quoted)
        if m is None or m.visible_at <= self.clock.now():
            raise SqsError("InvalidParameterValue", f"Value {handle} for parameter ReceiptHandle is invalid. Reason: "
                           "Message does not exist or is not available for visibility timeout change.")
        m.visible_at = self.clock.now() + timeout

    def op_ChangeMessageVisibility(self, p):
        self._change(self._queue(p), p["ReceiptHandle"], p["VisibilityTimeout"], quoted=False)
        return {}

    def op_ChangeMessageVisibilityBatch(self, p):
        q = self._queue(p)
        return self._each(self._batch(p, "ChangeMessageVisibility"),
                          lambda e: self._change(q, e["ReceiptHandle"], e.get("VisibilityTimeout", 0), quoted=True))
