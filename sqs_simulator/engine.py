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

from .moves import Moves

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
BAD_CHAR = re.compile("[^\t\n\r\u0020-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")
ALLOWED_CHARS = "#x9 | #xA | #xD | [#x20-#xD7FF] | [#xE000-#xFFFD] | [#x10000-#x10FFFF]"
ID_CHARS = re.compile(r"[A-Za-z0-9!\"#$%&'()*+,\-./:;<=>?@\[\\\]^_`{|}~]{1,128}")
BASE64ISH = re.compile(r"[A-Za-z0-9+/=]+")
ALLOW_FORMAT = ("Invalid value for the parameter RedriveAllowPolicy. Reason: Amazon SQS can't create the redrive allow "
                "policy, as it\u2019s in an unsupported format.")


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


@dataclass
class Faults:
    """Opt-in delivery faults of standard queues, for testing idempotent consumers. Real standard queues may deliver
    a message twice, out of order, and return fewer messages than are visible; the simulator does none of that unless
    given a Faults. FIFO queues are never affected.

    duplicate: chance (0..1) that a received message stays visible, so a later receive delivers it again.
    shuffle: visible messages are picked in a random order instead of oldest first.
    short_receive: a receive returns a random number between 1 and the messages it could return.
    seed: seeds the random choices, so a failing test can be replayed.
    """
    duplicate: float = 0.0
    shuffle: bool = False
    short_receive: bool = False
    seed: Optional[int] = None

    def __post_init__(self):
        import random
        if not 0.0 <= self.duplicate <= 1.0:
            raise ValueError("duplicate must be between 0 and 1")
        self.random = random.Random(self.seed)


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
    system: dict = field(default_factory=dict)
    received_at: Optional[float] = None
    source_arn: Optional[str] = None
    receive_count: int = 0
    first_received: Optional[float] = None
    handle: Optional[str] = None
    delivery: set = field(default_factory=set)     # the receipt handles of the current delivery (FIFO)
    uid: str = field(default_factory=lambda: uuid.uuid4().hex)    # this copy (Faults duplicates share MessageId)
    duplicate: bool = False                                     # a Faults copy: never duplicated again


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
    handles: dict = field(default_factory=dict)     # receipt handle -> message id; every handle of a message works
    dedup: dict = field(default_factory=dict)        # dedup id -> (message id, sequence number, until)
    purged: float = -1e18
    sequence: int = field(default_factory=lambda: 18849496460467696128 + secrets.randbelow(10 ** 12) * 256)
    attempts: dict = field(default_factory=dict)    # ReceiveRequestAttemptId -> ids of the messages it returned


def attribute_bytes(attrs: dict) -> int:
    """What message attributes add to a message's size: names, types and values."""
    total = 0
    for name, a in attrs.items():
        value = a.get("StringValue") if a.get("StringValue") is not None else a.get("BinaryValue", b"")
        total += len(name.encode()) + len(a.get("DataType", "").encode()) + len(value if isinstance(value, bytes) else str(value).encode())
    return total


def _normalise_policy(text: str) -> str:
    """A queue policy as SQS gives it back: an account id as principal becomes that account's root ARN."""
    try:
        doc = json.loads(text)
    except ValueError:
        return text
    changed = False
    for st in doc.get("Statement") or [] if isinstance(doc, dict) else []:
        aws = (st.get("Principal") or {}).get("AWS") if isinstance(st.get("Principal"), dict) else None
        if isinstance(aws, str) and re.fullmatch(r"\d{12}", aws):
            st["Principal"]["AWS"], changed = f"arn:aws:iam::{aws}:root", True
        elif isinstance(aws, list) and any(isinstance(a, str) and re.fullmatch(r"\d{12}", a) for a in aws):
            st["Principal"]["AWS"] = [f"arn:aws:iam::{a}:root" if re.fullmatch(r"\d{12}", str(a)) else a for a in aws]
            changed = True
    return json.dumps(doc, separators=(",", ":")) if changed else text


def _receive_shape(p: dict) -> str:
    """What a retried receive must repeat to be the same receive: every parameter but the wait."""
    return json.dumps({k: v for k, v in p.items() if k not in ("QueueUrl", "WaitTimeSeconds", "ReceiveRequestAttemptId")},
                      sort_keys=True, default=str)


def number_text(value: str) -> str:
    """A Number attribute as SQS gives it back: trailing zeros of a fraction dropped ("42.50" -> "42.5")."""
    if "." in value and "e" not in value.lower():
        value = value.rstrip("0").rstrip(".")
    return value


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
    return hashlib.md5(buf, usedforsecurity=False).hexdigest()


class Engine(Moves):
    def __init__(self, clock: Optional[Clock] = None, faults: Optional[Faults] = None):
        self.faults = faults
        self.regions: dict = {}        # region -> {name: Queue}: the same name in two regions is two queues
        self.deleted: dict = {}        # (region, name) -> when it was deleted: the name is refused for 60 seconds
        self.queues: dict = self.regions.setdefault("us-east-1", {})     # the queues of the region of the current call
        self.handles: dict = {}        # receipt handle -> queue name, to tell a handle of another queue
        self.clock = clock or Clock()
        self.region = "us-east-1"

    def call(self, operation: str, params: dict, request: dict) -> dict:
        method = getattr(self, "op_" + operation, None)
        if method is None:
            raise NotSimulated(f"sqs.{operation} is not simulated")
        self.region = request.get("region") or "us-east-1"
        self.queues = self.regions.setdefault(self.region, {})
        return method(params)

    def find(self, name: str, region: Optional[str] = None) -> Optional[Queue]:
        """A queue by name; without a region, the one region that has it (the first in creation order otherwise)."""
        if region is not None:
            return self.regions.get(region, {}).get(name)
        return next((qs[name] for qs in self.regions.values() if name in qs), None)

    # -- helpers
    def _queue(self, p: dict) -> Queue:
        url = p["QueueUrl"]
        q = self.queues.get(url.rstrip("/").rsplit("/", 1)[-1])
        if q is None:
            raise SqsError(*NO_QUEUE)
        self._expire(q)
        return q

    def _check_attrs(self, attrs: dict, fifo: bool, creating: bool, queue_arn: str = "") -> dict:
        if attrs.get("KmsMasterKeyId") and str(attrs.get("SqsManagedSseEnabled", "")).lower() == "true":
            raise SqsError("InvalidAttributeName", "You can use one type of server-side encryption (SSE) at one time. You "
                                                   "can either enable KMS SSE or SQS SSE.")
        out = {}
        for name, value in attrs.items():
            if name == "FifoQueue" and creating and fifo:
                continue
            if name == "FifoQueue" and fifo and not creating:
                raise SqsError("InvalidAttributeValue", "Invalid value for the parameter FifoQueue. Reason: Modifying "
                                                        "queue type is not supported.")
            if name in RANGES:
                lo, hi = RANGES[name]
                if not str(value).lstrip("-").isdigit() or not lo <= int(value) <= hi:
                    raise SqsError("InvalidAttributeValue", f"Invalid value for the parameter {name}.")
                out[name] = str(int(value))
            elif name == "Policy" and value != "":
                out[name] = _normalise_policy(str(value))
            elif name in ("RedrivePolicy", "RedriveAllowPolicy", "Policy") and value == "":
                out[name] = None                    # an empty string removes the attribute
            elif name == "RedrivePolicy":
                out[name] = self._redrive(value, fifo, queue_arn)
            elif name == "RedriveAllowPolicy":
                out[name] = self._redrive_allow(value, self.region)
            elif name == "SqsManagedSseEnabled" and str(value).lower() not in ("true", "false"):
                raise SqsError("InvalidAttributeValue", "Invalid value for the parameter SqsManagedSseEnabled.")
            elif name in FREE and (fifo or name not in ("ContentBasedDeduplication", "DeduplicationScope",
                                                         "FifoThroughputLimit")):
                choices = {"DeduplicationScope": ("queue", "messageGroup"),
                           "FifoThroughputLimit": ("perQueue", "perMessageGroupId")}.get(name)
                if choices and value not in choices:
                    raise SqsError("InvalidAttributeValue", f"Invalid value for the parameter {name}. Reason: not a "
                                                            "supported value.")
                out[name] = str(value)
            else:
                raise SqsError("InvalidAttributeName", f"Unknown Attribute {name}.")
        return out

    @staticmethod
    def _sse(attrs: dict, changes: dict) -> dict:
        """One kind of server-side encryption at a time (recorded): a KMS key turns SQS-managed SSE off and brings
        KmsDataKeyReusePeriodSeconds (300); turning SQS-managed SSE on removes the KMS key."""
        if changes.get("KmsMasterKeyId") == "":            # an empty key turns SSE-KMS off (recorded)
            attrs.pop("KmsMasterKeyId", None)
            attrs.pop("KmsDataKeyReusePeriodSeconds", None)
        if changes.get("KmsMasterKeyId"):
            attrs["SqsManagedSseEnabled"] = "false"
            attrs.setdefault("KmsDataKeyReusePeriodSeconds", "300")
        elif str(changes.get("SqsManagedSseEnabled", "")).lower() == "true":
            attrs.pop("KmsMasterKeyId", None)
            attrs.pop("KmsDataKeyReusePeriodSeconds", None)
        return attrs

    @staticmethod
    def _redrive_allow(raw: str, region: str = "") -> str:
        try:
            policy = json.loads(raw)
            kind = policy["redrivePermission"]
        except (ValueError, TypeError, KeyError):
            raise SqsError("InvalidAttributeValue", ALLOW_FORMAT) from None
        if kind not in ("allowAll", "denyAll", "byQueue"):
            raise SqsError("InvalidAttributeValue", ALLOW_FORMAT)
        if "sourceQueueArns" in policy and not isinstance(policy["sourceQueueArns"], list):
            raise SqsError("InvalidAttributeValue", ALLOW_FORMAT)
        if kind == "byQueue" and len(policy.get("sourceQueueArns") or []) > 10:
            raise invalid(f"Value {raw} for parameter RedriveAllowPolicy is invalid. Reason: Amazon SQS can't create "
                          "the redrive allow policy. The maximum number of source queue ARNs you can specify is 10.")
        if kind == "byQueue" and not policy.get("sourceQueueArns"):
            raise invalid(f"Value {raw} for parameter RedriveAllowPolicy is invalid. Reason: Amazon SQS can't create "
                          "the redrive allow policy. When you specify the byQueue permission type, you must also specify "
                          "one or more sourceQueueArns values.")
        if kind == "byQueue" and any(str(a).split(":")[3:4] != [region] for a in policy.get("sourceQueueArns") or []
                                     if region):
            raise invalid(f"Value {raw} for parameter RedriveAllowPolicy is invalid. Reason: Amazon SQS can't create "
                          "the redrive allow policy. All source queue ARNs must be in the same region as the current SQS "
                          "queue.")
        if kind != "byQueue" and policy.get("sourceQueueArns"):
            raise invalid(f"Value {raw} for parameter RedriveAllowPolicy is invalid. Reason: Amazon SQS can't create "
                          "the redrive allow policy. To specify one or more source queue ARNs, you must set "
                          "redrivePermission to byQueue.")
        return raw

    def _redrive(self, raw: str, fifo: bool = False, source_arn: str = "") -> str:
        def bad(reason: str) -> SqsError:
            return invalid(f"Value {raw} for parameter RedrivePolicy is invalid. Reason: {reason}")
        try:
            policy = json.loads(raw)
            if not isinstance(policy, dict):
                raise ValueError
        except (ValueError, TypeError):
            raise SqsError("InvalidAttributeValue", "Invalid value for the parameter RedrivePolicy. Reason: Redrive "
                                                    "policy is not a valid JSON map.") from None
        if "maxReceiveCount" not in policy:
            raise bad("Redrive policy does not contain mandatory attribute: maxReceiveCount.")
        if "deadLetterTargetArn" not in policy:
            raise bad("Redrive policy does not contain mandatory attribute: deadLetterTargetArn.")
        if set(policy) - {"maxReceiveCount", "deadLetterTargetArn"}:
            raise bad("Only following attributes are supported: [maxReceiveCount, deadLetterTargetArn].")
        arn = str(policy["deadLetterTargetArn"])
        try:
            count = int(policy["maxReceiveCount"])
        except (ValueError, TypeError):
            raise bad(f"Invalid value for maxReceiveCount: {policy['maxReceiveCount']}, valid values are from 1 to 1000 "
                      "both inclusive.") from None
        if not re.fullmatch(r"arn:aws[a-z-]*:sqs:[a-z0-9-]+:\d{12}:[A-Za-z0-9_.-]+", arn):
            raise bad("Invalid value for deadLetterTargetArn.")
        if arn.split(":")[3] != self.region:
            raise bad("Dead-letter target must be in same region as the source.")
        if arn.split(":")[4:5] != [ACCOUNT]:
            raise invalid(f"Value {raw} for parameter RedrivePolicy is invalid. Reason: Dead-letter target owner should "
                          "be same as the source.")
        if arn.rsplit(":", 1)[-1] not in self.queues:
            raise invalid(f"Value {raw} for parameter RedrivePolicy is invalid. Reason: Dead letter target does not "
                          "exist.")
        if not 1 <= count <= 1000:
            raise invalid(f"Value {raw} for parameter RedrivePolicy is invalid. Reason: Invalid value for "
                          "maxReceiveCount: " + str(count) + ", valid values are from 1 to 1000 both inclusive.")
        target = self.queues[arn.rsplit(":", 1)[-1]]
        if target.fifo != fifo:
            raise bad("Dead-letter queue must be same type of queue as the source..")
        allow = json.loads(target.attrs.get("RedriveAllowPolicy") or "{}")
        kind = allow.get("redrivePermission", "allowAll")
        if kind == "denyAll" or (kind == "byQueue" and source_arn not in (allow.get("sourceQueueArns") or [])):
            raise invalid(f"Value RedrivePolicy(maxReceiveCount={count}, deadLetterTargetArn={arn}) for parameter "
                          "RedrivePolicy is invalid. Reason: The value for the dead-letter queue's RedriveAllowPolicy "
                          "attribute prevents you from completing this request.")
        return json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": count}, separators=(",", ":"))

    @staticmethod
    def _check_fifo_pair(attrs: dict):
        if attrs.get("FifoThroughputLimit") == "perMessageGroupId" and attrs.get("DeduplicationScope") != "messageGroup":
            raise SqsError("InvalidAttributeValue", "Invalid value for the parameter FifoThroughputLimit. Reason: To set "
                           "FifoThroughputLimit to perMessageGroupId, the DeduplicationScope must be messageGroup.")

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
        arn = f"arn:aws:sqs:{self.region}:{ACCOUNT}:{name}"
        checked = self._check_attrs(attrs, fifo, creating=True, queue_arn=arn)
        self._check_fifo_pair(checked)
        self._check_tags(p.get("tags") or {}, name, 0, required=False)
        if name in self.queues:
            q = self.queues[name]
            for k, v in checked.items():
                if q.attrs.get(k, DEFAULTS.get(k)) != v:
                    raise SqsError("QueueAlreadyExists", "A queue already exists with the same name and a different "
                                                         f"value for attribute {k}")
            if p.get("tags") and dict(p["tags"]) != q.tags:
                raise SqsError("QueueAlreadyExists", "A queue already exists with the same name and a different value "
                                                     "for tags ")
            return {"QueueUrl": q.url}
        checked = {k: v for k, v in checked.items() if v is not None}
        checked = self._sse({**DEFAULTS, **checked}, checked)
        now = self.clock.now()
        if now - self.deleted.get((self.region, name), -1e18) < 60:
            raise SqsError("AWS.SimpleQueueService.QueueDeletedRecently", "You must wait 60 seconds after deleting a "
                                                                          "queue before you can create another with the same name.")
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
        name = self._queue(p).name
        del self.queues[name]
        self.deleted[(self.region, name)] = self.clock.now()
        return {}

    def op_GetQueueUrl(self, p):
        owner = p.get("QueueOwnerAWSAccountId")
        if owner is not None and owner != ACCOUNT:
            raise SqsError("InvalidAddress", f"The address https://sqs.{self.region}.amazonaws.com/ is not valid for this "
                                             "endpoint.", 404)
        q = self.queues.get(p["QueueName"])
        if q is None:
            raise SqsError(*NO_QUEUE)
        return {"QueueUrl": q.url}

    def op_ListQueues(self, p):
        if p.get("MaxResults") is not None and not 0 <= p["MaxResults"] <= 1000:      # 0 counts as not given
            raise invalid("Value for parameter MaxResults is invalid. Reason: MaxResults must be an integer between 1 "
                          "and 1000.")
        prefix = p.get("QueueNamePrefix") or ""
        urls = [q.url for n, q in sorted(self.queues.items()) if n.startswith(prefix)]
        shape = hashlib.md5(f"{self.region}|{prefix}".encode(), usedforsecurity=False).hexdigest()[:8]     # MaxResults may change (recorded)
        start = 0
        if p.get("NextToken") is not None:                 # recorded: each refusal below
            if not p.get("MaxResults"):
                raise invalid("MaxResults is a mandatory parameter when you provide a value for NextToken.")
            m = re.fullmatch(r"sim-(\d+)-([0-9a-f]{8})", str(p["NextToken"]))
            if m is None:
                raise invalid("Invalid or expired next token.")
            if m.group(2) != shape:
                raise invalid("Invalid NextToken value. If you are passing in NextToken, you must not change the other "
                              "request parameters.")
            start = int(m.group(1))
        size = p.get("MaxResults") or 1000                 # pages only when MaxResults is given (recorded)
        page = urls[start:start + size]
        out = {"QueueUrls": page} if page else {}
        if p.get("MaxResults") and start + size < len(urls):
            out["NextToken"] = f"sim-{start + size}-{shape}"
        return out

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
        every.update({k: v for k, v in q.attrs.items() if k not in every and k != "SqsManagedSseEnabled"
                      and (k != "KmsDataKeyReusePeriodSeconds" or q.attrs.get("KmsMasterKeyId"))})
        every["SqsManagedSseEnabled"] = q.attrs.get("SqsManagedSseEnabled", "true")
        if q.fifo:
            every["FifoQueue"] = "true"
        if "All" in names:
            return {"Attributes": every}
        known = set(every) | set(RANGES) | FREE | set(READ_ONLY) | {"FifoQueue"}
        for n in names:
            if not q.fifo and n in ("DeduplicationScope", "FifoThroughputLimit"):
                raise SqsError("InvalidAttributeName", f"The request includes the {n} attribute, which is only valid for "
                                                       "FIFO queues.")
            if n not in known or (not q.fifo and n in ("FifoQueue", "ContentBasedDeduplication")):
                raise SqsError("InvalidAttributeName", f"Unknown Attribute {n}.")
        found = {n: every[n] for n in names if n in every}
        return {"Attributes": found} if found else {}

    def op_SetQueueAttributes(self, p):
        q = self._queue(p)
        changes = self._check_attrs(dict(p.get("Attributes") or {}), q.fifo, creating=False, queue_arn=q.arn)
        self._check_fifo_pair({**q.attrs, **changes})
        for k, v in changes.items():
            if v is None:
                q.attrs.pop(k, None)
            else:
                q.attrs[k] = v
        self._sse(q.attrs, changes)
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

    @staticmethod
    def _check_tags(tags: dict, queue: str, existing: int, required: bool = True):
        if required and not tags:
            raise SqsError("MissingParameter", "The request must contain the parameter Tags.")
        for k, v in tags.items():
            if not 1 <= len(k) <= 128:
                raise invalid("Tag keys must be between 1 and 128 characters in length.")
            if len(v) > 256:
                raise invalid("Tag values must be between 0 and 256 characters in length.")
            if k.lower().startswith("aws:"):
                raise invalid("Caller is an end user and not allowed to mutate system tags")
        if existing + len(tags) > 50:
            raise invalid(f"Too many tags added for queue {queue}.")

    def op_TagQueue(self, p):
        q = self._queue(p)
        self._check_tags(p.get("Tags") or {}, q.name, len(set(q.tags) - set(p.get("Tags") or {})))
        q.tags.update(p["Tags"])
        return {}

    def op_UntagQueue(self, p):
        q = self._queue(p)
        if not p.get("TagKeys"):
            raise SqsError("MissingParameter", "The request must contain the parameter TagKeys.")
        if any(not 1 <= len(k) <= 128 for k in p["TagKeys"]):
            raise invalid("Tag keys must be between 1 and 128 characters in length.")
        for k in p["TagKeys"]:
            q.tags.pop(k, None)
        return {}

    def op_ListQueueTags(self, p):
        q = self._queue(p)
        return {"Tags": dict(q.tags)} if q.tags else {}

    def op_ListDeadLetterSourceQueues(self, p):
        if p.get("MaxResults") is not None and not 0 <= p["MaxResults"] <= 1000:     # 0 counts as not given
            raise invalid("Value for parameter MaxResults is invalid. Reason: MaxResults must be an integer between 1 "
                          "and 1000.")
        q = self._queue(p)
        urls = [s.url for _, s in sorted(self.queues.items())
                if json.loads(s.attrs.get("RedrivePolicy") or "{}").get("deadLetterTargetArn") == q.arn]
        start = int(p["NextToken"][4:]) if str(p.get("NextToken") or "").startswith("sim-") else 0
        size = p.get("MaxResults") or len(urls)
        page = urls[start:start + size]
        out = {"queueUrls": page} if page else {}
        if start + size < len(urls):
            out["NextToken"] = f"sim-{start + size}"
        return out

    # -- sending
    def _send(self, q: Queue, e: dict) -> dict:
        body = e.get("MessageBody")
        if not body:
            raise SqsError("MissingParameter", "The request must contain the parameter MessageBody.")
        delay = e.get("DelaySeconds")
        if delay is not None and not 0 <= delay <= 900:
            raise invalid(f"Value {delay} for parameter DelaySeconds is invalid. Reason: DelaySeconds must be >= 0 and "
                          "<= 900.")
        found = BAD_CHAR.search(body)
        if found:
            raise SqsError("InvalidMessageContents", f"Invalid binary character '#x{ord(found.group()):X}' was found in "
                           f"the message body, the set of allowed characters is {ALLOWED_CHARS}.")
        attrs = e.get("MessageAttributes") or {}
        if len(attrs) > 10:
            raise invalid(f"Number of message attributes [{len(attrs)}] exceeds the allowed maximum [10].")
        for name, a in attrs.items():
            self._check_attribute(name, a, "(user) ")
        system = e.get("MessageSystemAttributes") or {}
        for name, a in system.items():
            if name != "AWSTraceHeader":
                raise invalid(f"Message system attribute name '{name}' is invalid.")
            self._check_attribute(name, a, "", system=True)
        size = len(body.encode()) + sum(len(n.encode()) + len(a.get("DataType", "")) + len(str(a.get("StringValue") or "").encode())
                                        + len(a.get("BinaryValue") or b"") for n, a in attrs.items())
        if size > int(q.attrs["MaximumMessageSize"]):
            raise invalid("One or more parameters are invalid. Reason: Message must be shorter than "
                          f"{q.attrs['MaximumMessageSize']} bytes.")
        group, dedup = e.get("MessageGroupId"), e.get("MessageDeduplicationId")
        for label, value in (("MessageGroupId", group), ("MessageDeduplicationId", dedup if q.fifo else None)):
            if value is not None and not ID_CHARS.fullmatch(value) and not (q.fifo and label == "MessageGroupId"
                                                                            and value == ""):
                raise invalid(f"Value {value} for parameter {label} is invalid. Reason: {label} can only include "
                              "alphanumeric and punctuation characters. 1 to 128 in length.")
        now = self.clock.now()
        out = {"MD5OfMessageBody": hashlib.md5(body.encode(), usedforsecurity=False).hexdigest()}
        if attrs:
            out["MD5OfMessageAttributes"] = md5_attributes(attrs)
        if system:
            out["MD5OfMessageSystemAttributes"] = md5_attributes(system)
        if q.fifo:
            if not group:
                raise SqsError("MissingParameter", "The request must contain the parameter MessageGroupId.")
            if dedup is None:
                if q.attrs.get("ContentBasedDeduplication") != "true":
                    raise invalid("The queue should either have ContentBasedDeduplication enabled or "
                                  "MessageDeduplicationId provided explicitly")
                dedup = hashlib.sha256(body.encode()).hexdigest()
            if delay:
                raise invalid(f"Value {delay} for parameter DelaySeconds is invalid. Reason: The request include "
                              "parameter that is not valid for this queue type.")
            delay = None                    # DelaySeconds=0 is accepted on a FIFO queue, and the queue's delay applies
            scope = (group, dedup) if q.attrs.get("DeduplicationScope") == "messageGroup" else dedup
            seen = q.dedup.get(scope)
            if seen is not None and seen[2] > now:      # within five minutes: the first message's ids again
                out.update(MessageId=seen[0], SequenceNumber=seen[1])
                return out
        elif dedup is not None:
            raise invalid(f"Value {dedup} for parameter MessageDeduplicationId is invalid. Reason: The request include "
                          "parameter that is not valid for this queue type.")
        wait = delay if delay is not None else int(q.attrs["DelaySeconds"])
        m = Message(str(uuid.uuid4()), body, {k: dict(v) for k, v in attrs.items()}, now, now + wait, group, dedup)
        m.system = {k: dict(v) for k, v in system.items()}
        out["MessageId"] = m.message_id
        if q.fifo:
            q.sequence += 256
            m.sequence = str(q.sequence)
            q.dedup[scope] = (m.message_id, m.sequence, now + 300)
            out["SequenceNumber"] = m.sequence
        q.messages.append(m)
        return out

    @staticmethod
    def _check_attribute(name: str, a: dict, user: str, system: bool = False):
        what = f"Message {user}attribute" if not system else "Message system attribute"
        if not system:
            if name == "":
                raise invalid("The request must contain non-empty message (user) attribute names.")
            if len(name.encode()) > 256:
                raise invalid("Message (user) attribute name must be shorter than 256 bytes.")
            odd = re.search(r"[^A-Za-z0-9_.-]", name)
            if odd:
                raise invalid("Message (user) attribute name contains invalid non-alphanumeric character "
                              f"'#x{ord(odd.group()):X}'. You can use only alphanumeric characters, hyphens (-), "
                              "underscores (_), or periods (.).")
            if name.lower().startswith(("aws.", "amazon.")):
                raise invalid("You can't use message attribute names beginning with 'AWS.' or 'Amazon'. These strings "
                              "are reserved for internal use.")
            if name.startswith("."):
                raise invalid("Message (user) attribute name must not begin with character '.'.")
            if name.endswith("."):
                raise invalid("Message (user) attribute name must not end with character '.'.")
            if ".." in name:
                raise invalid("Message (user) attribute name must not have successive '.' characters.")
        if a.get("StringListValues") or a.get("BinaryListValues"):
            raise NotSimulated(f"{what} '{name}' with a list of values is not simulated (SQS reserves it for later use)")
        kind = a.get("DataType", "")
        if kind == "":
            raise invalid(f"{what} '{name}' must contain a non-empty attribute type.")
        base = kind.split(".", 1)[0]
        if base not in ("String", "Number", "Binary") or kind.endswith("."):
            raise invalid(f"The type of message {user}attribute '{name}' is invalid. You must use only the "
                          "following supported type prefixes: Binary, Number, String.")
        text, binary = a.get("StringValue"), a.get("BinaryValue")
        if text is not None and binary is not None:
            raise invalid(f"{what} '{name}' must have a single value.")
        if base == "Binary":
            if text is not None:
                raise invalid(f"{what} '{name}' with type 'Binary' must use field 'Binary'.")
            if binary in (None, b"", ""):
                raise invalid(f"{what} '{name}' must contain a non-empty value of type 'Binary'.")
            return
        if binary is not None:
            raise invalid(f"{what} '{name}' with type '{base}' must use field 'String'.")
        if not text:
            raise invalid(f"{what} '{name}' must contain a non-empty value of type '{base}'.")
        found = BAD_CHAR.search(text)
        if found:
            raise invalid(f"{what} '{name}' value contains invalid binary character '#x{ord(found.group()):X}'. You must "
                          f"use only the following supported characters: {ALLOWED_CHARS}.")
        if base == "Number" and not system:
            import decimal
            try:
                number = decimal.Decimal(text)
                if not number.is_finite():
                    raise decimal.InvalidOperation
            except decimal.InvalidOperation:
                raise invalid(f"Can't cast the value of message (user) attribute '{name}' to a number.") from None
            if len(number.as_tuple().digits) > 38:
                raise invalid(f"Message (user) attribute '{name}' number value [{text}] must contain fewer than 38 "
                              "precision digits.")
            if number != 0 and not decimal.Decimal("1e-128") <= abs(number) < decimal.Decimal("1e126"):
                raise invalid(f"Message (user) attribute '{name}' number value [{text}] must be between 10^-128 and "
                              "10^126.")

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

        entries = self._batch(p, "SendMessage")
        size = sum(len(e.get("MessageBody", "").encode()) + attribute_bytes(e.get("MessageAttributes") or {}) for e in entries)
        if size > 1048576:
            raise SqsError("AWS.SimpleQueueService.BatchRequestTooLong", "Batch requests cannot be longer than 1048576 "
                           f"bytes. You have sent {size} bytes.")
        if q.fifo:          # on a FIFO queue one entry that cannot be accepted fails the whole request
            probe = Queue(q.name, q.url, q.arn, dict(q.attrs), True, q.created, q.modified)
            probe.dedup, probe.sequence = dict(q.dedup), q.sequence
            for e in entries:
                try:
                    self._send(probe, e)
                except SqsError as err:
                    text = err.message
                    if "can only include alphanumeric" in text:
                        text = text.split("Reason: ", 1)[1].rstrip(".")
                    raise invalid(text) from None

        def one(e):
            position = entries.index(e) + 1
            if not e.get("MessageBody"):
                raise SqsError("EmptyValue", f"No Value Found for SendMessageBatchRequestEntry.{position}.MessageBody.")
            try:
                r = self._send(q, e)
            except SqsError as err:
                if "not valid for this queue type" in err.message:
                    raise invalid("The request include parameter that is not valid for this queue type") from None
                if "Message must be shorter than" in err.message:
                    raise invalid(err.message.replace("are invalid", "cannot be validated")) from None
                raise
            return {"MessageId": r["MessageId"], "MD5OfMessageBody": r["MD5OfMessageBody"],
                    **{k: r[k] for k in ("MD5OfMessageAttributes", "MD5OfMessageSystemAttributes", "SequenceNumber")
                       if k in r}}

        return self._each(entries, one)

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
        attempt = p.get("ReceiveRequestAttemptId") if q.fifo else None
        if attempt is not None and not re.fullmatch(r"[!-~]{1,128}", attempt):
            raise invalid(f"Value {attempt} for parameter ReceiveRequestAttemptId is invalid. Reason: "
                          "ReceiveRequestAttemptId can only include alphanumeric and punctuation characters. 1 to 128 in "
                          "length.")
        retried = False
        if attempt is not None and self.clock.now() - q.__dict__.get("attempt_times", {}).get(attempt, -1e18) >= 300:
            q.attempts.pop(attempt, None)                       # an attempt id lasts five minutes (recorded)
        empty = q.__dict__.setdefault("empty_attempts", {})
        if attempt is not None and attempt in empty and self.clock.now() - empty[attempt] >= 300:
            del empty[attempt]
        if attempt is not None and attempt in empty:
            raise invalid(f"Value {attempt} for parameter ReceiveRequestAttemptId is invalid. Reason: The "
                          "receiveRequestAttemptId is not valid anymore since the receive call is not retryable.")
        if attempt is not None and attempt in q.attempts:       # the same receive again: the same messages again
            now = self.clock.now()
            picked = [m for m in q.messages if m.message_id in q.attempts[attempt]]
            same = q.__dict__.get("attempt_params", {}).get(attempt) == _receive_shape(p) and \
                attempt not in q.__dict__.get("spent_attempts", set())
            if not same or len(picked) != len(q.attempts[attempt]) or any(m.visible_at <= now for m in picked):
                raise invalid(f"Value {attempt} for parameter ReceiveRequestAttemptId is invalid. Reason: The "
                              "receiveRequestAttemptId is not valid anymore since the receive call is not retryable.")
            retried = True
        else:
            picked = self._pick(q, n)
        if not picked and wait and not retried:           # long polling: the simulated clock moves to the next message, or by the wait
            soon = [m.visible_at for m in q.messages if m.visible_at <= self.clock.now() + wait]
            self.clock.advance(max(0.0, min(soon) - self.clock.now()) if soon else wait)
            picked = self._pick(q, n)
        system = set(p.get("AttributeNames") or []) | set(p.get("MessageSystemAttributeNames") or [])
        wanted = p.get("MessageAttributeNames") or []
        now = self.clock.now()
        out = []
        if attempt is not None and not picked and not retried:   # a receive that found nothing cannot be retried
            empty[attempt] = self.clock.now()
        if attempt is not None and picked:
            q.attempts[attempt] = [m.message_id for m in picked]
            if not retried:                      # the five minutes run from the first receive, not from retries
                q.__dict__.setdefault("attempt_times", {})[attempt] = self.clock.now()
            q.__dict__.setdefault("attempt_params", {})[attempt] = _receive_shape(p)
        for m in picked:
            m.receive_count += 0 if retried else 1
            m.first_received = m.first_received or now
            m.visible_at = now + timeout
            m.received_at = now
            m.handle = "sqssim" + secrets.token_urlsafe(48)
            m.delivery = (m.delivery | {m.handle}) if retried else {m.handle}   # a retried receive keeps the earlier handle
            q.handles[m.handle] = m.uid
            if not q.fifo and not m.duplicate and self.faults and self.faults.duplicate and \
                    self.faults.random.random() < self.faults.duplicate:
                # Faults.duplicate: a second copy stays behind, visible now; deleting this delivery does not delete it
                q.messages.append(Message(m.message_id, m.body, {k: dict(v) for k, v in m.attributes.items()}, m.sent,
                                          now, m.group, None, None, dict(m.system), receive_count=m.receive_count,
                                          first_received=m.first_received, source_arn=m.source_arn, duplicate=True))
            self.handles[m.handle] = q.name
            row = {"MessageId": m.message_id, "ReceiptHandle": m.handle, "MD5OfBody": hashlib.md5(m.body.encode(), usedforsecurity=False).hexdigest(),
                   "Body": m.body}
            every = {"SenderId": ACCOUNT, "ApproximateFirstReceiveTimestamp": str(int(m.first_received * 1000)),
                     "ApproximateReceiveCount": str(m.receive_count), "SentTimestamp": str(int(m.sent * 1000))}
            if q.fifo:
                every.update(MessageDeduplicationId=m.dedup, MessageGroupId=m.group, SequenceNumber=m.sequence)
            elif m.group:
                every["MessageGroupId"] = m.group
            if m.source_arn:
                every["DeadLetterQueueSourceArn"] = m.source_arn
            if "AWSTraceHeader" in m.system:
                every["AWSTraceHeader"] = m.system["AWSTraceHeader"].get("StringValue")
            attrs = every if "All" in system else {k: every[k] for k in every if k in system}
            if attrs:
                row["Attributes"] = attrs
            chosen = {k: v for k, v in m.attributes.items()
                      if any(w in ("All", ".*", k) or (w.endswith("*") and k.startswith(w[:-1].rstrip(".")))
                             for w in wanted)}
            chosen = {k: ({**v, "StringValue": number_text(v["StringValue"])}
                          if v["DataType"].startswith("Number") and v.get("StringValue") is not None else v)
                      for k, v in chosen.items()}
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
        picked, blocked = [], set()     # FIFO: a message in flight holds back the later messages of its group
        faults = None if q.fifo else self.faults
        order = list(q.messages)
        if faults and faults.shuffle:
            faults.random.shuffle(order)
        if faults and faults.short_receive and n > 1:
            n = faults.random.randint(1, n)
        for m in order:
            if len(picked) >= n:
                break
            if m.visible_at > now or (q.fifo and m.group in blocked):
                if q.fifo and m.visible_at > now:
                    blocked.add(m.group)
                continue
            if target is not None and m.receive_count >= policy["maxReceiveCount"]:
                q.messages.remove(m)       # received too often: it moves to the dead-letter queue instead
                m.visible_at = now
                m.source_arn = q.arn
                if target.fifo:            # real SQS gives the moved message a new deduplication id and sequence
                    target.sequence += 256
                    m.sequence, m.dedup = str(target.sequence), str(uuid.uuid4())
                target.messages.append(m)
                continue
            picked.append(m)
        return picked

    def _by_handle(self, q: Queue, handle: str, quoted: bool) -> Optional[Message]:
        """The message a receipt handle belongs to, or None when it is gone. On real SQS every handle a message was
        received with keeps working, also after the message was received again."""
        if handle == "":
            raise SqsError("MissingParameter", "The request must contain the parameter ReceiptHandle.")
        if handle not in q.handles:
            if handle in self.handles:
                raise SqsError("ReceiptHandleIsInvalid", f"The receipt handle \"{handle}\" is not valid for this "
                               "queue.", 404)
            raise SqsError("ReceiptHandleIsInvalid", f"The input receipt handle \"{handle}\" is not a valid receipt "
                           "handle." if quoted and BASE64ISH.fullmatch(handle) else "The input receipt handle is invalid.",
                           404)
        m = next((m for m in q.messages if m.uid == q.handles[handle]), None)
        if m is not None and q.fifo and (handle not in m.delivery or m.visible_at <= self.clock.now()):
            raise SqsError("InvalidParameterValue", f"Value {handle} for parameter ReceiptHandle is invalid. Reason: The "
                                                    "receipt handle has expired.")
        return m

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
        if m is None:
            raise SqsError("InvalidParameterValue", f"Value {handle} for parameter ReceiptHandle is invalid. Reason: "
                           "Message does not exist or is not available for visibility timeout change.")
        now = self.clock.now()
        if timeout and m.received_at is not None and now - m.received_at + timeout > 43200:
            raise invalid(f"Value {timeout} for parameter VisibilityTimeout is invalid. Reason: Total VisibilityTimeout "
                          "for the message is beyond the limit [43200 seconds].")
        m.visible_at = now + timeout
        # a receive whose message had its visibility changed cannot be retried any more
        q.__dict__.setdefault("spent_attempts", set()).update(a for a, ids in q.attempts.items() if m.message_id in ids)

    def op_ChangeMessageVisibility(self, p):
        self._change(self._queue(p), p["ReceiptHandle"], p["VisibilityTimeout"], quoted=False)
        return {}

    def op_ChangeMessageVisibilityBatch(self, p):
        q = self._queue(p)
        def one(e):
            try:
                self._change(q, e["ReceiptHandle"], e.get("VisibilityTimeout", 0), quoted=True)
            except SqsError as err:
                if "Message does not exist" in err.message:
                    raise SqsError("ReceiptHandleIsInvalid", "Message does not exist or is not available for visibility "
                                                             "timeout change") from None
                raise

        return self._each(self._batch(p, "ChangeMessageVisibility"), one)


@dataclass(frozen=True)
class MessageView:
    """One message as `Simulator.inspect` shows it (a copy: changing it changes nothing)."""
    message_id: str
    body: str
    attributes: dict
    receive_count: int
    group: Optional[str]
    visible_in: float           # seconds until it is visible again (0 when visible)


@dataclass(frozen=True)
class QueueView:
    """A read-only snapshot of one queue: what a receive could return now, what is in flight, what is delayed."""
    name: str
    url: str
    arn: str
    attributes: dict
    tags: dict
    visible: tuple
    in_flight: tuple
    delayed: tuple

    @property
    def visible_bodies(self) -> list:
        return [m.body for m in self.visible]

    @property
    def all(self) -> tuple:
        return self.visible + self.in_flight + self.delayed

    def __len__(self) -> int:
        return len(self.all)

    @classmethod
    def of(cls, engine: "Engine", name: str, region: Optional[str] = None) -> "QueueView":
        q = engine.find(name, region)
        if q is None:
            raise KeyError(f"no queue named {name!r}" + (f" in {region}" if region else ""))
        engine._expire(q)
        now = engine.clock.now()

        def view(m):
            return MessageView(m.message_id, m.body, {k: dict(v) for k, v in m.attributes.items()}, m.receive_count,
                               m.group, max(0.0, m.visible_at - now))
        visible = tuple(view(m) for m in q.messages if m.visible_at <= now)
        in_flight = tuple(view(m) for m in q.messages if m.visible_at > now and m.receive_count > 0)
        delayed = tuple(view(m) for m in q.messages if m.visible_at > now and m.receive_count == 0)
        return cls(q.name, q.url, q.arn, dict(q.attrs), dict(q.tags), visible, in_flight, delayed)
