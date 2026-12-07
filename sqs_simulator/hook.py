"""Answer boto3 SQS calls from the in-memory engine.

botocore emits `before-call` after it has validated and serialized a request; a handler that returns
(http response, parsed response) is used instead of sending the request. Everything else in botocore still runs:
parameter validation, the resource layer that converts Python values, modeled exceptions.
"""
from __future__ import annotations

import threading
import uuid
import weakref

import botocore.awsrequest
import botocore.client

from .engine import Clock, Engine, Faults, QueueView, SqsError

QUERY_SHAPES = {"AWS.SimpleQueueService.NonExistentQueue": "QueueDoesNotExist", "QueueAlreadyExists": "QueueNameExists",
                "InvalidParameterValue": "InvalidParameterValueException",
                "MissingParameter": "MissingRequiredParameterException"}

_ID = "aws-sqs-simulator"


class Simulator:
    """In-memory SQS for every boto3 / botocore SQS client in the process.

        with Simulator() as sim:
            boto3.client("sqs").create_queue(QueueName="jobs")
    """

    def __init__(self, clock=None, faults: "Faults | None" = None):
        self.clock = clock or Clock()
        self.engine = Engine(clock=self.clock, faults=faults)
        self.calls: list = []
        self._failures: list = []          # (operation or "*", SqsError) for fail_next
        self._lock = threading.RLock()     # one call at a time: the engine keeps the region of the current call
        self._clients: list = []
        self._original = None

    # -- life cycle
    def start(self) -> "Simulator":
        if self._original is not None:
            return self
        original = botocore.client.BaseClient._make_api_call
        sim = self

        def make_api_call(client, operation_name, api_params):
            if client.meta.service_model.service_name == "sqs":
                sim._attach(client)
            return original(client, operation_name, api_params)

        self._original = original
        botocore.client.BaseClient._make_api_call = make_api_call
        return self

    def stop(self):
        if self._original is None:
            return
        botocore.client.BaseClient._make_api_call = self._original
        self._original = None
        for ref in self._clients:
            client = ref()
            if client is not None:
                client.meta.events.unregister("before-parameter-build.sqs", unique_id=_ID + "-params")
                client.meta.events.unregister("before-call.sqs", unique_id=_ID + "-call")
                client.__dict__.pop("_sqs_simulator", None)
        self._clients = []

    __enter__ = start

    # -- for tests
    def fail_next(self, operation: str = "*", code: str = "RequestThrottled",
                  message: str = "The request was denied due to request throttling.", status: int = 400,
                  times: int = 1):
        """Make the next call (of this operation, or any with "*") fail with this error, to test retries and error
        paths. The call does not reach the engine, as a throttled call does not reach a queue."""
        self._failures += [(operation, SqsError(code, message, status))] * times

    def reset(self):
        """Drop every queue, message, move task and recorded call; the clock and the faults stay."""
        old = self.engine.faults           # the same faults, seeded again: a reset test replays like a fresh one
        faults = Faults(old.duplicate, old.shuffle, old.short_receive, old.seed) if old is not None else None
        self.engine = Engine(clock=self.clock, faults=faults)
        self.calls.clear()
        self._failures.clear()

    def inspect(self, name: str, region: "str | None" = None) -> QueueView:
        """A read-only view of a queue by name: its messages split into visible, in flight and delayed, without
        receiving them (receive counts and visibility do not change). See docs/reference.md."""
        return QueueView.of(self.engine, name, region)

    def __exit__(self, *exc):
        self.stop()

    def _attach(self, client):
        if client.__dict__.get("_sqs_simulator") is self:
            return
        client.__dict__["_sqs_simulator"] = self
        client.meta.events.register_last("before-parameter-build.sqs", self._keep_params, unique_id=_ID + "-params")
        client.meta.events.register_first("before-call.sqs", self._answer, unique_id=_ID + "-call")
        self._clients.append(weakref.ref(client))

    # -- handlers
    @staticmethod
    def _keep_params(params, context, **kwargs):
        context["sqs_simulator_params"] = params

    def _answer(self, model, params, context, **kwargs):
        with self._lock:
            return self._answer_locked(model, params, context)

    def _answer_locked(self, model, params, context):
        api = dict(context.get("sqs_simulator_params") or {})
        self.calls.append((model.name, api))
        request_id = uuid.uuid4().hex.upper()
        status = 200
        try:
            failure = next((f for f in self._failures if f[0] in ("*", model.name)), None)
            if failure is not None:
                self._failures.remove(failure)
                raise failure[1]
            parsed = self.engine.call(model.name, api, {"region": context.get("client_region") or "us-east-1"})
        except SqsError as e:
            # real SQS sends the old query code as Code and the exception's shape name as QueryErrorCode; botocore
            # picks the modeled exception class from the latter (measured on real SQS, see tests/test_api.py)
            shape = QUERY_SHAPES.get(e.code, e.code.rsplit(".", 1)[-1])
            status, parsed = e.status, {"Error": {"Message": e.message, "Code": e.code, "QueryErrorCode": shape,
                                                  "Type": "Sender"}, "message": e.message}
            context["error_code_override"] = shape
        parsed["ResponseMetadata"] = {"RequestId": request_id, "HTTPStatusCode": status, "HTTPHeaders": {},
                                      "RetryAttempts": 0}
        http = botocore.awsrequest.AWSResponse(params.get("url", ""), status, {"x-amzn-requestid": request_id}, None)
        return http, parsed
