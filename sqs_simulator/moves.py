"""Message move tasks (redrive from a dead-letter queue), permissions, and retention of messages on the clock."""
from __future__ import annotations

import base64
import copy
import json
import uuid

ACTIONS = ("SendMessage", "ReceiveMessage", "DeleteMessage", "ChangeMessageVisibility", "GetQueueAttributes",
           "GetQueueUrl", "ListDeadLetterSourceQueues", "PurgeQueue", "ListQueueTags", "*")


class Moves:
    # -------------------------------------------------------------------------------------- message move tasks
    def _queue_by_arn(self, arn: str, param: str = ""):
        name = str(arn).rsplit(":", 1)[-1]
        q = self.queues.get(name)
        if q is None or q.arn != arn:
            from .engine import NO_QUEUE, SqsError
            if param:                     # move tasks name the parameter (recorded for SourceArn)
                raise SqsError("ResourceNotFoundException", f"The resource that you specified for the {param} "
                                                            "parameter doesn't exist.", 404)
            raise SqsError(*NO_QUEUE)
        return q

    def _is_dead_letter_queue(self, q) -> bool:
        for other in self.queues.values():
            policy = json.loads(other.attrs.get("RedrivePolicy") or "{}")
            if policy.get("deadLetterTargetArn") == q.arn:
                return True
        return False

    def op_StartMessageMoveTask(self, p):
        from .engine import invalid
        source = self._queue_by_arn(p["SourceArn"], "SourceArn")
        if not self._is_dead_letter_queue(source):
            raise invalid("Source queue must be configured as a Dead Letter Queue.")
        rate = p.get("MaxNumberOfMessagesPerSecond")
        if rate is not None and not 1 <= rate <= 500:
            raise invalid("Value for parameter MaxNumberOfMessagesPerSecond is invalid. Reason: You must enter a number "
                          "that's between 1 and 500.")
        self._settle_moves()
        tasks = self.__dict__.setdefault("move_tasks", [])
        if any(t["SourceArn"] == source.arn and t["Status"] == "RUNNING" for t in tasks):
            raise invalid("There is already a task running. Only one active task is allowed for a source queue arn at "
                          "a given time.")
        destination = self._queue_by_arn(p["DestinationArn"], "DestinationArn") if p.get("DestinationArn") else None
        if destination is not None and destination.arn == source.arn:
            raise invalid("Source queue arn and destination queue arn cannot be the same.")
        if destination is not None and destination.fifo != source.fifo:
            raise invalid("The source queue and destination queue must be of the same queue type.")
        handle = base64.b64encode(json.dumps({"taskId": str(uuid.uuid4()), "sourceArn": source.arn},
                                             separators=(",", ":")).encode()).decode()
        moving = list(source.messages)
        destination = destination
        task = {"TaskHandle": handle, "Status": "RUNNING", "SourceArn": source.arn,
                **({"DestinationArn": destination.arn} if destination else {}),
                **({"MaxNumberOfMessagesPerSecond": rate} if rate is not None else {}),
                "ApproximateNumberOfMessagesMoved": 0, "ApproximateNumberOfMessagesToMove": len(moving),
                "StartedTimestamp": int(self.clock.now() * 1000)}
        # real tasks of a few messages end within three seconds; one message a second takes that long
        task["_ends"] = self.clock.now() + max(1.0, len(moving) / (rate or 500))
        tasks.append(task)
        return {"TaskHandle": handle}

    def _settle_moves(self):
        """Finish the move tasks whose time has come: each message goes, as a new message, to the destination or back to
        the queue it came from."""
        for task in self.__dict__.get("move_tasks", []):
            if task["Status"] == "CANCELLING" and self.clock.now() >= task["_cancelled_at"] + 1:
                task["Status"] = "CANCELLED"
            if task["Status"] != "RUNNING" or self.clock.now() < task["_ends"]:
                continue
            self._finish_move(task)

    def _finish_move(self, task):
        queues = self.regions.get(task["SourceArn"].split(":")[3], {})      # the task's region, not the caller's
        source = queues.get(task["SourceArn"].rsplit(":", 1)[-1])
        source = source if source is not None and source.arn == task["SourceArn"] else None
        destination = queues.get(task["DestinationArn"].rsplit(":", 1)[-1]) if task.get("DestinationArn") else None
        if task.get("DestinationArn") and destination is None:
            task["Status"] = "COMPLETED"          # its destination was deleted: nothing moves (not recorded)
            return
        if source and not destination and any(not m.source_arn for m in source.messages):
            # a message sent straight to the dead-letter queue has no queue to go back to: the task fails (recorded),
            # and the message it took stays hidden for the queue's visibility timeout
            task.update(Status="FAILED", FailureReason="CouldNotDetermineMessageSource")
            for m in source.messages:
                if not m.source_arn:
                    m.visible_at = self.clock.now() + int(source.attrs["VisibilityTimeout"])
            return
        for m in list(source.messages) if source else []:
            target = destination or queues.get(str(m.source_arn).rsplit(":", 1)[-1]) if m.source_arn else destination
            if target is not None and m.source_arn and not destination and target.arn != m.source_arn:
                target = None                     # the queue it came from is gone: the message stays (not a crash)
            if target is None:
                continue
            source.messages.remove(m)
            copy_ = copy.copy(m)
            copy_.message_id, copy_.receive_count, copy_.first_received = str(uuid.uuid4()), 0, None
            copy_.uid, copy_.duplicate = uuid.uuid4().hex, False
            copy_.source_arn, copy_.visible_at, copy_.handle = None, self.clock.now(), None
            copy_.sent = self.clock.now()
            target.messages.append(copy_)
            task["ApproximateNumberOfMessagesMoved"] += 1
        task["Status"] = "COMPLETED"

    def op_ListMessageMoveTasks(self, p):
        from .engine import invalid
        if p.get("MaxResults") is not None and not 1 <= p["MaxResults"] <= 10:
            raise invalid("Value for parameter MaxResults is invalid. Reason: You must enter a number that's between 1 "
                          "and 10.")
        self._settle_moves()
        source = self._queue_by_arn(p["SourceArn"], "SourceArn")
        rows = [t for t in self.__dict__.get("move_tasks", []) if t["SourceArn"] == source.arn]
        rows = sorted(rows, key=lambda t: -t["StartedTimestamp"])[:p.get("MaxResults", 1)]
        out = []
        for t in rows:
            row = {k: v for k, v in t.items() if (k != "TaskHandle" or t["Status"] == "RUNNING") and not k.startswith("_")}
            out.append(row)
        return {"Results": out} if out else {}

    def op_CancelMessageMoveTask(self, p):
        from .engine import invalid
        self._settle_moves()
        task = next((t for t in self.__dict__.get("move_tasks", []) if t["TaskHandle"] == p["TaskHandle"]), None)
        if task is None:
            try:
                decoded = json.loads(base64.b64decode(p["TaskHandle"], validate=True))
                source = str(decoded["sourceArn"])
            except (ValueError, TypeError, KeyError):
                raise invalid("Value for parameter TaskHandle is invalid.") from None
            from .engine import SqsError
            if source.rsplit(":", 1)[-1] not in self.queues:
                raise SqsError("ResourceNotFoundException", "The resource that you specified for the SourceArn parameter "
                                                            "doesn't exist.", 404)
            raise invalid("Value for parameter TaskHandle is invalid.")
        if task["Status"] in ("CANCELLING", "CANCELLED"):       # cancelling again answers again
            return {"ApproximateNumberOfMessagesMoved": task["ApproximateNumberOfMessagesMoved"]}
        if task["Status"] != "RUNNING":
            raise invalid("Only active tasks can be cancelled.")
        task["Status"], task["_cancelled_at"] = "CANCELLING", self.clock.now()
        return {"ApproximateNumberOfMessagesMoved": task["ApproximateNumberOfMessagesMoved"]}

    # -------------------------------------------------------------------------------------- permissions
    def op_AddPermission(self, p):
        from .engine import ACCOUNT, SqsError, invalid
        q = self._queue(p)
        if not p.get("Label"):
            raise SqsError("MissingParameter", "The request must contain the parameter Label.")
        if not p.get("Actions"):
            raise SqsError("MissingParameter", "The request must contain the parameter Actions.")
        if len(p["Actions"]) > 7:
            raise SqsError("OverLimit", f"{len(p['Actions'])} Actions were found, maximum allowed is 7. ", 403)
        for action in p["Actions"]:
            if action.lower() not in {a.lower() for a in ACTIONS}:
                raise invalid(f"Value SQS:{action} for parameter ActionName is invalid. Reason: Please refer to the "
                              "appropriate WSDL for a list of valid actions.")
        others = [a for a in p["AWSAccountIds"] if a != ACCOUNT]
        if others:          # real SQS checks that each account exists; only this account is known here
            raise invalid(f"Value [{', '.join(others)}] for parameter PrincipalId is invalid. Reason: Unable to verify.")
        policy = json.loads(q.attrs.get("Policy") or '{"Version":"2008-10-17","Id":"' + q.arn + '/SQSDefaultPolicy","Statement":[]}')
        one = lambda items: items[0] if len(items) == 1 else items       # noqa: E731 - a single value is not a list
        statement = {"Sid": p["Label"], "Effect": "Allow",
                     "Principal": {"AWS": one([f"arn:aws:iam::{a}:root" for a in p["AWSAccountIds"]])},
                     "Action": one([f"SQS:{a}" for a in p["Actions"]]), "Resource": q.arn}
        same = [s for s in policy["Statement"] if s.get("Sid") == p["Label"]]
        if same and same[0] == statement:
            return {}                                                   # the same permission again: accepted
        if same:
            raise invalid(f"Value {p['Label']} for parameter Label is invalid. Reason: Already exists.")
        policy["Statement"].append(statement)
        q.attrs["Policy"] = json.dumps(policy, separators=(",", ":"))
        return {}

    def op_RemovePermission(self, p):
        from .engine import invalid
        q = self._queue(p)
        policy = json.loads(q.attrs.get("Policy") or '{"Statement":[]}')
        left = [s for s in policy.get("Statement", []) if s.get("Sid") != p["Label"]]
        if len(left) == len(policy.get("Statement", [])):
            raise invalid(f"Value {p['Label']} for parameter Label is invalid. Reason: can't find label.")
        if left:                  # SQS writes the policy in its own form when it rewrites it (one recording)
            policy = {"Version": "2008-10-17", "Id": policy.get("Id", ""), "Statement": left}
            q.attrs["Policy"] = json.dumps(policy, separators=(",", ":"))
        else:
            q.attrs.pop("Policy", None)
        return {}

    # -------------------------------------------------------------------------------------- retention
    def _expire(self, q):
        """Messages older than the queue's MessageRetentionPeriod are gone, as on SQS."""
        self._settle_moves()
        keep = float(q.attrs.get("MessageRetentionPeriod", 345600))
        now = self.clock.now()
        q.messages[:] = [m for m in q.messages if now - m.sent < keep]
