# Reference

## `Simulator`

```python
Simulator(clock=None)
```

| Member | Meaning |
|---|---|
| `clock` | A `Clock`: `now()` and `advance(seconds)`. Default: starts at the current time |
| `start()` / `stop()` | Begin and end serving SQS calls; also `with Simulator():` |
| `calls` | The calls served so far: `[(operation name, parameters), ...]` |
| `engine` | The in-memory state (`engine.queues`), for assertions in tests |

Only the `sqs` service is served. Other services' clients are not touched.

## Operations

| Area | Operations |
|---|---|
| Queues | `CreateQueue`, `DeleteQueue`, `GetQueueUrl`, `ListQueues`, `GetQueueAttributes`, `SetQueueAttributes`, `PurgeQueue` |
| Tags | `TagQueue`, `UntagQueue`, `ListQueueTags` |
| Sending | `SendMessage`, `SendMessageBatch` |
| Receiving | `ReceiveMessage`, `DeleteMessage`, `DeleteMessageBatch`, `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch` |
| Dead-letter queues | `ListDeadLetterSourceQueues` (and the redrive attributes of `SetQueueAttributes`); message move tasks: `StartMessageMoveTask`, `ListMessageMoveTasks`, `CancelMessageMoveTask` |
| Permissions | `AddPermission`, `RemovePermission` (the queue's Policy attribute is written; only this account is accepted as a principal, as other accounts cannot be verified here) |

Any other operation raises `NotSimulated`.

## Behaviour covered

| Behaviour | Notes |
|---|---|
| Queue attributes | defaults, bounds and messages of real SQS; creating an existing queue with the same or different attributes |
| FIFO receipt handles | only the newest receipt handle of a message in flight works; an older one, or one whose visibility timeout has passed, is "expired" as on SQS |
| Retention | messages older than `MessageRetentionPeriod` are gone (on the simulator's clock) |
| Move tasks | a task runs for at least five seconds of the clock; while it runs a second one on the same queue is refused; moved messages are new messages |
| Messages | body and attribute validation, `MD5OfMessageBody` and `MD5OfMessageAttributes` as SQS computes them, system attributes |
| Visibility | per queue, per receive and `ChangeMessageVisibility`; receipt handles change on every receive |
| Delay | per queue and per message |
| FIFO | `MessageGroupId` order, a group is held back while one of its messages is in flight, deduplication by id or by content for 5 minutes, sequence numbers |
| Dead-letter queues | a message received `maxReceiveCount` times moves to the target on the next receive |
| Batches | 10 entries, id rules, per-entry `Successful` and `Failed` |
| Long polling | `WaitTimeSeconds` moves the simulated clock, it does not block |

## Errors

Errors are raised by botocore as `ClientError` or the modeled subclass (`QueueDoesNotExist`, `QueueNameExists`,
`ReceiptHandleIsInvalid`, `EmptyBatchRequest`, `PurgeQueueInProgress`, ...), with the code and, for the recorded
cases, the message of real SQS. As on real SQS, `Error.Code` is the older query-protocol code (for example
`AWS.SimpleQueueService.NonExistentQueue`) and `Error.QueryErrorCode` names the exception.
