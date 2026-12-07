# Reference

## `Simulator`

```python
Simulator(clock=None, faults=None)
```

| Member | Meaning |
|---|---|
| `clock` | A `Clock`: `now()` and `advance(seconds)`. Default: starts at the current time |
| `faults` | A `Faults`, or `None` (the default: exact, ordered delivery). See below |
| `start()` / `stop()` | Begin and end serving SQS calls; also `with Simulator():`. Calling `start()` twice does nothing |
| `calls` | The calls served so far: `[(operation name, parameters), ...]` |
| `inspect(name, region=None)` | A `QueueView` of the queue: see below. `KeyError` if there is no such queue |
| `reset()` | Drop every queue, message, move task, deleted name, pending `fail_next` and recorded call; keep the clock and faults |
| `fail_next(operation="*", code="RequestThrottled", message=..., status=400, times=1)` | Make the next call of that operation (any, with `"*"`) fail with this error, before it reaches a queue |
| `engine` | The in-memory state (`engine.regions[region][name]`); internal, may change between versions: prefer `inspect` |

Only the `sqs` service is served. Other services' clients are not touched. Queues live in the region of the client
that made them; the account is `123456789012`.

Public names: `from sqs_simulator import Simulator, Clock, Faults, QueueView, MessageView, NotSimulated`.

### `QueueView` and `MessageView`

`inspect()` returns a copy taken at that moment; reading it receives nothing and changes nothing.

| `QueueView` | |
|---|---|
| `name`, `url`, `arn`, `attributes`, `tags` | as stored |
| `visible` | messages a receive could return now (FIFO group rules aside), oldest first |
| `in_flight` | received, visibility timeout not over |
| `delayed` | sent with a delay that has not passed |
| `visible_bodies` | the bodies of `visible` |
| `all`, `len(view)` | every message |

`MessageView` fields: `message_id`, `body`, `attributes` (message attributes as sent), `receive_count`, `group`,
`visible_in` (seconds until visible; 0 when visible).

### `Faults`

```python
Faults(duplicate=0.0, shuffle=False, short_receive=False, seed=None)
```

Opt-in delivery faults of **standard** queues; FIFO queues are never affected. `duplicate`: the chance that a
received message leaves a second copy behind, visible at once, which a later receive delivers again with the same
`MessageId`. `shuffle`: visible messages are picked in random order. `short_receive`: a receive returns between 1
and the number it could return. `seed` makes the choices repeatable.

### pytest fixtures

Registered by the `pytest11` entry point: `sqs_simulator` (a started `Simulator`, with dummy AWS credentials and
region us-east-1 in the environment for the test) and `sqs_client` (a boto3 client answered by it).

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
| Move tasks | a task takes messages ÷ rate seconds of the clock (rate 500 when not given), at least one second; while it runs a second one on the same queue is refused; moved messages are new messages; a queue that is no dead-letter queue is refused as a source |
| Messages | body and attribute validation, `MD5OfMessageBody` and `MD5OfMessageAttributes` as SQS computes them, system attributes |
| Visibility | per queue, per receive and `ChangeMessageVisibility`; receipt handles change on every receive |
| Delay | per queue and per message |
| FIFO | `MessageGroupId` order, a group is held back while one of its messages is in flight, deduplication by id or by content for 5 minutes, sequence numbers |
| Dead-letter queues | a message received `maxReceiveCount` times moves to the target on the next receive |
| Batches | 10 entries, id rules, per-entry `Successful` and `Failed` |
| Long polling | `WaitTimeSeconds` moves the simulated clock, it does not block |
| Regions | queues live in the region of the client; the same name in two regions is two queues; a queue URL of another region is "does not exist" |
| Deleted names | a name cannot be used for a new queue until 60 seconds of the clock after its queue was deleted (`QueueDeletedRecently`) |

## Queue attributes

| Attribute | Default | Values | Queues | Here |
|---|---|---|---|---|
| `DelaySeconds` | 0 | 0 to 900 | both | enforced |
| `MaximumMessageSize` | 1048576 | 1024 to 1048576 | both | enforced (body and attributes) |
| `MessageRetentionPeriod` | 345600 | 60 to 1209600 | both | enforced on the clock |
| `ReceiveMessageWaitTimeSeconds` | 0 | 0 to 20 | both | long polls move the clock |
| `VisibilityTimeout` | 30 | 0 to 43200 | both | enforced |
| `RedrivePolicy` | none | JSON `deadLetterTargetArn`, `maxReceiveCount` 1 to 1000 | both, same type | enforced |
| `RedriveAllowPolicy` | none (allow all) | `allowAll`, `denyAll`, `byQueue` with up to 10 ARNs | both | checked when a source names the queue |
| `FifoQueue` | false | true at creation only | FIFO | cannot be changed |
| `ContentBasedDeduplication` | false | true, false | FIFO | enforced |
| `DeduplicationScope` | queue | queue, messageGroup | FIFO | enforced |
| `FifoThroughputLimit` | perQueue | perQueue, perMessageGroupId (needs messageGroup scope) | FIFO | stored; throughput not limited |
| `SqsManagedSseEnabled` | true | true, false | both | stored |
| `KmsMasterKeyId`, `KmsDataKeyReusePeriodSeconds` | none | a key id; 60 to 86400 | both | stored, not used |
| `Policy` | none | JSON policy | both | stored in SQS's form, not enforced |

Read-only: `QueueArn`, `ApproximateNumberOfMessages`, `ApproximateNumberOfMessagesNotVisible`,
`ApproximateNumberOfMessagesDelayed`, `CreatedTimestamp`, `LastModifiedTimestamp`.

## Errors

Errors are raised by botocore as `ClientError` or the modeled subclass (`QueueDoesNotExist`, `QueueNameExists`,
`ReceiptHandleIsInvalid`, `EmptyBatchRequest`, `PurgeQueueInProgress`, ...), with the code and, for the recorded
cases, the message of real SQS. As on real SQS, `Error.Code` is the older query-protocol code (for example
`AWS.SimpleQueueService.NonExistentQueue`) and `Error.QueryErrorCode` names the exception.

More in [errors](errors.md).
