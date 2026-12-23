# Limits

## Not simulated

Any operation outside the [reference](reference.md) raises `NotSimulated`. Permissions can name only the account of
the queue: real SQS checks other accounts exist, which cannot be done here, so they are refused as "Unable to
verify". Message attributes with `StringListValues` or `BinaryListValues` raise `NotSimulated` (SQS reserves both for later use).
aiobotocore / aioboto3 clients are not answered: they bypass the hook ([FAQ](faq.md)).

## Simulated with a difference

| Topic | Difference |
|---|---|
| Standard queues | By default delivery is exactly once and in order, and a receive returns up to `MaxNumberOfMessages` whenever that many are visible. Real SQS may deliver a message twice, out of order, and return fewer messages than are available: `Faults` turns those on ([reference](reference.md#faults)); how often they happen on real SQS is not modelled |
| Consistency | A sent message is receivable at once; attribute changes apply at once (real SQS: up to 60 seconds) |
| `DeleteQueue`, `PurgeQueue` | Immediate. Real SQS takes up to 60 seconds. The 60 seconds during which a deleted name is refused (`QueueDeletedRecently`) are simulated on the clock since 0.3.0 |
| Retention | Messages expire after `MessageRetentionPeriod` on the simulator's clock; real SQS removes them some time after that |
| `Policy`, KMS attributes | stored and returned, not enforced; a policy set with `SetQueueAttributes` is kept as written |
| Message move tasks | a task takes messages ÷ rate seconds of the clock (at least one); real tasks take a few seconds more |
| Receipt handles, message ids, sequence numbers | other formats than real SQS; a receipt handle of another shape than the simulator's own is "not valid" |
| Queue URL | `https://sqs.<region>.amazonaws.com/123456789012/<name>` |
| In-flight limits, throughput limits | none; `fail_next` makes a call fail with `RequestThrottled` or any other code |
| Threads | calls are answered one at a time; a long poll never blocks, it moves the clock, so a second thread cannot feed a waiting one ([FAQ](faq.md)) |
| An unknown name in `AttributeNames` of `ReceiveMessage` | ignored, as on real SQS (recorded): a misspelled name shows only by the missing attribute |
| Messages | Error codes follow the recordings; messages are exact for the recorded cases and may differ in wording elsewhere |

## Not checked against AWS yet

0.3.1 was written without access to an AWS account. No recording shows:

| Topic | What the simulator does |
|---|---|
| `SentTimestamp` and the retention period of a message moved to a FIFO dead-letter queue | Both count from the first send, as for standard queues |
| A move task whose destination queue is deleted while it runs | `COMPLETED`, nothing moved |

## Where real SQS gives no fixed answer

13 of the 301 recorded scenarios still differ from the simulator, for these reasons:

| Topic | Real SQS | The simulator |
|---|---|---|
| A dead-letter link just removed: `ListDeadLetterSourceQueues` | still listed for some seconds | gone at once |
| A dead-letter link just made: `StartMessageMoveTask` | "must be configured as a Dead Letter Queue" for some seconds (one recording) | started |
| A queue just created again: `ListQueues` | not listed yet | listed |
| Which visible messages a receive on a standard queue returns, and how many | not repeatable | the oldest, as many as asked for; `Faults(shuffle=True, short_receive=True)` varies both |
| The order of `Successful` in a batch answer | not fixed | the order of the request |

## What files written after the code found

These numbers are what to expect on requests that nobody has recorded yet. Each file was scored once on code that had not
seen it. What they found was fixed later, so their scores today say less.

| File | Agreed on the first run | Today |
|---|---|---|
| Held-out file of 0.1.0 (`holdout_a.json`) | 32 of 39 scenarios | 38 |
| Held-out file of 0.2.0 (`holdout_b.json`) | 35 of 40 | 37 |
| Held-out file of 0.3.0 (`holdout_0_3.json`, Gemini) | 18 of 30 | 27 |

A scenario counts only when every request in it agrees.

## What "checked against real SQS" covers

The recordings are the scenarios in `tests/fixtures/scenarios`: what is in them is checked; what is not is the
author's reading of SQS. If you find a difference, the most useful report is a scenario file that shows it.
