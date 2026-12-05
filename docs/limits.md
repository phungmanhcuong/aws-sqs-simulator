# Limits

## Not simulated

Any operation outside the [reference](reference.md) raises `NotSimulated`. Permissions can name only the account of
the queue: real SQS checks other accounts exist, which cannot be done here, so they are refused as "Unable to
verify".

## Simulated with a difference

| Topic | Difference |
|---|---|
| Standard queues | Delivery is exactly once and in order, and a receive returns up to `MaxNumberOfMessages` whenever that many are visible. Real SQS may deliver a message twice, out of order, and return fewer messages than are available |
| Consistency | A sent message is receivable at once; attribute changes apply at once (real SQS: up to 60 seconds) |
| `DeleteQueue`, `PurgeQueue` | Immediate. Real SQS takes up to 60 seconds, and refuses to create a queue with a name deleted less than 60 seconds ago; that refusal is not simulated |
| Retention | Messages expire after `MessageRetentionPeriod` on the simulator's clock; real SQS removes them some time after that |
| `Policy`, KMS attributes | stored and returned, not enforced; a policy set with `SetQueueAttributes` is kept as written |
| Message move tasks | a task takes messages ÷ rate seconds of the clock (at least one); real tasks take a few seconds more |
| Receipt handles, message ids, sequence numbers | other formats than real SQS; a receipt handle of another shape than the simulator's own is "not valid" |
| Queue URL | `https://sqs.<region>.amazonaws.com/123456789012/<name>` |
| In-flight limits, throughput limits | none |
| Messages | Error codes follow the recordings; messages are exact for the recorded cases and may differ in wording elsewhere |

## Differences the held-out scenarios found

Each release is scored once on a held-out file written after the engine was frozen; its misses are listed here and
not fitted.

**0.2.0** (`holdout_b.json`, 40 scenarios; 5 differ):

| Topic | Real SQS | The simulator |
|---|---|---|
| `SetQueueAttributes` with `FifoQueue` | `InvalidAttributeValue`: "Modifying queue type is not supported." | `InvalidAttributeName` |
| `ListQueues` with `MaxResults` 0 | answers as without it | refused |
| A queue policy written with an account id as principal | normalised to `arn:aws:iam::<id>:root` when read back | kept as written |
| `StartMessageMoveTask` from a queue that is no longer any queue's dead-letter queue | refused | started |
| Which message a receive returns when several are visible on a standard queue | not repeatable | the oldest |

**0.1.0** (`holdout_a.json`, 39 scenarios). 0.1.0 agreed on 32; after the 0.2.0 fixes 38 agree. The one left is real
SQS listing a dead-letter source shortly after its redrive policy was removed, which it does not repeat.

## What "checked against real SQS" covers

The recordings are the scenarios in `tests/fixtures/scenarios`: what is in them is checked; what is not is the
author's reading of SQS. If you find a difference, the most useful report is a scenario file that shows it.
