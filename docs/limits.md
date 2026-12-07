# Limits

## Not simulated

Any operation outside the [reference](reference.md) raises `NotSimulated`. Permissions can name only the account of
the queue: real SQS checks other accounts exist, which cannot be done here, so they are refused as "Unable to
verify".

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
| Async clients | aiobotocore / aioboto3 clients are not answered (measured: they bypass the hook); see the [FAQ](faq.md) |
| Threads | no locking; a long poll never blocks, it moves the clock |
| Messages | Error codes follow the recordings; messages are exact for the recorded cases and may differ in wording elsewhere |

## Differences the held-out scenarios found

Each release is scored once on a held-out file written after the engine was frozen; its misses are listed here and
not fitted.

**0.3.0** (`holdout_0_3.json`, 30 scenarios written by Gemini for the 0.3.0 features, recorded on real SQS on
2026-12-07; scored once with the engine frozen at 684b4c3: 18 agreed, call outcomes 97.0%, values 93.6%). Fixed
after scoring, each from the recording: `ListQueues` token rules (`MaxResults` required with `NextToken`, an invalid
token, a token reused with another prefix; `MaxResults` may change between pages), `DestinationArn` of a move task
that does not exist (`ResourceNotFoundException`), a move task without a destination that finds a message sent
straight to the dead-letter queue (`FAILED`, `CouldNotDetermineMessageSource`), a `RedriveAllowPolicy` naming queues
of another region, `KmsDataKeyReusePeriodSeconds` shown only with a KMS key, an empty `KmsMasterKeyId` turning SSE-KMS
off, a bad `SqsManagedSseEnabled` value, and a FIFO `ReceiveRequestAttemptId` whose receive found nothing. Now 27 of
30 agree. The 3 left are real SQS being eventually consistent, which the simulator does not imitate:

| Topic | Real SQS | The simulator |
|---|---|---|
| `ListQueues` right after re-creating a deleted queue's name | the new queue not listed yet | listed |
| `ListDeadLetterSourceQueues` right after a source cleared its `RedrivePolicy` (twice) | still listed | gone |

**0.2.0** (`holdout_b.json`, 40 scenarios; 5 differed when scored; the column on the right says what happened since):

| Topic | Real SQS | 0.2.0 | Since |
|---|---|---|---|
| `SetQueueAttributes` with `FifoQueue` | `InvalidAttributeValue`: "Modifying queue type is not supported." | `InvalidAttributeName` | fixed in 0.2.1 |
| `ListQueues` with `MaxResults` 0 | answers as without it | refused | fixed in 0.2.1 |
| A queue policy written with an account id as principal | normalised to `arn:aws:iam::<id>:root` when read back | kept as written | fixed in 0.2.1 |
| `StartMessageMoveTask` from a queue that is no longer any queue's dead-letter queue | refused | started | fixed in 0.2.1 (recorded again in 0.3.0) |
| Which message a receive returns when several are visible on a standard queue | not repeatable | the oldest | by design; `Faults(shuffle=True)` in 0.3.0 |

**0.1.0** (`holdout_a.json`, 39 scenarios). 0.1.0 agreed on 32; after the 0.2.0 fixes 38 agree. The one left is real
SQS listing a dead-letter source shortly after its redrive policy was removed, which it does not repeat.

## What "checked against real SQS" covers

The recordings are the scenarios in `tests/fixtures/scenarios`: what is in them is checked; what is not is the
author's reading of SQS. If you find a difference, the most useful report is a scenario file that shows it.
