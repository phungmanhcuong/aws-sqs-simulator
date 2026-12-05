# Limits

## Not simulated

Any operation outside the [reference](reference.md) raises `NotSimulated`: permissions (`AddPermission`,
`RemovePermission`), message move tasks (`StartMessageMoveTask` and the related calls).

## Simulated with a difference

| Topic | Difference |
|---|---|
| Standard queues | Delivery is exactly once and in order, and a receive returns up to `MaxNumberOfMessages` whenever that many are visible. Real SQS may deliver a message twice, out of order, and return fewer messages than are available |
| Consistency | A sent message is receivable at once; attribute changes apply at once (real SQS: up to 60 seconds) |
| `DeleteQueue`, `PurgeQueue` | Immediate. Real SQS takes up to 60 seconds, and refuses to create a queue with a name deleted less than 60 seconds ago; that refusal is not simulated |
| Retention | Messages never expire |
| `Policy`, KMS attributes | stored and returned, not enforced or validated |
| Receipt handles, message ids, sequence numbers | other formats than real SQS; a receipt handle of another shape than the simulator's own is "not valid" |
| Queue URL | `https://sqs.<region>.amazonaws.com/123456789012/<name>` |
| In-flight limits, throughput limits | none |
| Messages | Error codes follow the recordings; messages are exact for the recorded cases and may differ in wording elsewhere |

## Differences the held-out scenarios found

The held-out file was scored once and the engine was not changed afterwards, so these remain (7 of 39 scenarios):

| Topic | Real SQS | The simulator |
|---|---|---|
| Receipt handles on FIFO queues | only the newest handle of a message works: `DeleteMessage` with an older one is `InvalidParameterValue`, and `ChangeMessageVisibility` on a message that is visible again is refused | every handle keeps working, as on standard queues |
| `ReceiveRequestAttemptId` | invalid once the visibility timeout of the first attempt has passed or was changed | still returns the same messages while they are in flight |
| `FifoQueue` on a standard queue | `CreateQueue` with `FifoQueue=false` and `GetQueueAttributes` naming `FifoQueue` answer "Unknown Attribute FifoQueue." | accepted |
| `GetQueueUrl` with `QueueOwnerAWSAccountId` of another account | HTTP 404 `InvalidAddress` | the parameter is ignored |
| `ListDeadLetterSourceQueues` after the target's `RedriveAllowPolicy` was tightened | no longer lists the source | still lists it |

## What "checked against real SQS" covers

The recordings are the scenarios in `tests/fixtures/scenarios`: what is in them is checked; what is not is the
author's reading of SQS. If you find a difference, the most useful report is a scenario file that shows it.
