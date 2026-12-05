# Related projects

Read through the GitHub API on 2026-12-05 before version 0.2.0: what each project is, and what this one took from
its issue tracker. Ideas only; no code was copied.

| Project | Licence | What it is | Fit for a Python unit test |
|---|---|---|---|
| [getmoto/moto](https://github.com/getmoto/moto) | Apache-2.0 | Mocks of many AWS services for boto3, SQS among them | In process, no server; behaviour written from the documentation, see the [comparison](comparison.md) |
| [softwaremill/elasticmq](https://github.com/softwaremill/elasticmq) | Apache-2.0 | An in-memory queue with an SQS-compatible interface, in Scala | A server or a JVM library; needs Java or Docker and a port |
| [Admiral-Piett/goaws](https://github.com/Admiral-Piett/goaws) | MIT | SQS and SNS clone in Go for development | A server to start |
| [localstack/localstack](https://github.com/localstack/localstack) | Apache-2.0 (community image) | A local AWS in a container, SQS among its services | Needs Docker; see the [comparison](comparison.md) |

When a container can run where the tests run, ElasticMQ and LocalStack cover more operations over the network. This
package is for the case where nothing may be installed or started: pure Python inside the test process, a simulated
clock, and a list of what it does not cover.

## What the issue trackers showed

The issues users discussed most name what an emulator gets wrong first. Each was checked here against real SQS:

| Issue (comments) | Here in 0.2.0 |
|---|---|
| elasticmq #125: FIFO support (18); moto #1578: messages without `MessageGroupId` | FIFO groups, deduplication, sequence numbers and attempt ids as recorded; since 0.2.0 only the newest receipt handle of a FIFO message in flight works, as on SQS |
| elasticmq #13: MD5 mismatch for some messages (12) | `MD5OfMessageBody` and `MD5OfMessageAttributes` computed as SQS does, checked by boto3 on every receive |
| goaws #328: empty `MessageAttributes` and their MD5 sent when none were given | both keys are left out when a message has no attributes |
| goaws #331: `EmptyBatchRequest` with some SDK versions | batch checks in the recorded order: empty, more than 10, ids, repeated ids, total size over 1 MiB (new in 0.2.0) |
| moto #5372: delays over 15 minutes accepted | `DelaySeconds` 0 to 900, with the recorded message |
| moto #7559, #5510: queue URL with an extra slash or without the region | the URL form of real SQS in the region of the client |
| moto #968: `ReceiveMessage` hangs without `WaitTimeSeconds` | long polling moves the simulated clock; no test waits in real time |

## Taken for 0.2.0

From the list above and a Gemini research round, each recorded on real SQS before it was written: message move
tasks (`StartMessageMoveTask`, `ListMessageMoveTasks`, `CancelMessageMoveTask`), `AddPermission` and
`RemovePermission`, retention expiry on the clock, FIFO-only attributes refused on standard queues,
`ReceiveRequestAttemptId` checks, `RedriveAllowPolicy` checks, and `GetQueueUrl` with another owner account.
