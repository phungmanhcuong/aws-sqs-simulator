# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [0.3.1] - 2026-12-23

### Changed
- Message attributes with `StringListValues` or `BinaryListValues` raise `NotSimulated`; they were ignored.
- The tests are stories: [docs/stories.md](docs/stories.md) lists what the simulator is checked to do.
- [docs/limits.md](docs/limits.md) is rewritten from a new check of its entries. Corrected: calls from several threads are
  answered one at a time (it said there is no locking), and real SQS refused one recorded move task because the dead-letter
  link was seconds old, not because it was gone.

### Checked
- 123,186 requests, made by altering the recorded ones at random, end without a Python error; no option is ignored silently.

## [0.3.0] - 2026-12-07

### Added
- Queues per region: the same name in two regions is two queues, and a queue URL of another region is "does not
  exist" (recorded on real SQS).
- `QueueDeletedRecently`: a deleted queue's name is refused for 60 seconds of the clock (recorded).
- `Simulator.inspect(name, region=None)`: a read-only `QueueView` (visible, in flight, delayed) that receives nothing.
- `Simulator.reset()` and `Simulator.fail_next(...)` (default `RequestThrottled`).
- `Faults(duplicate, shuffle, short_receive, seed)`: opt-in at-least-once delivery for standard queues.
- pytest fixtures `sqs_simulator` and `sqs_client` through a `pytest11` entry point.
- Docs: [recipes](docs/recipes.md), [migrating](docs/migrating.md), [errors](docs/errors.md), [FAQ](docs/faq.md),
  queue attribute table; every Python block in the guides runs in the tests.

- From the Gemini review of the plan and the held-out file of 0.3.0 (both recorded on real SQS): `ListQueues` pages
  and token rules, move-task `ResourceNotFoundException` and `FAILED` tasks, one kind of SSE at a time, FIFO
  `DelaySeconds=0`, attempt ids that last five minutes, `RedriveAllowPolicy` across regions.

### Fixed (from the Gemini review of the 0.3.0 diff, each checked in the code)
- A `Faults` duplicate is never duplicated again (`duplicate=1.0` drained forever), keeps its dead-letter source,
  and a stale receipt handle of a deleted copy no longer deletes the other copy.
- A move task settles in its own region; one whose destination was deleted moves nothing.
- `reset()` seeds the faults again; attempt-id windows run from the first receive, empty ones expire too; an empty
  `KmsMasterKeyId` drops the reuse period with the key; calls are answered one at a time (a lock).
- The pytest fixture also sets `AWS_REGION` and removes `AWS_DEFAULT_PROFILE` and `AWS_ENDPOINT_URL`.

### Changed
- `docs/limits.md`: the 0.2.0 held-out misses say what was fixed since; the move-task duration in the reference
  matches the engine (at least one second).

## [0.2.1] - 2026-12-05

### Fixed
- Found by the 0.2.0 held-out file, each recorded on real SQS: `FifoQueue` in `SetQueueAttributes` on a FIFO queue
  ("Modifying queue type is not supported"); `ListQueues` with `MaxResults` 0; an account id as policy principal
  reads back as its root ARN; a policy rewritten by `RemovePermission` takes SQS's own form.

## [0.2.0] - 2026-12-05

### Added
- Message move tasks: `StartMessageMoveTask`, `ListMessageMoveTasks`, `CancelMessageMoveTask`, with their checks.
- `AddPermission` and `RemovePermission`, writing the queue `Policy` in the form SQS writes it.
- Retention on the clock; batch size limit (1 MiB in all); `ListQueues` and `ListDeadLetterSourceQueues` limits.
- [docs/related.md](docs/related.md): the closest projects and what their issue trackers showed.

### Changed
- FIFO receipt handles: only the newest handle of a message in flight works; older ones are "expired".
- `ReceiveRequestAttemptId`: format checks, and a retry must repeat the same parameters and come before any
  visibility change.
- FIFO-only attributes are refused on standard queues; `GetQueueUrl` with another owner account; redrive and
  redrive-allow policy checks (extra fields, list form, at most 10 source queues).
- Reserved attribute names are `AWS.` and `Amazon.` in any case; `prefix*` attribute patterns; Number attributes come
  back without trailing zeros, as on SQS.

### Measured
- New held-out file (40 scenarios, engine frozen first): 35 agree with real SQS, 99.1% of calls with the same
  outcome; moto 5.2 7 of 40 (80.9%), LocalStack 3.8.1 10 of 40 (87.5%). Its misses are in
  [docs/limits.md](docs/limits.md).
- The 0.1.0 held-out file: 32 of 39 at 0.1.0, 38 of 39 now (it was used for fixes, so it is no longer held out).

## [0.1.0] - 2026-12-05

First version.

### Added
- `Simulator`: Amazon SQS in memory behind boto3's own clients and resource layer, through botocore's
  `before-call` event.
- 18 operations: queues, attributes, tags, sending, receiving, visibility, batches, dead-letter queues
  ([reference](docs/reference.md)), on a clock that can be moved.
- Recordings of real Amazon SQS as the test suite; scenario files written by Google Gemini, each scored once
  before the engine was changed for it ([comparison](docs/comparison.md)).
- [docs/real-sqs-findings.md](docs/real-sqs-findings.md).

[0.3.0]: https://github.com/phungmanhcuong/aws-sqs-simulator/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/phungmanhcuong/aws-sqs-simulator/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/phungmanhcuong/aws-sqs-simulator/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/phungmanhcuong/aws-sqs-simulator/commits/main
