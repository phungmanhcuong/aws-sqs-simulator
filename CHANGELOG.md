# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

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

[0.1.0]: https://github.com/phungmanhcuong/aws-sqs-simulator/commits/main
