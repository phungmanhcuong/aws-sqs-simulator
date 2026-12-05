# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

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
