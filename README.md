<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <img alt="aws-sqs-simulator" src="docs/assets/logo-light.svg" width="370">
  </picture>
</p>

<p align="center"><em>Amazon SQS in memory for boto3, with the responses and errors of real SQS: every behaviour is checked against recordings of the real service.</em></p>

<p align="center">
  <a href="https://github.com/phungmanhcuong/aws-sqs-simulator/actions/workflows/tests.yml"><img src="https://github.com/phungmanhcuong/aws-sqs-simulator/actions/workflows/tests.yml/badge.svg" alt="tests"></a>
  <img src="https://img.shields.io/badge/python-3.10%20%7C%203.13%20%7C%203.14-3776AB?logo=python&logoColor=white" alt="Python 3.10 | 3.13 | 3.14">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
  <a href="https://github.com/astral-sh/ruff"><img src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json" alt="Ruff"></a>
</p>

---

aws-sqs-simulator keeps standard and FIFO queues in memory and answers the boto3 calls your code already makes.
Time is a clock you move: a visibility timeout, a delay or a 20-second long poll passes in a call to
`sim.clock.advance()`, so tests of retries and dead-letter queues run in milliseconds. No server, no Docker, no
network. What it returns was not written from the documentation: each response field, error code and message was
copied from what real Amazon SQS returned for the same calls, and those recordings are the test suite.

## Highlights

| | |
|---|---|
| 📬 **boto3 unchanged** | The client and the resource layer, batch calls, modeled exceptions such as `QueueDoesNotExist` |
| 🎯 **Recorded from real SQS** | Scenarios run on real Amazon SQS, kept as fixtures; the tests replay every one |
| ⏱️ **A clock you move** | Visibility timeouts, delays, long polling and deduplication windows without `sleep` |
| 🔁 **FIFO and dead-letter queues** | Message groups, deduplication by id or content, sequence numbers, redrive after `maxReceiveCount` |
| 🚫 **No silent guesses** | An operation outside its scope raises `NotSimulated` with its name |
| 🧪 **Test helpers** | pytest fixtures, `inspect()` without receiving, `fail_next()` for throttling, opt-in duplicates and reordering (`Faults`) |

## Installation

```bash
pip install "aws-sqs-simulator @ git+https://github.com/phungmanhcuong/aws-sqs-simulator@v0.3.1"
```

Python 3.10+. The only dependency is `boto3`.

## A 30-second example

<!-- file: examples/quickstart.py -->
```python
import boto3

from sqs_simulator import Simulator

with Simulator() as sim:                           # every boto3 SQS client in the process now talks to memory
    sqs = boto3.client("sqs", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    dead = sqs.create_queue(QueueName="jobs-dead")["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=dead, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    jobs = sqs.create_queue(QueueName="jobs", Attributes={
        "VisibilityTimeout": "30",
        "RedrivePolicy": '{"deadLetterTargetArn": "%s", "maxReceiveCount": 2}' % arn})["QueueUrl"]

    sqs.send_message(QueueUrl=jobs, MessageBody="resize photo 17")
    for attempt in (1, 2):                         # a worker that takes the message and crashes, twice
        got = sqs.receive_message(QueueUrl=jobs, AttributeNames=["ApproximateReceiveCount"])["Messages"][0]
        print("attempt", attempt, "receive count", got["Attributes"]["ApproximateReceiveCount"])
        print("  while it is in flight:", sqs.receive_message(QueueUrl=jobs).get("Messages", []))
        sim.clock.advance(31)                      # the visibility timeout passes, without sleeping

    print("third receive from jobs:", sqs.receive_message(QueueUrl=jobs).get("Messages", []))
    print("dead-letter queue holds:", [m["Body"] for m in sqs.receive_message(QueueUrl=dead)["Messages"]])
    try:
        sqs.send_message(QueueUrl=jobs, MessageBody="later", DelaySeconds=901)
    except sqs.exceptions.ClientError as e:
        print(e.response["Error"]["Code"], "-", e.response["Error"]["Message"])
```

<!-- output: examples/quickstart.py -->
```text
attempt 1 receive count 1
  while it is in flight: []
attempt 2 receive count 2
  while it is in flight: []
third receive from jobs: []
dead-letter queue holds: ['resize photo 17']
InvalidParameterValue - Value 901 for parameter DelaySeconds is invalid. Reason: DelaySeconds must be >= 0 and <= 900.
```

In pytest the fixtures come with the package:

```python
def test_job_is_retried(sqs_client, sqs_simulator):
    url = sqs_client.create_queue(QueueName="jobs")["QueueUrl"]
    sqs_client.send_message(QueueUrl=url, MessageBody="job")
    sqs_client.receive_message(QueueUrl=url)                  # a worker takes it and crashes
    sqs_simulator.clock.advance(31)                           # the visibility timeout passes
    assert sqs_simulator.inspect("jobs").visible_bodies == ["job"]
```

## How it works

```mermaid
flowchart LR
    C["your code"] -->|"boto3 call"| B["botocore<br/>validates and serializes"]
    B -->|"before-call event"| H{{"simulator hook"}}
    H --> E[("engine<br/>queues · messages · clock")]
    E -->|"status + parsed response"| B
    B -->|"response or modeled exception"| C
    R[("recordings of real SQS<br/>tests/fixtures/real")] -. "replayed by the tests" .-> E
```

botocore still validates parameters, runs the resource layer and raises modeled exceptions; the simulator only
supplies what SQS would have answered. Details: [how it works](docs/how-it-works.md).

## How close is it to real SQS?

The same scenarios, run on real SQS and on each emulator ([method and every number](docs/comparison.md)):

<!-- scores -->
Held-out scenarios (40 scenarios, 329 calls; the engine was frozen before they were written and not changed after):

| | aws-sqs-simulator | moto 5.2 | LocalStack 3.8.1 |
|---|---|---|---|
| Scenarios that agree with real SQS | 35 of 40 | 7 of 40 | 10 of 40 |
| Calls with the same outcome (success, or the same error) | 99.1% | 80.9% | 87.5% |
| Calls with the same response fields and values | 97.9% | 68.1% | 75.1% |
<!-- /scores -->

> [!NOTE]
> The held-out numbers are the ones to expect on calls nobody has recorded yet. The numbers on the scenarios the
> engine was developed and corrected on, and every difference, are in the [comparison](docs/comparison.md).

## Documentation

| Guide | What is in it |
|---|---|
| [Getting started](docs/getting-started.md) | Install, pytest fixtures, the clock, inspecting queues |
| [Recipes](docs/recipes.md) | FIFO, dead-letter queues and redrive, batches, long polling, duplicates, regions, throttling |
| [A pipeline with other simulators](https://github.com/phungmanhcuong/aws-lambda-simulator/blob/main/docs/recipes.md#a-pipeline-upload-queue-function-table) | An S3 upload, an SQS queue, a Lambda function and a DynamoDB table in one test |
| [Migrating](docs/migrating.md) | From moto or LocalStack; using it next to moto |
| [Reference](docs/reference.md) | The operations, `Simulator`, `Faults`, `QueueView`, queue attributes |
| [Errors](docs/errors.md) | Which exception for which situation; batches; `NotSimulated` |
| [FAQ](docs/faq.md) | aioboto3, threads, freezegun, xdist, policies |
| [How it works](docs/how-it-works.md) | The botocore hook, the engine, how recordings become tests |
| [Comparison](docs/comparison.md) | Agreement with real SQS, next to moto and LocalStack |
| [Real SQS findings](docs/real-sqs-findings.md) | Behaviours of real SQS that surprised the first version of the engine |
| [Limits](docs/limits.md) | What is not simulated |
| [Stories](docs/stories.md) | Every test, as Given / When / Then: what the simulator is checked to do |
| [Related projects](docs/related.md) | moto, ElasticMQ, goaws, LocalStack, and what their issue trackers showed |

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for the setup, the tests and how a new
behaviour gets recorded. Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## License

[Apache-2.0](LICENSE). Not affiliated with Amazon Web Services. "Amazon SQS" is a trademark of Amazon.com, Inc. or its
affiliates; see [NOTICE](NOTICE).
