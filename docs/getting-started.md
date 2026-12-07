# Getting started

Every Python block on this page runs in the test suite (`tests/test_docs.py`), so it works as copied.

## 1. Install

```bash
pip install "aws-sqs-simulator @ git+https://github.com/phungmanhcuong/aws-sqs-simulator@v0.3.0"
```

Pin a tag (`@v0.3.0`) so CI runs the same version every time. The package is not on PyPI yet. Python 3.10+, and
the only dependency is `boto3`.

## 2. Turn it on around your code

```python
import boto3
from sqs_simulator import Simulator

with Simulator() as sim:
    sqs = boto3.client("sqs", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="hello")
    print(sqs.receive_message(QueueUrl=url)["Messages"][0]["Body"])
```

Inside the block every boto3 and botocore SQS client in the process is answered from memory, including clients
created before the block. Outside it, clients talk to AWS again.

Why the dummy credentials and region: botocore looks for credentials and a region before it builds a request,
and the simulator answers only after that. Any values work; nothing is sent. A client without them fails with
`NoCredentialsError` or `NoRegionError` before the simulator sees the call.

## 3. pytest

Installing the package registers two fixtures (a `pytest11` entry point; nothing to import):

| Fixture | What it is |
|---|---|
| `sqs_simulator` | a started `Simulator`, stopped after the test; `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_DEFAULT_REGION` (us-east-1) are set to dummy values for the test |
| `sqs_client` | a boto3 SQS client in us-east-1, answered by `sqs_simulator` |

```python
import boto3


def process_one(queue_url, fail=False):
    """The code under test: takes one job, deletes it only when it succeeds."""
    sqs = boto3.client("sqs")                     # its own client: the fixture's dummy environment answers it
    got = sqs.receive_message(QueueUrl=queue_url).get("Messages", [])
    if not got:
        return None
    if not fail:
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=got[0]["ReceiptHandle"])
    return got[0]["Body"]


def test_failed_job_comes_back(sqs_client, sqs_simulator):
    url = sqs_client.create_queue(QueueName="jobs", Attributes={"VisibilityTimeout": "60"})["QueueUrl"]
    sqs_client.send_message(QueueUrl=url, MessageBody="job")
    assert process_one(url, fail=True) == "job"   # received, not deleted
    assert process_one(url) is None               # in flight: nothing to receive
    sqs_simulator.clock.advance(61)               # the visibility timeout passes
    assert process_one(url) == "job"
    assert len(sqs_simulator.inspect("jobs")) == 0
```

Each `Simulator()` starts empty, so tests do not see each other's queues. Within one test, `sqs_simulator.reset()`
starts over (queues, messages, recorded calls), keeping the clock.

## 4. Time

Nothing in the simulator sleeps. `sim.clock` starts at the current time and moves when you say so:

| What | How it passes |
|---|---|
| a visibility timeout, a message delay | `sim.clock.advance(seconds)` |
| `ReceiveMessage` with `WaitTimeSeconds` on an empty queue | returns at once; the clock is moved to the moment a message becomes available, or by the wait time |
| the 5-minute deduplication window of a FIFO queue, the 60 seconds between two `PurgeQueue` calls, the 60 seconds before a deleted queue's name can be used again | `sim.clock.advance(seconds)` |

## 5. Looking inside

```python
import boto3
from sqs_simulator import Simulator

with Simulator() as sim:
    sqs = boto3.client("sqs", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="a")
    sqs.send_message(QueueUrl=url, MessageBody="b", DelaySeconds=30)
    sqs.receive_message(QueueUrl=url)

    view = sim.inspect("jobs")                    # a copy; inspecting receives nothing
    assert view.visible_bodies == []
    assert [m.body for m in view.in_flight] == ["a"] and view.in_flight[0].receive_count == 1
    assert [m.body for m in view.delayed] == ["b"]
    assert [name for name, _ in sim.calls] == ["CreateQueue", "SendMessage", "SendMessage", "ReceiveMessage"]
```

`inspect(name, region=None)` finds the queue in any region, or in the one you name. `sim.calls` lists every call
served, as `(operation name, parameters)`.

## 6. What differs from a real queue on purpose

A standard queue here delivers every message once, in the order sent, and `ReceiveMessage` returns as many messages
as you asked for when they are available. Real standard queues promise none of that. To test that your consumer
survives duplicates, reordering and short receives, turn those on: [recipes](recipes.md#a-consumer-that-survives-duplicates).
The rest is in [limits](limits.md).

## Next

- Patterns for FIFO queues, dead-letter queues, batches and more: [recipes](recipes.md).
- Coming from moto or LocalStack: [migrating](migrating.md).
- The operations and options: [reference](reference.md). Errors: [errors](errors.md). Questions: [FAQ](faq.md).
