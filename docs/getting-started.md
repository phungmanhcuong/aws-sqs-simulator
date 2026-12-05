# Getting started

## 1. Install

```bash
pip install "aws-sqs-simulator @ git+https://github.com/phungmanhcuong/aws-sqs-simulator"
```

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

## 3. A pytest fixture

```python
import boto3
import pytest
from sqs_simulator import Simulator

@pytest.fixture()
def sim():
    with Simulator() as s:
        yield s

def test_failed_job_comes_back(sim):
    sqs = boto3.client("sqs", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    url = sqs.create_queue(QueueName="jobs", Attributes={"VisibilityTimeout": "60"})["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="job")
    my_worker.poll_once(url, fail=True)             # receives, does not delete
    sim.clock.advance(61)                           # the visibility timeout passes
    assert my_worker.poll_once(url) == "job"
```

Each `Simulator()` starts empty, so tests do not see each other's queues.

## 4. Time

Nothing in the simulator sleeps. `sim.clock` starts at the current time and moves when you say so:

| What | How it passes |
|---|---|
| a visibility timeout, a message delay | `sim.clock.advance(seconds)` |
| `ReceiveMessage` with `WaitTimeSeconds` on an empty queue | returns at once; the clock is moved to the moment a message becomes available, or by the wait time |
| the 5-minute deduplication window of a FIFO queue, the 60 seconds between two `PurgeQueue` calls | `sim.clock.advance(seconds)` |

## 5. What differs from a real queue on purpose

A standard queue here delivers every message once, in the order sent, and `ReceiveMessage` returns as many messages
as you asked for when they are available. Real standard queues promise none of that: code that must survive
duplicates, reordering and short receives needs its own tests. See [limits](limits.md).

## 6. Inspection

```python
sim.calls                                    # [(operation name, parameters), ...] in order
sim.engine.queues["jobs"].messages           # the messages still in the queue, for assertions
```

## Next

- The operations and options: [reference](reference.md).
- How close it is to real SQS: [comparison](comparison.md).
