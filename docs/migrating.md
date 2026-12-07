# Migrating from moto or LocalStack

The simulator answers the same boto3 calls, so the code under test does not change: only the test setup does.
Each block below runs in the test suite.

## From moto

| moto | aws-sqs-simulator |
|---|---|
| `@mock_aws` / `with mock_aws():` | `with Simulator() as sim:` or the `sqs_simulator` fixture |
| `time.sleep(31)` or `freezegun` to pass a visibility timeout | `sim.clock.advance(31)` |
| `sqs_backends[account][region].queues[name]` to look inside | `sim.inspect(name)` (a read-only copy) |
| other AWS services in the same test | keep `mock_aws` for them; see below |

```python
import boto3
from sqs_simulator import Simulator

# before: with mock_aws(): ...
with Simulator() as sim:
    sqs = boto3.client("sqs", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    url = sqs.create_queue(QueueName="jobs", Attributes={"VisibilityTimeout": "30"})["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="job")
    sqs.receive_message(QueueUrl=url)
    sim.clock.advance(31)                     # before: time.sleep(31)
    assert sqs.receive_message(QueueUrl=url)["Messages"][0]["Body"] == "job"
```

Differences you may notice: error codes and messages are those of real SQS (moto's differ on most error paths, see
the [comparison](comparison.md)); an operation outside the simulator raises `NotSimulated` instead of answering.

### moto for the other services

The simulator only answers clients of the `sqs` service, and it answers them before any HTTP layer, so it can sit
inside `mock_aws` (moto then serves S3, SNS, DynamoDB, ...):

```python
import boto3
from moto import mock_aws
from sqs_simulator import Simulator

with mock_aws(), Simulator():
    kw = dict(region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    s3, sqs = boto3.client("s3", **kw), boto3.client("sqs", **kw)
    s3.create_bucket(Bucket="uploads")                 # moto
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]      # the simulator
    sqs.send_message(QueueUrl=url, MessageBody="s3://uploads/a.txt")
```

The order of the two context managers does not matter: the simulator answers at botocore's `before-call` event,
before moto's HTTP mock is reached.

## From LocalStack

| LocalStack | aws-sqs-simulator |
|---|---|
| `endpoint_url="http://localhost:4566"` on every client | nothing: drop `endpoint_url`, start a `Simulator` |
| a container started before the tests | nothing to start |
| `sleep` while a visibility timeout passes | `sim.clock.advance(seconds)` |
| queue URLs with `localhost:4566` | real-looking URLs, `https://sqs.<region>.amazonaws.com/123456789012/<name>` |

If your code builds its client with an `endpoint_url` from configuration, leave it unset in tests: a client with an
`endpoint_url` is still answered by the simulator (botocore calls `before-call` before it connects), but nothing
needs it. Code that parses the queue URL should not depend on the host.

## What you lose

The simulator covers SQS only, in one process. A worker in another process, or a non-Python service, cannot reach
it: keep LocalStack or ElasticMQ for those tests ([related projects](related.md)).
