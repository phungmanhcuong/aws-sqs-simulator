# Recipes

Short, complete examples. Each block runs in the test suite (`tests/test_docs.py`). They all start the same way:

```python
import boto3
from sqs_simulator import Simulator

def client(region="us-east-1"):
    return boto3.client("sqs", region_name=region, aws_access_key_id="test", aws_secret_access_key="test")
```

The blocks below assume that one.

## A FIFO queue: order per group, deduplication

```python
with Simulator() as sim:
    sqs = client()
    url = sqs.create_queue(QueueName="orders.fifo", Attributes={
        "FifoQueue": "true", "ContentBasedDeduplication": "true"})["QueueUrl"]
    first = sqs.send_message(QueueUrl=url, MessageBody="pay 17", MessageGroupId="customer-1")
    again = sqs.send_message(QueueUrl=url, MessageBody="pay 17", MessageGroupId="customer-1")
    assert again["MessageId"] == first["MessageId"]           # same body within 5 minutes: deduplicated
    sqs.send_message(QueueUrl=url, MessageBody="ship 17", MessageGroupId="customer-1")

    got = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
    assert [m["Body"] for m in got] == ["pay 17", "ship 17"]
    assert sqs.receive_message(QueueUrl=url).get("Messages") is None   # the group is held while in flight

    sim.clock.advance(301)                                     # the deduplication window passes
    later = sqs.send_message(QueueUrl=url, MessageBody="pay 17", MessageGroupId="customer-1")
    assert later["MessageId"] != first["MessageId"]
```

## A dead-letter queue, then redrive with a move task

```python
import json

with Simulator() as sim:
    sqs = client()
    dlq = sqs.create_queue(QueueName="jobs-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    jobs = sqs.create_queue(QueueName="jobs", Attributes={
        "VisibilityTimeout": "10",
        "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 1})})["QueueUrl"]
    sqs.send_message(QueueUrl=jobs, MessageBody="poison")

    sqs.receive_message(QueueUrl=jobs)                         # a worker fails once
    sim.clock.advance(11)
    assert sqs.receive_message(QueueUrl=jobs).get("Messages") is None   # moved on this receive
    assert sim.inspect("jobs-dlq").visible_bodies == ["poison"]

    sqs.start_message_move_task(SourceArn=dlq_arn)             # back to the queue it came from
    assert sqs.list_message_move_tasks(SourceArn=dlq_arn)["Results"][0]["Status"] == "RUNNING"
    sim.clock.advance(5)
    status = sqs.list_message_move_tasks(SourceArn=dlq_arn)["Results"][0]
    assert status["Status"] == "COMPLETED" and status["ApproximateNumberOfMessagesMoved"] == 1
    assert sim.inspect("jobs").visible_bodies == ["poison"]
```

## A batch where one entry fails

```python
with Simulator():
    sqs = client()
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    out = sqs.send_message_batch(QueueUrl=url, Entries=[
        {"Id": "ok", "MessageBody": "fine"},
        {"Id": "late", "MessageBody": "too late", "DelaySeconds": 901}])
    assert [e["Id"] for e in out["Successful"]] == ["ok"]
    failed = out["Failed"][0]
    assert failed["Id"] == "late" and failed["Code"] == "InvalidParameterValue" and failed["SenderFault"]
```

A batch call does not raise for failed entries: check `Failed` every time. On a FIFO queue one bad entry fails the
whole call instead, as on SQS.

## Long polling without waiting

```python
import time

with Simulator() as sim:
    sqs = client()
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="soon", DelaySeconds=15)
    started, clock_before = time.monotonic(), sim.clock.now()
    got = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=20)["Messages"]
    assert got[0]["Body"] == "soon"
    assert time.monotonic() - started < 1                       # nothing slept
    assert 14 < sim.clock.now() - clock_before < 16             # the clock moved to when the message became visible
```

The clock is shared by all queues of the simulator: a long poll that moves it also moves visibility timeouts and
delays elsewhere. Tests with several consumers usually advance the clock by hand instead.

## The resource layer

```python
with Simulator():
    queue = boto3.resource("sqs", region_name="us-east-1", aws_access_key_id="test",
                           aws_secret_access_key="test").create_queue(QueueName="jobs")
    queue.send_message(MessageBody="hello")
    for message in queue.receive_messages(MaxNumberOfMessages=10):
        assert message.body == "hello"
        message.delete()
    assert queue.attributes["ApproximateNumberOfMessages"] == "0"
```

## A consumer that survives duplicates

Real standard queues deliver at least once, not exactly once, and in no fixed order. `Faults` turns that on for
standard queues (FIFO queues are never affected), with a seed so a failure can be replayed:

```python
from sqs_simulator import Faults

def consume(sqs, url, done):
    """The code under test: must apply each order once, whatever SQS delivers."""
    for _ in range(50):
        for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", []):
            done.setdefault(m["MessageId"], m["Body"])          # idempotent by message id
            sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])

with Simulator(faults=Faults(seed=42, duplicate=0.3, shuffle=True, short_receive=True)):
    sqs = client()
    url = sqs.create_queue(QueueName="orders")["QueueUrl"]
    for i in range(20):
        sqs.send_message(QueueUrl=url, MessageBody=f"order {i}")
    done = {}
    consume(sqs, url, done)
    assert sorted(done.values()) == sorted(f"order {i}" for i in range(20))
```

A duplicate keeps its `MessageId`, as on SQS; it is a second copy that stays behind when the first is received, so
deleting the first delivery does not stop the second.

## Queues in two regions

```python
with Simulator() as sim:
    east, west = client("us-east-1"), client("eu-west-1")
    east.create_queue(QueueName="jobs")
    try:
        west.get_queue_url(QueueName="jobs")
    except west.exceptions.QueueDoesNotExist:
        pass                                                   # a queue lives in its own region
    west.create_queue(QueueName="jobs")                        # a second queue with the same name
    assert sim.inspect("jobs", region="eu-west-1").arn.startswith("arn:aws:sqs:eu-west-1:")
```

As on SQS, the region of the client decides which queue a call reaches: a queue URL of another region gives
`QueueDoesNotExist` (recorded on real SQS).

## Re-creating a queue in setup code

```python
with Simulator() as sim:
    sqs = client()
    sqs.delete_queue(QueueUrl=sqs.create_queue(QueueName="jobs")["QueueUrl"])
    try:
        sqs.create_queue(QueueName="jobs")
    except sqs.exceptions.QueueDeletedRecently:
        sim.clock.advance(60)                                  # real SQS: wait 60 seconds
    sqs.create_queue(QueueName="jobs")
```

Tests that tear down and re-create the same queue name in one simulator need this; a fresh `Simulator()` or
`sim.reset()` forgets deleted names.

## Throttling and other failures your code must handle

```python
with Simulator() as sim:
    sqs = client()
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    sim.fail_next("SendMessage", times=2)                      # RequestThrottled, twice
    for attempt in range(3):
        try:
            sqs.send_message(QueueUrl=url, MessageBody="x")
            break
        except sqs.exceptions.RequestThrottled:
            continue
    assert attempt == 2 and sim.inspect("jobs").visible_bodies == ["x"]
```

`fail_next(operation="*", code="RequestThrottled", message=..., status=400, times=1)` takes any code: modeled codes
raise their modeled exception (`QueueDoesNotExist`, `KmsThrottled`, ...), others a plain `ClientError`.
botocore's own retries are off for these, as for any response the simulator gives.
