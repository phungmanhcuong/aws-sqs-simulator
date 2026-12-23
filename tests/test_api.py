"""The simulator as code uses it: the clock, the resource layer, modeled exceptions, isolation.

Written as stories (mockkit): Given / When / Then."""
import threading
import time

import boto3
from mockkit.story import feature

from sqs_simulator import NotSimulated, Simulator
from sqs_simulator.engine import Engine

pytestmark = feature("Using boto3 with the simulator")

KW = dict(region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")


def test_visibility_timeout_passes_without_sleeping(story, sqs):
    """A test of a ten-minute visibility timeout takes no time."""
    story.given("a queue with a visibility timeout of 600 seconds and one message, received once")
    url = sqs.create_queue(QueueName="jobs", Attributes={"VisibilityTimeout": "600"})["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="work")
    started = time.monotonic()
    assert len(sqs.receive_message(QueueUrl=url)["Messages"]) == 1
    with story.when("it is received again at once") as hidden:
        hidden.value = sqs.receive_message(QueueUrl=url)
    with story.then("nothing is visible"):
        assert "Messages" not in hidden.value
    with story.when("the clock moves 601 seconds and it is received again") as again:
        sqs.simulator.clock.advance(601)
        again.value = sqs.receive_message(QueueUrl=url, AttributeNames=["ApproximateReceiveCount"])["Messages"][0]
    with story.then("the message is back with receive count 2, in under a second of real time"):
        assert again.value["Attributes"]["ApproximateReceiveCount"] == "2" and time.monotonic() - started < 1


def test_long_polling_does_not_block(story, sqs):
    """A long poll on an empty queue returns at once."""
    story.given("an empty queue")
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    started = time.monotonic()
    with story.when("a receive waits up to 20 seconds") as got:
        got.value = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=20)
    with story.then("it returns nothing, in under a second of real time"):
        assert "Messages" not in got.value and time.monotonic() - started < 1


def test_resource_layer(story, sqs):
    """boto3.resource works as the client does."""
    story.given("a queue made with boto3.resource, holding a message with an attribute")
    queue = boto3.resource("sqs", **KW).create_queue(QueueName="jobs")
    queue.send_message(MessageBody="a", MessageAttributes={"kind": {"DataType": "String", "StringValue": "x"}})
    with story.when("the message is received") as got:
        got.value = queue.receive_messages(MessageAttributeNames=["All"])[0]
    with story.then("it has its body and its attribute"):
        assert got.value.body == "a" and got.value.message_attributes["kind"]["StringValue"] == "x"
    with story.when("it is deleted"):
        got.value.delete()
    with story.then("the queue is empty"):
        assert queue.receive_messages() == []


def test_errors_are_the_exceptions_of_boto3(story, sqs):
    """`except sqs.exceptions.QueueDoesNotExist` works as with the real service."""
    story.given("one queue named jobs")
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    with story.when("a missing queue is looked up") as missing:
        sqs.get_queue_url(QueueName="missing")
    with story.then("QueueDoesNotExist is raised"):
        assert missing.raised(sqs.exceptions.QueueDoesNotExist)
    with story.when("the queue is created again with another delay") as other:
        sqs.create_queue(QueueName="jobs", Attributes={"DelaySeconds": "5"})
    with story.then("QueueNameExists is raised"):
        assert other.raised(sqs.exceptions.QueueNameExists)
    with story.when("an empty batch is sent") as empty:
        sqs.send_message_batch(QueueUrl=url, Entries=[])
    with story.then("EmptyBatchRequest is raised"):
        assert empty.raised(sqs.exceptions.EmptyBatchRequest)


def test_two_simulators_do_not_share_state(story):
    """A test does not see the queues of the test before it."""
    story.given("a queue created in one simulator")
    client = boto3.client("sqs", **KW)
    with Simulator():
        client.create_queue(QueueName="jobs")
    with Simulator():
        with story.when("the same client lists the queues of the next simulator") as listed:
            listed.value = client.list_queues()
        with story.then("there are none"):
            assert "QueueUrls" not in listed.value


def test_calls_from_several_threads(story, sqs):
    """Workers in threads lose no message and receive none twice."""
    story.given("a queue")
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    taken = []

    def send(n):
        for i in range(25):
            sqs.send_message(QueueUrl=url, MessageBody=f"{n}-{i}")

    def take():
        while found := sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages"):
            taken.extend(m["Body"] for m in found)

    def together(targets):
        threads = [threading.Thread(target=f, args=a) for f, a in targets]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    with story.when("8 threads send 25 messages each, then 8 threads receive until the queue is empty"):
        together([(send, (n,)) for n in range(8)])
        together([(take, ())] * 8)
    with story.then("each of the 200 messages was received once"):
        assert sorted(taken) == sorted(f"{n}-{i}" for n in range(8) for i in range(25))


def test_outside_the_scope_says_so(story, sqs):
    """A gap of the simulator never looks like an answer of SQS."""
    story.given("a queue")
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    with story.when("an operation of a future boto3 is called") as call:
        Engine().call("SomeFutureOperation", {}, {})
    with story.then("NotSimulated names it"):
        assert call.raised(NotSimulated, match="SomeFutureOperation")
    with story.when("a message attribute holds a list of values") as listed:
        sqs.send_message(QueueUrl=url, MessageBody="x", MessageAttributes={
            "tags": {"DataType": "String", "StringListValues": ["a", "b"]}})
    with story.then("NotSimulated names the attribute"):
        assert listed.raised(NotSimulated, match="tags")
