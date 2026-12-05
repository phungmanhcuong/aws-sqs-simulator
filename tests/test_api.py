"""The simulator as code uses it: the clock, the resource layer, modeled exceptions, isolation."""
import time

import boto3
import pytest

from sqs_simulator import NotSimulated, Simulator

KW = dict(region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")


def test_visibility_timeout_passes_without_sleeping(sqs):
    url = sqs.create_queue(QueueName="jobs", Attributes={"VisibilityTimeout": "600"})["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="work")
    started = time.monotonic()
    assert len(sqs.receive_message(QueueUrl=url)["Messages"]) == 1
    assert "Messages" not in sqs.receive_message(QueueUrl=url)
    sqs.simulator.clock.advance(601)
    again = sqs.receive_message(QueueUrl=url, AttributeNames=["ApproximateReceiveCount"])["Messages"][0]
    assert again["Attributes"]["ApproximateReceiveCount"] == "2" and time.monotonic() - started < 1


def test_long_polling_does_not_block(sqs):
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    started = time.monotonic()
    assert "Messages" not in sqs.receive_message(QueueUrl=url, WaitTimeSeconds=20)
    assert time.monotonic() - started < 1


def test_resource_layer(sqs):
    queue = boto3.resource("sqs", **KW).create_queue(QueueName="jobs")
    queue.send_message(MessageBody="a", MessageAttributes={"kind": {"DataType": "String", "StringValue": "x"}})
    message = queue.receive_messages(MessageAttributeNames=["All"])[0]
    assert message.body == "a" and message.message_attributes["kind"]["StringValue"] == "x"
    message.delete()
    assert queue.receive_messages() == []


def test_modeled_exceptions(sqs):
    with pytest.raises(sqs.exceptions.QueueDoesNotExist):
        sqs.get_queue_url(QueueName="missing")
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    with pytest.raises(sqs.exceptions.QueueNameExists):
        sqs.create_queue(QueueName="jobs", Attributes={"DelaySeconds": "5"})
    with pytest.raises(sqs.exceptions.EmptyBatchRequest):
        sqs.send_message_batch(QueueUrl=url, Entries=[])


def test_two_simulators_do_not_share_state():
    client = boto3.client("sqs", **KW)
    with Simulator():
        client.create_queue(QueueName="jobs")
    with Simulator():
        assert "QueueUrls" not in client.list_queues()


def test_outside_the_scope_says_so(sqs):
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    del url
    from sqs_simulator.engine import Engine
    with pytest.raises(NotSimulated, match="SomeFutureOperation"):
        Engine().call("SomeFutureOperation", {}, {})
