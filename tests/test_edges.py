"""Edge cases of policies, the Simulator life cycle and move tasks that the recorded scenarios do not reach.

Written as stories (mockkit): Given / When / Then."""
import base64
import json

import boto3
import botocore.client
import pytest
from botocore.exceptions import ClientError
from mockkit.story import feature

from sqs_simulator import Simulator

pytestmark = feature("Policies, move tasks and the life cycle")

ACCOUNT = "123456789012"


def client(region="us-east-1"):
    return boto3.client("sqs", region_name=region, aws_access_key_id="testing", aws_secret_access_key="testing")


@pytest.fixture()
def sim():
    with Simulator() as simulator:
        yield simulator


def attribute(sqs, url, name):
    return sqs.get_queue_attributes(QueueUrl=url, AttributeNames=[name])["Attributes"][name]


def test_policy_account_ids_in_a_list_become_root_arns_and_other_principals_stay(story, sim):
    """A policy reads back in the form SQS stores it."""
    story.given("a queue policy whose principals are an account id and a user's ARN")
    sqs = client()
    url = sqs.create_queue(QueueName="p")["QueueUrl"]
    user = "arn:aws:iam::210987654321:user/u"
    policy = {"Statement": [{"Effect": "Allow", "Principal": {"AWS": [ACCOUNT, user]},
                             "Action": "SQS:SendMessage", "Resource": "*"}]}
    with story.when("it is set and read back") as got:
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": json.dumps(policy)})
        got.value = json.loads(attribute(sqs, url, "Policy"))
    with story.then("the account id is its root ARN and the user is unchanged"):
        assert got.value["Statement"][0]["Principal"]["AWS"] == [f"arn:aws:iam::{ACCOUNT}:root", user]


def test_a_policy_that_is_not_json_is_kept_as_given(story, sim):
    """The simulator does not judge policies: it stores what it gets."""
    story.given("a queue")
    sqs = client()
    url = sqs.create_queue(QueueName="p")["QueueUrl"]
    with story.when("a policy that is not JSON is set"):
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": "not json"})
    with story.then("it reads back as given"):
        assert attribute(sqs, url, "Policy") == "not json"


@pytest.mark.parametrize("policy, message", [
    ("[1, 2]", "Redrive policy is not a valid JSON map."),
    (json.dumps({"maxReceiveCount": 3}), "does not contain mandatory attribute: deadLetterTargetArn."),
], ids=["a-list", "no-target"])
def test_a_redrive_policy_must_be_a_map_with_a_target(story, sim, policy, message):
    """A malformed redrive policy is refused with SQS's reason."""
    story.given("a queue")
    sqs = client()
    url = sqs.create_queue(QueueName="src")["QueueUrl"]
    with story.when(f"the redrive policy {policy} is set") as call:
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"RedrivePolicy": policy})
    with story.then("the error gives the reason"):
        assert call.raised(ClientError, match=message)


def test_start_and_stop_twice_patch_and_restore_botocore_once(story):
    """Starting or stopping a simulator twice does no harm."""
    story.given("a simulator that is not started")
    original = botocore.client.BaseClient._make_api_call
    sim = Simulator()
    with story.when("it is started twice") as patched:
        assert sim.start() is sim
        patched.value = botocore.client.BaseClient._make_api_call
        assert sim.start() is sim
    with story.then("botocore is patched once"):
        assert patched.value is not original
        assert botocore.client.BaseClient._make_api_call is patched.value
    with story.when("it is stopped twice"):
        sim.stop()
        sim.stop()
    with story.then("botocore is as before"):
        assert botocore.client.BaseClient._make_api_call is original


@pytest.fixture()
def dlq(sim):
    """The ARN of the queue `dlq`, which holds one message moved there from the queue `src`."""
    sqs = client()
    arn = attribute(sqs, sqs.create_queue(QueueName="dlq")["QueueUrl"], "QueueArn")
    src = sqs.create_queue(QueueName="src", Attributes={"RedrivePolicy": json.dumps(
        {"deadLetterTargetArn": arn, "maxReceiveCount": 1}), "VisibilityTimeout": "1"})["QueueUrl"]
    sqs.send_message(QueueUrl=src, MessageBody="m")
    sqs.receive_message(QueueUrl=src)
    sim.clock.advance(2)
    sqs.receive_message(QueueUrl=src)
    return arn


def test_a_move_task_whose_destination_is_deleted_completes_and_moves_nothing(story, sim, dlq):
    """A move task never loses a message."""
    story.given("a dead-letter queue with one message, and a move task to another queue")
    sqs = client()
    other = sqs.create_queue(QueueName="other")["QueueUrl"]
    sqs.start_message_move_task(SourceArn=dlq, DestinationArn=attribute(sqs, other, "QueueArn"))
    with story.when("that queue is deleted before the task ends") as task:
        sqs.delete_queue(QueueUrl=other)
        sim.clock.advance(5)
        task.value = sqs.list_message_move_tasks(SourceArn=dlq)["Results"][0]
    with story.then("the task completes with nothing moved, and the message is still there"):
        assert (task.value["Status"], task.value["ApproximateNumberOfMessagesMoved"]) == ("COMPLETED", 0)
        assert sim.inspect("dlq").visible_bodies == ["m"]


def test_cancelling_an_unknown_task_of_a_real_queue_is_an_invalid_handle(story, dlq):
    """A task handle SQS never gave out is refused."""
    story.given("a well-formed task handle that belongs to no task")
    handle = base64.b64encode(json.dumps({"taskId": "x", "sourceArn": dlq}).encode()).decode()
    with story.when("the task is cancelled") as call:
        client().cancel_message_move_task(TaskHandle=handle)
    with story.then("the handle is invalid"):
        assert call.raised(ClientError, match="InvalidParameterValue.*TaskHandle is invalid")


def test_cancelling_a_finished_task_is_refused(story, sim, dlq):
    """Only a running task can be cancelled."""
    story.given("a move task that has ended")
    handle = client().start_message_move_task(SourceArn=dlq)["TaskHandle"]
    sim.clock.advance(5)
    with story.when("it is cancelled") as call:
        client().cancel_message_move_task(TaskHandle=handle)
    with story.then("the call is refused, and the message is back in its source queue"):
        assert call.raised(ClientError, match="Only active tasks can be cancelled.")
        assert sim.inspect("src").visible_bodies == ["m"]


def test_move_task_settles_in_its_own_region(story, sim, dlq):
    """A call in another region does not disturb a move task."""
    story.given("a move task in us-east-1 whose time has come")
    client().start_message_move_task(SourceArn=dlq)
    sim.clock.advance(5)
    with story.when("queues are listed in eu-west-1"):
        client("eu-west-1").list_queues()
    with story.then("the message is back in the source queue of us-east-1"):
        assert sim.inspect("src", region="us-east-1").visible_bodies == ["m"]
