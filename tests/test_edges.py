"""Edge cases of policies, the Simulator life cycle and move tasks that the recorded scenarios do not reach."""
import base64
import json

import boto3
import botocore.client
import pytest
from botocore.exceptions import ClientError

from sqs_simulator import Simulator

ACCOUNT = "123456789012"


def client(region="us-east-1"):
    return boto3.client("sqs", region_name=region, aws_access_key_id="testing", aws_secret_access_key="testing")


def error_code(info) -> str:
    return info.value.response["Error"]["Code"]


def test_policy_account_ids_in_a_list_become_root_arns_and_other_principals_stay():
    with Simulator():
        sqs = client()
        url = sqs.create_queue(QueueName="p")["QueueUrl"]
        policy = {"Statement": [{"Effect": "Allow", "Principal": {"AWS": [ACCOUNT, "arn:aws:iam::210987654321:user/u"]},
                                 "Action": "SQS:SendMessage", "Resource": "*"}]}
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": json.dumps(policy)})
        got = json.loads(sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["Policy"])["Attributes"]["Policy"])
        assert got["Statement"][0]["Principal"]["AWS"] == [f"arn:aws:iam::{ACCOUNT}:root",
                                                          "arn:aws:iam::210987654321:user/u"]


def test_a_policy_that_is_not_json_is_kept_as_given():
    with Simulator():
        sqs = client()
        url = sqs.create_queue(QueueName="p")["QueueUrl"]
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": "not json"})
        assert sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["Policy"])["Attributes"]["Policy"] == "not json"


@pytest.mark.parametrize("policy, message", [
    ("[1, 2]", "Redrive policy is not a valid JSON map."),
    (json.dumps({"maxReceiveCount": 3}), "does not contain mandatory attribute: deadLetterTargetArn."),
])
def test_a_redrive_policy_must_be_a_map_with_a_target(policy, message):
    with Simulator():
        sqs = client()
        url = sqs.create_queue(QueueName="src")["QueueUrl"]
        with pytest.raises(ClientError) as info:
            sqs.set_queue_attributes(QueueUrl=url, Attributes={"RedrivePolicy": policy})
        assert message in info.value.response["Error"]["Message"]


def test_start_and_stop_twice_patch_and_restore_botocore_once():
    original = botocore.client.BaseClient._make_api_call
    sim = Simulator()
    assert sim.start() is sim
    patched = botocore.client.BaseClient._make_api_call
    assert patched is not original
    assert sim.start() is sim                                    # a second start keeps the same patch
    assert botocore.client.BaseClient._make_api_call is patched
    sim.stop()
    sim.stop()                                                   # a second stop is a no-op
    assert botocore.client.BaseClient._make_api_call is original


def dead_letter_setup(sim, sqs):
    """A source queue with one message moved to its dead-letter queue; returns (src url, dlq url, dlq arn)."""
    dlq = sqs.create_queue(QueueName="dlq")["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    src = sqs.create_queue(QueueName="src", Attributes={"RedrivePolicy": json.dumps(
        {"deadLetterTargetArn": arn, "maxReceiveCount": 1}), "VisibilityTimeout": "1"})["QueueUrl"]
    sqs.send_message(QueueUrl=src, MessageBody="m")
    sqs.receive_message(QueueUrl=src)
    sim.clock.advance(2)
    sqs.receive_message(QueueUrl=src)                            # moved to the dead-letter queue
    return src, dlq, arn


def test_a_move_task_whose_destination_is_deleted_completes_and_moves_nothing():
    with Simulator() as sim:
        sqs = client()
        _, _, arn = dead_letter_setup(sim, sqs)
        other = sqs.create_queue(QueueName="other")["QueueUrl"]
        other_arn = sqs.get_queue_attributes(QueueUrl=other, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sqs.start_message_move_task(SourceArn=arn, DestinationArn=other_arn)
        sqs.delete_queue(QueueUrl=other)
        sim.clock.advance(5)
        task = sqs.list_message_move_tasks(SourceArn=arn)["Results"][0]
        assert task["Status"] == "COMPLETED"
        assert task["ApproximateNumberOfMessagesMoved"] == 0
        assert sim.inspect("dlq").visible_bodies == ["m"]


def test_cancelling_an_unknown_task_of_a_real_queue_is_an_invalid_handle():
    with Simulator() as sim:
        sqs = client()
        _, _, arn = dead_letter_setup(sim, sqs)
        handle = base64.b64encode(json.dumps({"taskId": "x", "sourceArn": arn}).encode()).decode()
        with pytest.raises(ClientError) as info:
            sqs.cancel_message_move_task(TaskHandle=handle)
        assert error_code(info) in ("InvalidParameterValue", "InvalidParameterValueException")
        assert "TaskHandle is invalid" in info.value.response["Error"]["Message"]


def test_cancelling_a_finished_task_is_refused():
    with Simulator() as sim:
        sqs = client()
        _, _, arn = dead_letter_setup(sim, sqs)
        handle = sqs.start_message_move_task(SourceArn=arn)["TaskHandle"]
        sim.clock.advance(5)
        with pytest.raises(ClientError) as info:
            sqs.cancel_message_move_task(TaskHandle=handle)
        assert "Only active tasks can be cancelled." in info.value.response["Error"]["Message"]
        assert sim.inspect("src").visible_bodies == ["m"]       # the finished task did move the message back
