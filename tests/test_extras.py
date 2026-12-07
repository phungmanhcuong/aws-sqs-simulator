"""0.3.0 helpers: inspect, reset, opt-in delivery faults, regions, the pytest fixtures."""
import boto3
import pytest

from sqs_simulator import Faults, Simulator


def client(region="us-east-1"):
    return boto3.client("sqs", region_name=region, aws_access_key_id="t", aws_secret_access_key="t")


def test_inspect_splits_messages_and_changes_nothing():
    with Simulator() as sim:
        sqs = client()
        url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
        for body in ("a", "b"):
            sqs.send_message(QueueUrl=url, MessageBody=body)
        sqs.send_message(QueueUrl=url, MessageBody="later", DelaySeconds=60)
        sqs.receive_message(QueueUrl=url)                                   # "a" goes in flight
        view = sim.inspect("jobs")
        assert view.visible_bodies == ["b"]
        assert [m.body for m in view.in_flight] == ["a"] and view.in_flight[0].receive_count == 1
        assert [m.body for m in view.delayed] == ["later"] and 0 < view.delayed[0].visible_in <= 60
        assert len(view) == 3
        again = sim.inspect("jobs")                                         # inspecting received nothing
        assert again.in_flight[0].receive_count == 1 and again.visible_bodies == ["b"]
        with pytest.raises(KeyError):
            sim.inspect("nope")


def test_reset_drops_queues_and_calls_keeps_clock():
    with Simulator() as sim:
        sqs = client()
        sqs.create_queue(QueueName="jobs")
        sim.clock.advance(100)
        before = sim.clock.now()
        sim.reset()
        assert sim.calls == [] and sqs.list_queues().get("QueueUrls") is None
        assert sim.clock.now() >= before
        sqs.create_queue(QueueName="jobs")          # a reset forgets deleted names too


def test_queues_are_per_region():
    with Simulator() as sim:
        east, west = client("us-east-1"), client("us-west-2")
        east.create_queue(QueueName="jobs")
        with pytest.raises(west.exceptions.QueueDoesNotExist):
            west.get_queue_url(QueueName="jobs")
        west.create_queue(QueueName="jobs", Attributes={"VisibilityTimeout": "50"})
        assert sim.inspect("jobs", region="us-west-2").attributes["VisibilityTimeout"] == "50"
        assert sim.inspect("jobs", region="us-east-1").arn.startswith("arn:aws:sqs:us-east-1:")


def test_deleted_name_waits_sixty_seconds_on_the_clock():
    with Simulator() as sim:
        sqs = client()
        sqs.delete_queue(QueueUrl=sqs.create_queue(QueueName="jobs")["QueueUrl"])
        with pytest.raises(sqs.exceptions.QueueDeletedRecently):
            sqs.create_queue(QueueName="jobs")
        sim.clock.advance(60)
        sqs.create_queue(QueueName="jobs")


def test_without_faults_delivery_is_exact_and_ordered():
    with Simulator():
        sqs = client()
        url = sqs.create_queue(QueueName="q")["QueueUrl"]
        for i in range(10):
            sqs.send_message(QueueUrl=url, MessageBody=str(i))
        got = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
        assert [m["Body"] for m in got] == [str(i) for i in range(10)]


def drain(sqs, url, rounds=20):
    seen = []
    for _ in range(rounds):
        for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", []):
            seen.append(m["Body"])
            sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
    return seen


def test_faults_duplicate_shuffle_short_and_seeded():
    def run(seed):
        with Simulator(faults=Faults(seed=seed, duplicate=0.5, shuffle=True, short_receive=True)) as sim:
            sqs = client()
            url = sqs.create_queue(QueueName="q")["QueueUrl"]
            for i in range(20):
                sqs.send_message(QueueUrl=url, MessageBody=str(i))
            sizes = [len(sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", []))]
            sim.clock.advance(31)                              # those come back after the visibility timeout
            return sizes, drain(sqs, url)
    sizes, seen = run(7)
    assert set(seen) >= {str(i) for i in range(20)}            # nothing lost
    assert len(seen) > 20                                      # some delivered twice
    assert seen[:20] != [str(i) for i in range(20)]            # not in order
    assert sizes[0] < 10                                       # a short receive
    assert run(7) == (sizes, seen)                             # the same seed replays the same faults


def test_faults_leave_fifo_queues_alone():
    with Simulator(faults=Faults(seed=1, duplicate=1.0, shuffle=True, short_receive=True)):
        sqs = client()
        url = sqs.create_queue(QueueName="q.fifo", Attributes={"FifoQueue": "true",
                                                               "ContentBasedDeduplication": "true"})["QueueUrl"]
        for i in range(5):
            sqs.send_message(QueueUrl=url, MessageBody=str(i), MessageGroupId=f"g{i}")
        got = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
        assert [m["Body"] for m in got] == [str(i) for i in range(5)]


def test_faults_reject_a_bad_rate():
    with pytest.raises(ValueError):
        Faults(duplicate=1.5)


def test_pytest_fixtures(sqs_client, sqs_simulator):
    url = sqs_client.create_queue(QueueName="jobs")["QueueUrl"]
    boto3.client("sqs").send_message(QueueUrl=url, MessageBody="x")    # a client of the code under test: env credentials
    assert sqs_simulator.inspect("jobs").visible_bodies == ["x"]


def test_fail_next_counts_and_matches_operation():
    with Simulator() as sim:
        sqs = client()
        url = sqs.create_queue(QueueName="q")["QueueUrl"]
        sim.fail_next("SendMessage", times=2)
        sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])       # another operation: not failed
        for _ in range(2):
            with pytest.raises(sqs.exceptions.RequestThrottled):
                sqs.send_message(QueueUrl=url, MessageBody="x")
        sqs.send_message(QueueUrl=url, MessageBody="x")
        sim.fail_next(code="AWS.SimpleQueueService.NonExistentQueue", message="The specified queue does not exist.")
        with pytest.raises(sqs.exceptions.QueueDoesNotExist):
            sqs.list_queues()
        assert sim.inspect("q").visible_bodies == ["x"]


def test_duplicates_end_and_stale_handles_touch_nothing():
    with Simulator(faults=Faults(seed=3, duplicate=1.0)) as sim:
        sqs = client()
        url = sqs.create_queue(QueueName="q")["QueueUrl"]
        sqs.send_message(QueueUrl=url, MessageBody="x")
        first = sqs.receive_message(QueueUrl=url)["Messages"][0]
        sqs.delete_message(QueueUrl=url, ReceiptHandle=first["ReceiptHandle"])
        sqs.delete_message(QueueUrl=url, ReceiptHandle=first["ReceiptHandle"])     # again: the copy stays
        assert len(sim.inspect("q")) == 1
        second = sqs.receive_message(QueueUrl=url)["Messages"][0]                  # the copy, not copied again
        assert second["MessageId"] == first["MessageId"]
        sqs.delete_message(QueueUrl=url, ReceiptHandle=second["ReceiptHandle"])
        assert len(sim.inspect("q")) == 0


def test_reset_seeds_the_faults_again():
    def order(sim):
        sqs = client()
        url = sqs.create_queue(QueueName="q")["QueueUrl"]
        for i in range(8):
            sqs.send_message(QueueUrl=url, MessageBody=str(i))
        return [m["Body"] for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]]
    with Simulator(faults=Faults(seed=7, shuffle=True)) as sim:
        first = order(sim)
        sim.reset()
        assert order(sim) == first


def test_move_task_settles_in_its_own_region():
    import json
    with Simulator() as sim:
        east, west = client("us-east-1"), client("eu-west-1")
        dlq = east.create_queue(QueueName="dlq")["QueueUrl"]
        arn = east.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        src = east.create_queue(QueueName="src", Attributes={"RedrivePolicy": json.dumps(
            {"deadLetterTargetArn": arn, "maxReceiveCount": 1}), "VisibilityTimeout": "1"})["QueueUrl"]
        east.send_message(QueueUrl=src, MessageBody="m")
        east.receive_message(QueueUrl=src)
        sim.clock.advance(2)
        east.receive_message(QueueUrl=src)                       # moved to the dead-letter queue
        east.start_message_move_task(SourceArn=arn)
        sim.clock.advance(5)
        west.list_queues()                                       # a call in another region settles nothing wrong
        assert sim.inspect("src", region="us-east-1").visible_bodies == ["m"]
