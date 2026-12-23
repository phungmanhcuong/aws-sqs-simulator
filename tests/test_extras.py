"""What the simulator offers besides the operations: inspect, reset, fail_next, delivery faults, regions, fixtures.

Written as stories (mockkit): Given / When / Then."""
import boto3
import pytest
from mockkit.story import feature

from sqs_simulator import Faults, Simulator

pytestmark = feature("Test helpers and delivery faults")


def client(region="us-east-1"):
    return boto3.client("sqs", region_name=region, aws_access_key_id="t", aws_secret_access_key="t")


@pytest.fixture()
def sim():
    with Simulator() as simulator:
        yield simulator


def queue_with(sqs, bodies, name="q"):
    url = sqs.create_queue(QueueName=name)["QueueUrl"]
    for body in bodies:
        sqs.send_message(QueueUrl=url, MessageBody=body)
    return url


NUMBERS = [str(i) for i in range(20)]


def test_inspect_splits_messages_and_changes_nothing(story, sim):
    """A test can look into a queue without receiving from it."""
    story.given("a queue with one message in flight, one visible and one delayed")
    sqs = client()
    url = queue_with(sqs, ["a", "b"], "jobs")
    sqs.send_message(QueueUrl=url, MessageBody="later", DelaySeconds=60)
    sqs.receive_message(QueueUrl=url)
    with story.when("the queue is inspected") as view:
        view.value = sim.inspect("jobs")
    with story.then("each message is in its group"):
        assert view.value.visible_bodies == ["b"] and len(view.value) == 3
        assert [(m.body, m.receive_count) for m in view.value.in_flight] == [("a", 1)]
        assert [m.body for m in view.value.delayed] == ["later"] and 0 < view.value.delayed[0].visible_in <= 60
    with story.then("inspecting received nothing"):
        again = sim.inspect("jobs")
        assert again.in_flight[0].receive_count == 1 and again.visible_bodies == ["b"]
    with story.when("a queue that does not exist is inspected") as missing:
        sim.inspect("nope")
    with story.then("KeyError is raised"):
        assert missing.raised(KeyError)


def test_reset_drops_queues_and_calls_keeps_clock(story, sim):
    """reset() gives the next test a clean start."""
    story.given("a simulator with a queue, whose clock was moved")
    sqs = client()
    sqs.create_queue(QueueName="jobs")
    sim.clock.advance(100)
    before = sim.clock.now()
    with story.when("it is reset"):
        sim.reset()
    with story.then("it has no recorded call and no queue, and the clock did not go back"):
        assert sim.calls == [] and sqs.list_queues().get("QueueUrls") is None
        assert sim.clock.now() >= before
    with story.when("the queue is created again at once") as call:
        sqs.create_queue(QueueName="jobs")
    with story.then("it works: a reset forgets deleted names too"):
        assert not call.raised(Exception)


def test_queues_are_per_region(story, sim):
    """The same name in two regions is two queues."""
    story.given("a queue in us-east-1")
    east, west = client("us-east-1"), client("us-west-2")
    east.create_queue(QueueName="jobs")
    with story.when("it is looked up in us-west-2") as call:
        west.get_queue_url(QueueName="jobs")
    with story.then("it does not exist there"):
        assert call.raised(west.exceptions.QueueDoesNotExist)
    with story.when("us-west-2 gets its own queue of that name"):
        west.create_queue(QueueName="jobs", Attributes={"VisibilityTimeout": "50"})
    with story.then("each region has its own"):
        assert sim.inspect("jobs", region="us-west-2").attributes["VisibilityTimeout"] == "50"
        assert sim.inspect("jobs", region="us-east-1").arn.startswith("arn:aws:sqs:us-east-1:")


def test_deleted_name_waits_sixty_seconds_on_the_clock(story, sim):
    """A deleted queue's name is refused for 60 seconds, as on SQS."""
    story.given("a queue that was just deleted")
    sqs = client()
    sqs.delete_queue(QueueUrl=sqs.create_queue(QueueName="jobs")["QueueUrl"])
    with story.when("it is created again at once") as early:
        sqs.create_queue(QueueName="jobs")
    with story.then("QueueDeletedRecently is raised"):
        assert early.raised(sqs.exceptions.QueueDeletedRecently)
    with story.when("it is created again after 60 seconds of the clock") as late:
        sim.clock.advance(60)
        sqs.create_queue(QueueName="jobs")
    with story.then("it works"):
        assert not late.raised(Exception)


def test_without_faults_delivery_is_exact_and_ordered(story, sim):
    """A plain test gets every message once and in order."""
    story.given("a queue with 10 messages")
    sqs = client()
    url = queue_with(sqs, NUMBERS[:10])
    with story.when("10 messages are received") as got:
        got.value = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
    with story.then("they come in the order they were sent"):
        assert [m["Body"] for m in got.value] == NUMBERS[:10]


def consume_with_faults(seed):
    """Receive and delete 20 messages under every fault: (size of the first receive, bodies in order of arrival)."""
    with Simulator(faults=Faults(seed=seed, duplicate=0.5, shuffle=True, short_receive=True)) as sim:
        sqs = client()
        url = queue_with(sqs, NUMBERS)
        first = len(sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", []))
        sim.clock.advance(31)                              # those come back after the visibility timeout
        seen = []
        for _ in range(20):
            for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", []):
                seen.append(m["Body"])
                sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
        return first, seen


def test_faults_duplicate_shuffle_short_and_seeded(story):
    """A consumer can be tested against what a standard queue may really do, repeatably."""
    story.given("a queue with 20 messages and faults: duplicates, random order, short receives, seed 7")
    with story.when("a consumer receives until the queue is empty") as run:
        run.value = consume_with_faults(7)
    first, seen = run.value
    with story.then("no message is lost, some come twice, and not in order"):
        assert set(seen) == set(NUMBERS) and len(seen) > 20 and seen[:20] != NUMBERS
    with story.then("a receive of 10 returned fewer"):
        assert first < 10
    with story.when("it runs again with the same seed") as again:
        again.value = consume_with_faults(7)
    with story.then("the same faults happen"):
        assert again.value == run.value


def test_faults_leave_fifo_queues_alone(story):
    """FIFO queues stay exact and ordered."""
    story.given("a FIFO queue with 5 messages in a simulator with every fault switched on")
    with Simulator(faults=Faults(seed=1, duplicate=1.0, shuffle=True, short_receive=True)):
        sqs = client()
        url = sqs.create_queue(QueueName="q.fifo", Attributes={"FifoQueue": "true",
                                                               "ContentBasedDeduplication": "true"})["QueueUrl"]
        for i in range(5):
            sqs.send_message(QueueUrl=url, MessageBody=str(i), MessageGroupId=f"g{i}")
        with story.when("10 messages are asked for") as got:
            got.value = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
        with story.then("all 5 come, once and in order"):
            assert [m["Body"] for m in got.value] == NUMBERS[:5]


def test_faults_reject_a_bad_rate(story):
    """A chance above 1 is a mistake of the test."""
    story.given("a duplicate rate of 1.5")
    with story.when("Faults is made with it") as made:
        Faults(duplicate=1.5)
    with story.then("ValueError is raised"):
        assert made.raised(ValueError)


def test_pytest_fixtures(story, sqs_client, sqs_simulator):
    """The pytest fixtures give a client, and credentials for clients the code under test makes itself."""
    story.given("a queue made with the fixture sqs_client")
    url = sqs_client.create_queue(QueueName="jobs")["QueueUrl"]
    with story.when("a client without credentials sends a message to it"):
        boto3.client("sqs").send_message(QueueUrl=url, MessageBody="x")
    with story.then("the message is in the simulator"):
        assert sqs_simulator.inspect("jobs").visible_bodies == ["x"]


def test_fail_next_counts_and_matches_operation(story, sim):
    """A test can check what its code does when SQS throttles it."""
    story.given("a queue, and two throttled calls planned for SendMessage")
    sqs = client()
    url = sqs.create_queue(QueueName="q")["QueueUrl"]
    sim.fail_next("SendMessage", times=2)
    with story.when("another operation is called") as other:
        sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])
    with story.then("it works"):
        assert not other.raised(Exception)
    for turn in ("first", "second"):
        with story.when(f"a message is sent for the {turn} time") as sent:
            sqs.send_message(QueueUrl=url, MessageBody="x")
        with story.then("RequestThrottled is raised"):
            assert sent.raised(sqs.exceptions.RequestThrottled)
    with story.when("it is sent for the third time"):
        sqs.send_message(QueueUrl=url, MessageBody="x")
    with story.then("only that message is in the queue"):
        assert sim.inspect("q").visible_bodies == ["x"]
    with story.when("the next call of any kind is told to fail with an error of choice") as listed:
        sim.fail_next(code="AWS.SimpleQueueService.NonExistentQueue", message="The specified queue does not exist.")
        sqs.list_queues()
    with story.then("it fails with that error's exception"):
        assert listed.raised(sqs.exceptions.QueueDoesNotExist)


def test_duplicates_end_and_stale_handles_touch_nothing(story):
    """A duplicated message is delivered twice, not for ever."""
    story.given("a queue with one message, and a duplicate rate of 1")
    with Simulator(faults=Faults(seed=3, duplicate=1.0)) as sim:
        sqs = client()
        url = queue_with(sqs, ["x"])
        with story.when("it is received and deleted twice with the same handle"):
            first = sqs.receive_message(QueueUrl=url)["Messages"][0]
            for _ in range(2):
                sqs.delete_message(QueueUrl=url, ReceiptHandle=first["ReceiptHandle"])
        with story.then("the copy is still there"):
            assert len(sim.inspect("q")) == 1
        with story.when("the copy is received and deleted") as second:
            second.value = sqs.receive_message(QueueUrl=url)["Messages"][0]
            sqs.delete_message(QueueUrl=url, ReceiptHandle=second.value["ReceiptHandle"])
        with story.then("it had the same message id, and the queue is empty"):
            assert second.value["MessageId"] == first["MessageId"] and len(sim.inspect("q")) == 0


def test_reset_seeds_the_faults_again(story):
    """After reset() a test sees the same faults as in a fresh simulator."""
    story.given("a simulator that shuffles with seed 7")
    with Simulator(faults=Faults(seed=7, shuffle=True)) as sim:
        sqs = client()

        def order():
            url = queue_with(sqs, NUMBERS[:8])
            return [m["Body"] for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]]

        with story.when("8 messages are received, before and after a reset") as orders:
            before = order()
            sim.reset()
            orders.value = (before, order())
        with story.then("they come in the same order"):
            assert orders.value[0] == orders.value[1]
