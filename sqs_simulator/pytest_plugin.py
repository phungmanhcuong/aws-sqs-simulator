"""pytest fixtures, registered through the `pytest11` entry point when aws-sqs-simulator is installed.

    def test_retry(sqs_client, sqs_simulator):
        url = sqs_client.create_queue(QueueName="jobs")["QueueUrl"]
        sqs_simulator.clock.advance(31)

`sqs_simulator` is a started Simulator, stopped after the test. `sqs_client` is a boto3 SQS client in us-east-1 with
dummy credentials, answered by that simulator. The AWS_* variables are set to dummy values for the test, so code that
makes its own client does not look for real credentials.
"""
import pytest


@pytest.fixture()
def sqs_simulator(monkeypatch):
    from .hook import Simulator
    for name, value in (("AWS_ACCESS_KEY_ID", "testing"), ("AWS_SECRET_ACCESS_KEY", "testing"),
                        ("AWS_DEFAULT_REGION", "us-east-1")):
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    with Simulator() as sim:
        yield sim


@pytest.fixture()
def sqs_client(sqs_simulator):
    import boto3
    return boto3.client("sqs", region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing")
