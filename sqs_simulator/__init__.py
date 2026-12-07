"""aws-sqs-simulator: Amazon SQS in memory for boto3, with the responses and errors real SQS gives, on a clock
you can move.

    import boto3
    from sqs_simulator import Simulator

    with Simulator() as sim:
        sqs = boto3.client("sqs", region_name="us-east-1")
        url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
        sqs.send_message(QueueUrl=url, MessageBody="hello")
        sim.clock.advance(30)          # let a visibility timeout pass without sleeping
"""
from .engine import Clock, Engine, Faults, MessageView, NotSimulated, QueueView, SqsError
from .hook import Simulator

__version__ = "0.3.0"
__all__ = ["Simulator", "Clock", "Engine", "Faults", "QueueView", "MessageView", "SqsError", "NotSimulated"]
