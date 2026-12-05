import boto3

from sqs_simulator import Simulator

with Simulator() as sim:                           # every boto3 SQS client in the process now talks to memory
    sqs = boto3.client("sqs", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    dead = sqs.create_queue(QueueName="jobs-dead")["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=dead, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    jobs = sqs.create_queue(QueueName="jobs", Attributes={
        "VisibilityTimeout": "30",
        "RedrivePolicy": '{"deadLetterTargetArn": "%s", "maxReceiveCount": 2}' % arn})["QueueUrl"]

    sqs.send_message(QueueUrl=jobs, MessageBody="resize photo 17")
    for attempt in (1, 2):                         # a worker that takes the message and crashes, twice
        got = sqs.receive_message(QueueUrl=jobs, AttributeNames=["ApproximateReceiveCount"])["Messages"][0]
        print("attempt", attempt, "receive count", got["Attributes"]["ApproximateReceiveCount"])
        print("  while it is in flight:", sqs.receive_message(QueueUrl=jobs).get("Messages", []))
        sim.clock.advance(31)                      # the visibility timeout passes, without sleeping

    print("third receive from jobs:", sqs.receive_message(QueueUrl=jobs).get("Messages", []))
    print("dead-letter queue holds:", [m["Body"] for m in sqs.receive_message(QueueUrl=dead)["Messages"]])
    try:
        sqs.send_message(QueueUrl=jobs, MessageBody="later", DelaySeconds=901)
    except sqs.exceptions.ClientError as e:
        print(e.response["Error"]["Code"], "-", e.response["Error"]["Message"])
