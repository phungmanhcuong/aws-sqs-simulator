# Errors

The simulator raises what botocore raises for real SQS: a `botocore.exceptions.ClientError`, or the modeled
subclass when SQS names one.

## Catching them

```python
import boto3
from botocore.exceptions import ClientError
from sqs_simulator import Simulator

with Simulator():
    sqs = boto3.client("sqs", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    try:
        sqs.get_queue_url(QueueName="missing")
    except sqs.exceptions.QueueDoesNotExist as e:             # the modeled class
        assert e.response["Error"]["Code"] == "AWS.SimpleQueueService.NonExistentQueue"
        assert e.response["Error"]["QueryErrorCode"] == "QueueDoesNotExist"
    try:
        sqs.create_queue(QueueName="bad name")
    except ClientError as e:                                  # no modeled class: plain ClientError
        assert e.response["Error"]["Code"] == "InvalidParameterValue"
```

`Error.Code` is the older query-protocol code (`AWS.SimpleQueueService.NonExistentQueue`) and `Error.QueryErrorCode`
names the exception, as real SQS sends them (recorded). Compare against `QueryErrorCode`, or catch the modeled
class, if your code must also work with clients that use the query protocol.

## The ones tests meet most

| Situation | Exception (`QueryErrorCode`) | `Error.Code` |
|---|---|---|
| queue does not exist, or is in another region | `QueueDoesNotExist` | `AWS.SimpleQueueService.NonExistentQueue` |
| create a queue with the same name and other attributes | `QueueNameExists` | `QueueAlreadyExists` |
| create a queue whose name was deleted less than 60 s ago | `QueueDeletedRecently` | `AWS.SimpleQueueService.QueueDeletedRecently` |
| a receipt handle of another queue, or not a handle | `ReceiptHandleIsInvalid` | `ReceiptHandleIsInvalid` |
| a FIFO receipt handle that was superseded or timed out | `InvalidParameterValueException` | `InvalidParameterValue` |
| two `PurgeQueue` calls within 60 s | `PurgeQueueInProgress` | `AWS.SimpleQueueService.PurgeQueueInProgress` |
| a batch with no entries, more than 10, or repeated ids | `EmptyBatchRequest`, `TooManyEntriesInBatchRequest`, `BatchEntryIdsNotDistinct` | `AWS.SimpleQueueService.<name>` |
| a bad parameter value | `InvalidParameterValueException` | `InvalidParameterValue` |
| an unknown or wrong-type queue attribute | `InvalidAttributeName`, `InvalidAttributeValue` | same |

## Batches do not raise

`SendMessageBatch`, `DeleteMessageBatch` and `ChangeMessageVisibilityBatch` answer with `Successful` and `Failed`
lists; a failed entry has `Id`, `Code`, `Message` and `SenderFault`. Only a malformed batch (empty, too many entries,
bad ids, over 1 MiB) raises. On a FIFO queue one entry that cannot be sent fails the whole call.

## Errors the simulator cannot produce by itself

Throttling, KMS failures and access denied never happen in memory. `sim.fail_next(...)` makes the next call fail
with any code: see [recipes](recipes.md#throttling-and-other-failures-your-code-must-handle).

## `NotSimulated`

An operation outside the [reference](reference.md) raises `sqs_simulator.NotSimulated` (a `NotImplementedError`),
naming the operation. It is not a `ClientError`: a test that hits it shows a gap of the simulator, not of your code.
