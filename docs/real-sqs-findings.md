# What real Amazon SQS does

Behaviours found in the recordings (region ap-southeast-1, December 2026, boto3 1.44) that differ from what is
commonly assumed, or from what other emulators return.

## Errors

| Request | Real SQS |
|---|---|
| any error | `Error.Code` is the old query-protocol code (`AWS.SimpleQueueService.NonExistentQueue`, `QueueAlreadyExists`), `Error.QueryErrorCode` the exception name (`QueueDoesNotExist`, `QueueNameExists`); boto3 picks the exception class from the second |
| `DeleteMessage` with a malformed receipt handle | HTTP 404 `ReceiptHandleIsInvalid`: "The input receipt handle \"x\" is not a valid receipt handle." |
| `ChangeMessageVisibility` with a malformed receipt handle | HTTP 404 `ReceiptHandleIsInvalid`: "The input receipt handle is invalid." (no handle in the message) |
| `DeleteMessage` again with a handle already used | succeeds |
| `SendMessage` with an empty body | `MissingParameter`: "The request must contain the parameter MessageBody." |
| a second `PurgeQueue` within 60 seconds | HTTP 403 `AWS.SimpleQueueService.PurgeQueueInProgress` |

## Queues

| Request | Real SQS |
|---|---|
| `CreateQueue` for an existing name with the same attributes, or none | succeeds and returns the URL |
| `CreateQueue` for an existing name with another value | `QueueAlreadyExists`, naming the attribute |
| default `MaximumMessageSize` | `1048576` (1 MiB) |
| `GetQueueAttributes` without `AttributeNames` | an empty response, not all attributes |
| `SetQueueAttributes` with `FifoQueue` | `InvalidAttributeName`: "Unknown Attribute FifoQueue." |
| `RedrivePolicy` with `"maxReceiveCount":"1"` | stored and returned with the number: `"maxReceiveCount":1` |
| `ListQueueTags` on a queue without tags, `ReceiveMessage` on an empty queue | the key (`Tags`, `Messages`) is absent |

## FIFO queues

| Request | Real SQS |
|---|---|
| a second send with the same deduplication id | succeeds and returns the `MessageId` and `SequenceNumber` of the first message, also when the body differs |
| `DelaySeconds` on a message | `InvalidParameterValue`: "... The request include parameter that is not valid for this queue type." |
| `MessageGroupId` on a standard queue | accepted |
| `MessageDeduplicationId` on a standard queue | `InvalidParameterValue` |

## Dead-letter queues

A message received `maxReceiveCount` times is not returned by the next receive on the source queue; it is then in
the dead-letter queue, and its `ApproximateReceiveCount` goes on counting from the source queue's count.
