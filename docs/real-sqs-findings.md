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

## Receipt handles

| Request | Real SQS |
|---|---|
| `DeleteMessage` with an older handle, after the message was received again | deletes the message: every handle a message was received with keeps working |
| `ChangeMessageVisibility` with an older handle, or after the timeout has expired | succeeds and applies to the message |
| `ChangeMessageVisibility` so that time in flight plus the new timeout passes 12 hours | `InvalidParameterValue`: "Total VisibilityTimeout for the message is beyond the limit [43200 seconds]." |
| a handle of another queue | HTTP 404 `ReceiptHandleIsInvalid`: "The receipt handle \"...\" is not valid for this queue." |
| an empty handle | `MissingParameter` |

## Messages and attributes

| Request | Real SQS |
|---|---|
| a body with a character outside XML 1.0 (`\u0000`, `\u000b`, `￿`) | `InvalidMessageContents` naming the character |
| an attribute name starting with `AWS.` or `Amazon` in any case, starting or ending with a dot, with two dots, with a space | `InvalidParameterValue`, a different message for each |
| 11 message attributes | "Number of message attributes [11] exceeds the allowed maximum [10]." |
| a `Number` attribute of `1e126`, `NaN`, 39 digits | refused; the accepted range is below 10^126 |
| `StringValue` on a `Binary` attribute, or both values | "... with type 'Binary' must use field 'Binary'." / "... must have a single value." |
| `MessageAttributeNames=["app.*"]` | also returns `app_other`: the filter is the prefix before `.*` |
| `MessageSystemAttributes` | only `AWSTraceHeader`; the response gains `MD5OfMessageSystemAttributes` |

## Queue attributes and tags

| Request | Real SQS |
|---|---|
| `CreateQueue` for an existing name with other tags | `QueueAlreadyExists`: "... a different value for tags " |
| `RedrivePolicy`, `RedriveAllowPolicy` set to an empty string | the attribute is removed |
| `RedrivePolicy` to a queue of the other type (FIFO / standard) | "Dead-letter queue must be same type of queue as the source.." |
| `RedrivePolicy` to a queue whose `RedriveAllowPolicy` is `denyAll`, or `byQueue` without this queue | refused, with the policy printed as `RedrivePolicy(maxReceiveCount=3, deadLetterTargetArn=...)` |
| `GetQueueAttributes` naming only attributes that are not set | an empty response |
| `ListDeadLetterSourceQueues` right after a policy was removed | may still list the queue for a while (not simulated) |
| `TagQueue` with no tags, a key over 128 characters, a key starting with `aws:`, a 51st tag | refused, a different message for each |

## FIFO queues, continued

| Request | Real SQS |
|---|---|
| a message of a group is in flight | only the *later* messages of the group are held back: an earlier one made visible again is delivered while later ones are still in flight |
| `DeduplicationScope=messageGroup` | the same deduplication id in another group is a new message |
| `FifoThroughputLimit=perMessageGroupId` without `DeduplicationScope=messageGroup` | `InvalidAttributeValue`, on create and on a later change of either attribute |
| `MessageGroupId` / `MessageDeduplicationId` with a space, a non-ASCII letter, 129 characters | `InvalidParameterValue`; a `MessageGroupId` on a standard queue is checked the same way |
| `DelaySeconds=0` on a message | accepted; only a non-zero delay is refused |
| the same `ReceiveRequestAttemptId` again | the same messages with new receipt handles; after one of them was deleted: "The receiveRequestAttemptId is not valid anymore since the receive call is not retryable." |
| a message moved to a FIFO dead-letter queue | has a new `SequenceNumber`, a new `MessageDeduplicationId` (a UUID) and the attribute `DeadLetterQueueSourceArn` |

## Batches

| Request | Real SQS |
|---|---|
| `SendMessageBatch` on a FIFO queue with one entry that cannot be accepted | the whole request fails with `InvalidParameterValue`; on a standard queue only that entry is in `Failed` |
| an entry with an empty body | `Failed` with the code `EmptyValue`: "No Value Found for SendMessageBatchRequestEntry.2.MessageBody." |
| an entry over the size limit | "One or more parameters cannot be validated. Reason: Message must be shorter than 1024 bytes." |
| `ChangeMessageVisibilityBatch` with the handle of a deleted message | `Failed` with the code `ReceiptHandleIsInvalid` |
