# How it works

## The hook

botocore emits a `before-call` event after it has validated the parameters and built the request. A handler that
returns a response is used instead of sending the request. The simulator registers such a handler on every SQS
client the first time the client makes a call.

```mermaid
sequenceDiagram
    autonumber
    participant Code as your code
    participant Boto as botocore client
    participant Sim as simulator
    Code->>Boto: sqs.receive_message(QueueUrl=..., WaitTimeSeconds=20)
    Boto->>Boto: validate parameters against the SQS model
    Boto->>Sim: before-call
    Sim->>Sim: pick visible messages at clock.now(), or move the clock
    Sim-->>Boto: (HTTP status, parsed response)
    Boto-->>Code: response, or ClientError / QueueDoesNotExist
```

## The engine

| Module | Role |
|---|---|
| `engine.py` | queues, messages and the clock; one method per operation, `op_<OperationName>` |
| `hook.py` | the botocore hook and the `Simulator` class |

A message carries the time it becomes visible. Sending with a delay, receiving and changing the visibility all set
that time; a receive returns the messages whose time has come. Nothing runs in the background.

## From real SQS to tests

1. A **scenario** is data: a list of operations with their parameters and waits (`tests/fixtures/scenarios`). Later
   steps can use values from earlier responses (`"${2.Messages.0.ReceiptHandle}"`).
2. The scenario is run once against **real Amazon SQS**, with real waits, and the responses are recorded
   (`tests/fixtures/real`), with queue names replaced by placeholders, the endpoint host, timestamps and the
   account id removed, and message ids and receipt handles replaced by numbered symbols.
3. `tests/test_real.py` runs every scenario in a fresh simulator, where a wait moves the clock, masks the result the
   same way and compares it with the recording, call by call.

Scenario files named `gemini_*` and `holdout_*` were written by Google Gemini, asked for cases an emulator is likely
to get wrong. Each was scored once before the engine was changed for it; the held-out files were scored once and the
engine was not changed afterwards.
