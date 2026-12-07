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
| `engine.py` | queues (per region), messages, the clock and `Faults`; one method per operation, `op_<OperationName>`; `QueueView` |
| `moves.py` | message move tasks, `AddPermission` / `RemovePermission`, retention |
| `hook.py` | the botocore hook and the `Simulator` class (`inspect`, `reset`, `fail_next`) |
| `pytest_plugin.py` | the `sqs_simulator` and `sqs_client` fixtures, registered through the `pytest11` entry point |
| `__init__.py` | the public names |

## Which clients are answered

`Simulator.start()` replaces botocore's `BaseClient._make_api_call` for the process. The first time any SQS client
makes a call, the simulator registers two handlers on that client's event system: one keeps the parameters after
botocore has validated them (`before-parameter-build`), the other answers at `before-call`. So clients created
before the simulator started are answered too. `stop()` puts `_make_api_call` back and unregisters the handlers from
every client it touched. The region of a call is the client's region: that is what picks the queue, as on SQS, not
the host in the queue URL. aiobotocore clients do not go through `_make_api_call` and are not answered.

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
