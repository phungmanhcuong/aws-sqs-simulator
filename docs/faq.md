# FAQ

## Does it work with aioboto3 / aiobotocore?

No. The simulator hooks the synchronous botocore client; aiobotocore's client sends its requests through its own
async code path, which the hook does not reach. Calls from an aioboto3 client go to AWS (or fail without
credentials). Use LocalStack or ElasticMQ for async code until this is supported.

## Is it thread-safe? Can a consumer thread block on a long poll?

Calls from several threads are answered one at a time in practice, but nothing is locked, and there is one clock for
the whole simulator. A `ReceiveMessage` with `WaitTimeSeconds` never blocks: on an empty queue it moves the clock and
returns. A test where one thread waits on a long poll while another sends will see the receive return empty at once.
Drive consumers step by step in the test thread instead, and move the clock yourself.

## Does it work with freezegun or time-machine?

The simulator's clock is `time.time()` plus what you added with `advance()`, so freezing `time.time()` freezes the
simulator's base time too, and `advance()` still adds on top. Moving the frozen time moves the simulator's clock the
same way. Prefer `sim.clock.advance()`: it is what the recordings were checked with.

## Can I run the tests in parallel with pytest-xdist?

Yes. Each worker is a separate process with its own simulators; nothing is shared between processes.

## Can I make a call fail?

`sim.fail_next(operation="*", code="RequestThrottled", ..., times=1)` makes the next matching calls fail with the
code you give, before they reach a queue. See [recipes](recipes.md#throttling-and-other-failures-your-code-must-handle).

## Why is my message delivered exactly once and in order? Real SQS does not promise that.

On purpose: tests should not be random by default. `Simulator(faults=Faults(seed=..., duplicate=..., shuffle=True,
short_receive=True))` turns on duplicates, reordering and short receives for standard queues; see
[recipes](recipes.md#a-consumer-that-survives-duplicates).

## Are queue policies enforced?

No. `Policy` is stored and returned in the form SQS writes it, but no call is refused by it. See [limits](limits.md).

## Two tests use the same queue name. Do they collide?

Not when each test has its own `Simulator()` (the `sqs_simulator` fixture does). Within one simulator, a deleted
name cannot be created again for 60 seconds of the clock, as on SQS; `sim.reset()` or `sim.clock.advance(60)`
clears it.

## What account id and URLs does it use?

Account `123456789012`; URLs `https://sqs.<region>.amazonaws.com/123456789012/<name>` in the region of the client.

## I found a difference from real SQS. What is the most useful report?

A scenario: the calls, in the JSON form of `tests/fixtures/scenarios` (see [how it works](how-it-works.md)), with
what real SQS returned. A scenario can be recorded with `tests/simlab.py`; see [CONTRIBUTING](../CONTRIBUTING.md).
