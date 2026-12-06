# Control signals that cannot be honoured are absorbed and logged, not acted on

A middleware registered after `KafkaConcurrentProcessingMiddleware` runs inside the dispatched
`asyncio.Task`, and under `AckPolicy.MANUAL` FastStream builds no `AcknowledgementMiddleware`, so a
control signal raised there reaches nothing that could interpret it. `_absorb_control_signal`
absorbs the whole `IgnoredException` family rather than letting it end the task, which would pin
the traceback and the message body until the offset committed, surface as an unhandled error to
asyncio-aware reporters, and, for `StopApplication` as a `SystemExit` subclass, kill the
application with offsets in flight. `StopConsume` and `StopApplication` are absorbed
and log an ERROR naming the signal. Their requests require coordinating beyond the dispatched task.

A direct seek would rewind the partition while its other tasks could still process records.
The cancellation watermark alone would hold the partition until a rebalance. Explicit
`NackMessage` handling instead fences the affected assignment, pauses fetching, and retires
queued commits before retrying from the last committed offset. Dispatch checks assignment
identity again after waiting for capacity. Recovery abandons a seek when the assignment has
been revoked. Previously processed records can replay if their offsets were still uncommitted.
