# Offline replay diagnostics

The native F# `Determinism.Validator.validateStep` compares a supplied
command with its corresponding recorded event. This library function does
not execute activities or validate a complete live workflow.

Supported command/event comparisons include the identifier and type,
activity input bytes, task options and headers; timer identifier, requested
duration and absolute fire time; terminal result bytes, error type/message
and retryability, or cancellation reason. Stack traces are intentionally
diagnostic only, not part of failure semantics. The existing cancellation
of a timer checks its identifier.

Payload bytes and header values are compared structurally, but never
included in the changed-field diagnostics. Unsupported variant pairings are
rejected with variant names only. A successful local comparison is not
evidence that an external effect happened, that arbitrary code is safe to
replay, or that real-world workflows obey their business rules.

The engine unit tests use fictional in-memory records and verify matching
records plus independently modified fields.

## Ordered transcript comparison

`Validator.validateTranscript workflowId runId commands records` accepts
a caller-supplied projection of command-bearing journal events. It returns
the number of matching rows or the first divergence (one-based row index,
variant names and field-level reason). Journal positions must be positive
and strictly increasing; gaps are allowed because the supplied projection
may omit unrelated lifecycle events. A missing or extra record is an error.
This does not silently filter events, verify journal hashes, or infer
whether multiple matching commands constitute a valid live workflow.

The synthetic native suite checks a 4,096-row projection, deliberate
middle divergence, missing/extra observations, duplicate positions,
invalid initial position and unsupported variant pairs.
