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
