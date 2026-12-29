# Offline synthetic transcript comparator

The standalone F# project is a comparison-only diagnostic. It does not use the
server, workflow executor, state store, network, production histories, or
credentials. There is no file argument: the program accepts one small JSON
fixture on standard input.

```sh
dotnet run --project src/Spindle.ReplayCheck -c Release < docs/replay-check-example.json
make replay-check-test
```

The example prints `MATCHED 6` and exits zero. A semantic mismatch prints
`DIVERGENCE row=2 field=TimerDuration` (for example) and exits 3. Invalid input
prints only `INVALID_FIXTURE` to standard error and exits 2. Rows are one-based.
The diagnostic never echoes the supplied document.

## Version 1

The exact top-level keys are `version: 1`, `commands`, and `records`. Each array
has at most 4,096 objects. The total input is at most 512 KiB. A record
has the same fields as a command, plus a positive integer `sequence`.
Gaps in projected journal positions are valid; positions must strictly increase.
The order of records is preserved, not sorted. Duplicate, missing, unknown,
or mistyped properties are rejected rather than coerced.

| kind | Additional fields |
| --- | --- |
| activity | input (integer 0–255), timeoutTicks (0–10^12), header (boolean) |
| timer | durationTicks and fireAtTicks (0–10^12 each) |
| timerCancel | none |
| complete | result (integer 0–255) |
| failed | nonRetryable (boolean) |
| cancelled | alternate (boolean) |

IDs, activity type, queue, failure message and optional header are fixed
synthetic constants internal to the comparator. The format is intentionally
not an import format for production journal records. It does not verify
hash chains, reconstruct a workflow, schedule actions, establish end-to-end
replay determinism, or claim that the records are an actual history.

## Detached source capsule

```sh
python3 tools/package_replay_check.py --output /tmp/spindle-replay-check.tar.gz
make replay-check-source-test
```

The capsule includes the explicit source project closure, documentation, and
process tests; no compiled output, credentials, stored histories, or deployment
configuration. Its normalized archive metadata and SHA-256 manifest are
reproducible after relocation. Acceptance rebuilds the actual F# entrypoint in a
fresh directory, reruns process checks, and compares the example output. The
pinned project dependency is restored normally; this is source reproducibility,
not a claim of offline dependency restore or bit-identical native binaries.
