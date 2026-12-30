namespace Spindle.Timers

open System
open Spindle.Core.Domain

/// Monotonic virtual clock abstraction supporting deterministic discrete-event simulation.
type VirtualClock(initialTimestamp: Timestamp) =

    let mutable currentTicks = initialTimestamp.Ticks
    let syncRoot = Object()

    member _.Now : Timestamp =
        lock syncRoot (fun () -> Timestamp currentTicks)

    member private _.Advance(elapsed: int64, ticksPerUnit: int64, name: string) : Timestamp =
        lock syncRoot (fun () ->
            // Reject invalid elapsed time before either arithmetic operation
            // or mutation. The lock makes each failed advance atomic.
            if elapsed < 0L then invalidArg name "Virtual elapsed time cannot be negative"
            if elapsed > Int64.MaxValue / ticksPerUnit then
                raise (OverflowException("Virtual elapsed time exceeds the tick range"))
            let delta = elapsed * ticksPerUnit
            if currentTicks > Int64.MaxValue - delta then
                raise (OverflowException("Virtual clock exceeds the timestamp range"))
            currentTicks <- currentTicks + delta
            Timestamp currentTicks
        )

    member this.AdvanceMilliseconds(ms: int64) : Timestamp =
        this.Advance(ms, 10000L, "ms")

    member this.AdvanceSeconds(sec: int64) : Timestamp =
        this.Advance(sec, 10000000L, "sec")

    member _.SetTime(target: Timestamp) =
        lock syncRoot (fun () ->
            if target.Ticks < currentTicks then
                invalidOp "Virtual clock cannot move backward in time"
            currentTicks <- target.Ticks
        )

    static member CreateSystemUtc() =
        VirtualClock(Timestamp.FromDateTimeOffset DateTimeOffset.UtcNow)
