namespace Spindle.Tests.Timers

open System
open Xunit
open Spindle.Core.Domain
open Spindle.Timers.TimingWheelTypes
open Spindle.Timers

module WheelBasicTests =

    [<Fact>]
    let ``Single timer fires at exact expiration tick`` () =
        let wheel = HierarchicalWheel(0L)
        let mutable fired = false
        let entry = TimerEntry.Create(
            TimerId "t-1",
            WorkflowId "wf-1",
            RunId (Guid.NewGuid()),
            0L,
            5L,
            fun () -> fired <- true
        )

        wheel.Schedule(entry) |> ignore
        Assert.Equal(1, wheel.ActiveCount)

        // Advance 5 ticks: slots 0, 1, 2, 3, 4
        for _ = 1 to 5 do
            let expired = wheel.Tick()
            Assert.Empty(expired)

        Assert.False(fired)

        // 6th call to Tick: processes slot 5!
        let expired5 = wheel.Tick()
        Assert.Single(expired5) |> ignore
        Assert.Equal("t-1", expired5.[0].TimerId.Value)

    [<Fact>]
    let ``Multiple timers in same slot fire together`` () =
        let wheel = HierarchicalWheel(10L)
        let mutable count = 0
        let cb () = count <- count + 1

        for i = 1 to 5 do
            let entry = TimerEntry.Create(TimerId (sprintf "t-%d" i), WorkflowId "wf", RunId (Guid.NewGuid()), 10L, 15L, cb)
            wheel.Schedule(entry) |> ignore

        let expired = wheel.AdvanceTo(15L)
        Assert.Equal(5, expired.Length)
        for e in expired do e.Callback()
        Assert.Equal(5, count)

module CascadeTests =

    [<Fact>]
    let ``Timer scheduled in Level 1 cascades to Level 0 and fires on exact tick`` () =
        let wheel = HierarchicalWheel(0L)
        let targetTick = 300L // Exceeds Level 0 (256 slots), places into Level 1
        let mutable fired = false
        let entry = TimerEntry.Create(
            TimerId "t-cascade",
            WorkflowId "wf-casc",
            RunId (Guid.NewGuid()),
            0L,
            targetTick,
            fun () -> fired <- true
        )

        wheel.Schedule(entry) |> ignore
        let metrics = wheel.GetMetrics()
        Assert.Equal(1, metrics.Level1Count)
        Assert.Equal(0, metrics.Level0Count)

        // Advance to 299: should cascade at 256, but not fire until 300
        let expBefore = wheel.AdvanceTo(299L)
        Assert.Empty(expBefore)

        let exp300 = wheel.Tick()
        Assert.Single(exp300) |> ignore
        Assert.Equal("t-cascade", exp300.[0].TimerId.Value)

module CancellationTests =

    [<Fact>]
    let ``Cancelled timer does not fire upon expiration`` () =
        let wheel = HierarchicalWheel(0L)
        let mutable fired = false
        let entry = TimerEntry.Create(
            TimerId "t-cancel",
            WorkflowId "wf",
            RunId (Guid.NewGuid()),
            0L,
            10L,
            fun () -> fired <- true
        )

        let token = wheel.Schedule(entry)
        let cancelledFirst = token.Cancel()
        let cancelledSecond = token.Cancel()

        Assert.True(cancelledFirst)
        Assert.False(cancelledSecond)

        let expired = wheel.AdvanceTo(10L)
        Assert.Empty(expired)
        Assert.False(fired)

module DurableTimerQueueTests =

    [<Fact>]
    let ``DurableTimerQueue schedules, advances, and fires callbacks`` () =
        let startTs = Timestamp.FromUnixTimeMilliseconds 1000L
        let clock = VirtualClock(startTs)
        let queue = DurableTimerQueue(clock, 10L) // 10ms per tick

        let mutable callbackFired = false
        let token = queue.Schedule(
            TimerId "t-q",
            WorkflowId "wf-q",
            RunId (Guid.NewGuid()),
            Duration.FromMilliseconds 500L,
            fun () -> callbackFired <- true
        )

        Assert.Equal(1, queue.ActiveCount)

        // Advance 200ms: should not fire
        queue.Advance(200L) |> ignore
        Assert.False(callbackFired)

        // Advance another 350ms: total 550ms, deadline elapsed!
        queue.Advance(350L) |> ignore
        Assert.True(callbackFired)
        Assert.Equal(0, queue.ActiveCount)

    [<Fact>]
    let ``DurableTimerQueue handles high volume of staggered timers`` () =
        let clock = VirtualClock.CreateSystemUtc()
        let queue = DurableTimerQueue(clock, 10L)
        let count = 500
        let mutable firedCounter = 0
        let syncLock = Object()

        for i = 1 to count do
            let durMs = int64 (i * 10)
            queue.Schedule(
                TimerId (sprintf "bulk-%d" i),
                WorkflowId "wf-bulk",
                RunId (Guid.NewGuid()),
                Duration.FromMilliseconds durMs,
                fun () -> lock syncLock (fun () -> firedCounter <- firedCounter + 1)
            ) |> ignore

        Assert.Equal(count, queue.ActiveCount)

        // Advance time through all deadlines
        queue.Advance(int64 (count * 10 + 50)) |> ignore
        Assert.Equal(count, firedCounter)
        Assert.Equal(0, queue.ActiveCount)


module VirtualClockBoundaryTests =

    [<Fact>]
    let ``VirtualClock rejects negative elapsed time without changing its state`` () =
        let clock = VirtualClock(Timestamp 100000000L)
        let initial = clock.Now
        Assert.Throws<ArgumentException>(fun () -> clock.AdvanceMilliseconds(-1L) |> ignore) |> ignore
        Assert.Equal(initial, clock.Now)
        Assert.Throws<ArgumentException>(fun () -> clock.AdvanceSeconds(-1L) |> ignore) |> ignore
        Assert.Equal(initial, clock.Now)
        Assert.Equal(initial, clock.AdvanceMilliseconds(0L))
        Assert.Equal(initial, clock.AdvanceSeconds(0L))

    [<Fact>]
    let ``VirtualClock rejects overflow in conversion and addition atomically`` () =
        let clock = VirtualClock(Timestamp 0L)
        Assert.Throws<OverflowException>(fun () -> clock.AdvanceMilliseconds(Int64.MaxValue) |> ignore) |> ignore
        Assert.Equal(Timestamp 0L, clock.Now)
        Assert.Throws<OverflowException>(fun () -> clock.AdvanceSeconds(Int64.MaxValue) |> ignore) |> ignore
        Assert.Equal(Timestamp 0L, clock.Now)
        let millis = VirtualClock(Timestamp (Int64.MaxValue - 10000L))
        Assert.Equal(Timestamp Int64.MaxValue, millis.AdvanceMilliseconds(1L))
        Assert.Throws<OverflowException>(fun () -> millis.AdvanceMilliseconds(1L) |> ignore) |> ignore
        Assert.Equal(Timestamp Int64.MaxValue, millis.Now)
        let seconds = VirtualClock(Timestamp (Int64.MaxValue - 10000000L))
        Assert.Equal(Timestamp Int64.MaxValue, seconds.AdvanceSeconds(1L))
        Assert.Throws<OverflowException>(fun () -> seconds.AdvanceSeconds(1L) |> ignore) |> ignore
        Assert.Equal(Timestamp Int64.MaxValue, seconds.Now)

type AdvanceGapTests(output: Xunit.Abstractions.ITestOutputHelper) =

    [<Fact>]
    member _.``Empty tail advancement matches literal ticks and measures work`` () =
        let makeWheel start (deadlines: (int64 * bool) list) =
            let wheel = HierarchicalWheel(start)
            for (i, (deadline, cancelled)) in List.indexed deadlines do
                let entry = TimerEntry.Create(TimerId (sprintf "timer-%d" i), WorkflowId "wf", RunId Guid.Empty,
                                              start, deadline, fun () -> ())
                let token = wheel.Schedule(entry)
                if cancelled then token.Cancel() |> ignore
            wheel

        let literalAdvance (wheel: HierarchicalWheel) (start: int64) (target: int64) =
            let expired = ResizeArray<TimerEntry>()
            for _ in start .. target do
                expired.AddRange(wheel.Tick())
            List.ofSeq expired

        let sample start target deadlines literal =
            let wheel = makeWheel start deadlines
            let beforeBytes = GC.GetAllocatedBytesForCurrentThread()
            let beforeTime = System.Diagnostics.Stopwatch.GetTimestamp()
            let expired = if literal then literalAdvance wheel start target else wheel.AdvanceTo(target)
            let ticks = System.Diagnostics.Stopwatch.GetTimestamp() - beforeTime
            let bytes = GC.GetAllocatedBytesForCurrentThread() - beforeBytes
            let receipt = expired |> List.map (fun e -> e.TimerId.Value, e.ExpirationTicks)
            let expected =
                deadlines |> List.indexed |> List.filter (fun (_, (deadline, cancelled)) -> deadline <= target && not cancelled)
                |> List.sortBy (fun (_, (deadline, _)) -> deadline)
                |> List.map (fun (i, (deadline, _)) -> sprintf "timer-%d" i, deadline)
            Assert.True((receipt = expected), "Expired entries must match the stable literal deadline order")
            Assert.Equal(target + 1L, wheel.CurrentTick)
            let remain = deadlines |> List.filter (fun (deadline, _) -> deadline > target) |> List.length
            Assert.Equal(remain, wheel.ActiveCount)
            (ticks, bytes)

        let median (items: int64 array) = let sorted = Array.sort items in sorted.[sorted.Length / 2]
        let measure label start target deadlines =
            sample start target deadlines true |> ignore
            sample start target deadlines false |> ignore
            let oldTimes, newTimes = ResizeArray<int64>(), ResizeArray<int64>()
            let oldBytes, newBytes = ResizeArray<int64>(), ResizeArray<int64>()
            let collect literal =
                let t, b = sample start target deadlines literal
                if literal then
                    oldTimes.Add(t)
                    oldBytes.Add(b)
                else
                    newTimes.Add(t)
                    newBytes.Add(b)
            for i in 0 .. 6 do
                if i % 2 = 0 then
                    collect true
                    collect false
                else
                    collect false
                    collect true
            let ns t = float t * 1e9 / float System.Diagnostics.Stopwatch.Frequency
            output.WriteLine(sprintf "advance-gap %s literal_ns=%.0f advance_ns=%.0f literal_bytes=%d advance_bytes=%d"
                label (ns (median (oldTimes.ToArray()))) (ns (median (newTimes.ToArray())))
                (median (oldBytes.ToArray())) (median (newBytes.ToArray())))

        measure "empty" 10L 100009L []
        measure "sparse-tail" 0L 200000L [(5L, false); (256L, false); (257L, true); (16384L, false)]
        measure "dense" 0L 511L [for i in 1L .. 511L -> (i, false)]
        measure "short" 0L 12L [(8L, false); (12L, false)]
        measure "retained" 0L 511L [(5L, false); (1024L, false)]
