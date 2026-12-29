namespace Spindle.Tests.Engine

open System
open System.Text
open Xunit
open Spindle.Core.Domain
open Spindle.Core.Metadata
open Spindle.Core.Commands
open Spindle.Core.Events
open Spindle.Core.Codecs
open Spindle.Engine.WorkflowContext
open Spindle.Engine.WorkflowBuilder
open Spindle.Engine.StateMachine
open Spindle.Engine.Determinism
open Spindle.Engine.WorkflowInstance
open Spindle.Engine.Interceptors

module BuilderTests =

    [<Fact>]
    let ``Simple workflow returns constant result immediately`` () =
        let myWorkflow () = workflow {
            return 42
        }

        let ctx = ExecutionContext.Create(WorkflowId "wf-simple", RunId (Guid.NewGuid()), History.Empty(WorkflowId "wf-simple", RunId (Guid.NewGuid())))
        let step = (myWorkflow ()) ctx

        match step with
        | WorkflowStep.Done(v, _) -> Assert.Equal(42, v)
        | other -> Assert.Fail(sprintf "Expected Done, got %A" other)

    [<Fact>]
    let ``Workflow yields activity command when not yet in history`` () =
        let activityWorkflow () = workflow {
            let! res = Workflow.activity<string, string> "FetchCustomer" "cust-123" None
            return sprintf "Customer: %s" res
        }

        let wfId = WorkflowId "wf-act"
        let runId = RunId (Guid.NewGuid())
        let ctx = ExecutionContext.Create(wfId, runId, History.Empty(wfId, runId))
        let step = (activityWorkflow ()) ctx

        match step with
        | WorkflowStep.Yield(cmd, cont) ->
            match cmd with
            | WorkflowCommand.ScheduleActivity(actId, actType, inputBytes, _, _) ->
                Assert.Equal("FetchCustomer", actType)
                let input = Json.deserializeFromBytes<string>(inputBytes)
                Assert.Equal("cust-123", input)
            | other -> Assert.Fail(sprintf "Expected ScheduleActivity command, got %A" other)
        | other -> Assert.Fail(sprintf "Expected Yield step, got %A" other)

    [<Fact>]
    let ``Workflow resumes when activity completion is in context`` () =
        let activityWorkflow () = workflow {
            let! res = Workflow.activity<string, string> "FetchCustomer" "cust-123" None
            return sprintf "Customer: %s" res
        }

        let wfId = WorkflowId "wf-act-res"
        let runId = RunId (Guid.NewGuid())
        let actId = ActivityId "act-1"
        let resultPayload = Json.serializeToBytes "Alice Wonderland"
        let ts = Timestamp.FromUnixTimeMilliseconds 1000L

        let history =
            History.Empty(wfId, runId)
                .Append(WorkflowEvent.WorkflowExecutionStarted("CustomerFlow", [||], "main", None, None, HeaderMap.empty, 1), ts)
                .Append(WorkflowEvent.ActivityTaskScheduled(actId, "FetchCustomer", [||], ActivityOptions.Create("main", Duration.FromSeconds 10L), HeaderMap.empty), ts.AddMilliseconds 50L)
                .Append(WorkflowEvent.ActivityTaskCompleted(actId, resultPayload), ts.AddMilliseconds 150L)

        let ctx = ExecutionContext.Create(wfId, runId, history)
        let step = (activityWorkflow ()) ctx

        match step with
        | WorkflowStep.Done(finalStr, _) ->
            Assert.Equal("Customer: Alice Wonderland", finalStr)
        | other -> Assert.Fail(sprintf "Expected Done step upon replay, got %A" other)

    [<Fact>]
    let ``Workflow handles durable sleep timer yields`` () =
        let timerWorkflow () = workflow {
            do! Workflow.sleep (Duration.FromSeconds 5L)
            return "Awake"
        }

        let wfId = WorkflowId "wf-timer"
        let runId = RunId (Guid.NewGuid())
        let ctx = ExecutionContext.Create(wfId, runId, History.Empty(wfId, runId))
        let step = (timerWorkflow ()) ctx

        match step with
        | WorkflowStep.Yield(WorkflowCommand.StartTimer(tId, dur, _), _) ->
            Assert.Equal(5.0, dur.TotalSeconds)
        | other -> Assert.Fail(sprintf "Expected StartTimer yield, got %A" other)

    [<Fact>]
    let ``Workflow generates deterministic GUIDs across runs`` () =
        let guidWorkflow () = workflow {
            let! g1 = Workflow.newGuid
            let! g2 = Workflow.newGuid
            return g1, g2
        }

        let runId = RunId (Guid.Parse("11111111-2222-3333-4444-555555555555"))
        let ctx1 = ExecutionContext.Create(WorkflowId "g-wf", runId, History.Empty(WorkflowId "g-wf", runId))
        let ctx2 = ExecutionContext.Create(WorkflowId "g-wf", runId, History.Empty(WorkflowId "g-wf", runId))

        let step1 = (guidWorkflow ()) ctx1
        let step2 = (guidWorkflow ()) ctx2

        match step1, step2 with
        | WorkflowStep.Done((g1a, g2a), _), WorkflowStep.Done((g1b, g2b), _) ->
            Assert.Equal(g1a, g1b)
            Assert.Equal(g2a, g2b)
            Assert.NotEqual(g1a, g2a)
        | _ -> Assert.Fail("Expected Done steps")

module DeterminismTests =

    [<Fact>]
    let ``Validator approves identical activity scheduling`` () =
        let wfId = WorkflowId "wf-det-1"
        let runId = RunId (Guid.NewGuid())
        let actId = ActivityId "act-1"
        let cmd = WorkflowCommand.ScheduleActivity(actId, "ProcessPayment", [||], ActivityOptions.Create("main", Duration.FromSeconds 10L), HeaderMap.empty)
        let evt = WorkflowEvent.ActivityTaskScheduled(actId, "ProcessPayment", [||], ActivityOptions.Create("main", Duration.FromSeconds 10L), HeaderMap.empty)

        let res = Validator.validateStep wfId runId 1 cmd evt
        Assert.True(res |> Result.isOk)

    [<Fact>]
    let ``Validator flags modified activity type divergence`` () =
        let wfId = WorkflowId "wf-det-2"
        let runId = RunId (Guid.NewGuid())
        let actId = ActivityId "act-1"
        let cmd = WorkflowCommand.ScheduleActivity(actId, "ProcessPaymentV2", [||], ActivityOptions.Create("main", Duration.FromSeconds 10L), HeaderMap.empty)
        let evt = WorkflowEvent.ActivityTaskScheduled(actId, "ProcessPayment", [||], ActivityOptions.Create("main", Duration.FromSeconds 10L), HeaderMap.empty)

        let res = Validator.validateStep wfId runId 1 cmd evt
        match res with
        | Error report ->
            Assert.Contains("ActivityType mismatch", report.Details)
            Assert.Equal(1, report.StepIndex)
        | Ok () -> Assert.Fail("Validator should flag divergent activity type")

    [<Fact>]
    let ``Replay validator compares semantic fields without echoing payloads`` () =
        let wfId = WorkflowId "synthetic-replay"
        let runId = RunId (Guid.Parse("11111111-2222-3333-4444-555555555555"))
        let activity = ActivityId "sample-activity"
        let timer = TimerId "sample-timer"
        let options = ActivityOptions.Create("offline", Duration.FromSeconds 5L)
        let headers = HeaderMap.ofSeq [ "example", "fixture-private-value" ]
        let activityCommand = WorkflowCommand.ScheduleActivity(activity, "Sample", [| 1uy; 2uy |], options, headers)
        let timerCommand = WorkflowCommand.StartTimer(timer, Duration.FromSeconds 5L, Timestamp 100L)
        let failure = FailureInfo.Create("Example", "sample failure")
        let mismatches = [
            activityCommand, WorkflowEvent.ActivityTaskScheduled(activity, "Sample", [| 1uy; 3uy |], options, headers), "ActivityInput"
            activityCommand, WorkflowEvent.ActivityTaskScheduled(activity, "Sample", [| 1uy; 2uy |], { options with StartToCloseTimeout = Duration.FromSeconds 6L }, headers), "ActivityOptions"
            activityCommand, WorkflowEvent.ActivityTaskScheduled(activity, "Sample", [| 1uy; 2uy |], options, HeaderMap.empty), "ActivityHeaders"
            timerCommand, WorkflowEvent.TimerStarted(timer, Duration.FromSeconds 6L, Timestamp 100L), "TimerDuration"
            timerCommand, WorkflowEvent.TimerStarted(timer, Duration.FromSeconds 5L, Timestamp 101L), "TimerFireAt"
            WorkflowCommand.CompleteWorkflow [| 42uy |], WorkflowEvent.WorkflowExecutionCompleted [| 43uy |], "WorkflowResult"
            WorkflowCommand.FailWorkflow failure, WorkflowEvent.WorkflowExecutionFailed { failure with NonRetryable = true }, "WorkflowFailure"
            WorkflowCommand.CancelWorkflow "example", WorkflowEvent.WorkflowExecutionCancelled "other", "CancelReason"
        ]
        let matches = [
            activityCommand, WorkflowEvent.ActivityTaskScheduled(activity, "Sample", [| 1uy; 2uy |], options, headers)
            timerCommand, WorkflowEvent.TimerStarted(timer, Duration.FromSeconds 5L, Timestamp 100L)
            WorkflowCommand.CompleteWorkflow [| 42uy |], WorkflowEvent.WorkflowExecutionCompleted [| 42uy |]
            WorkflowCommand.FailWorkflow failure, WorkflowEvent.WorkflowExecutionFailed failure
            WorkflowCommand.CancelWorkflow "example", WorkflowEvent.WorkflowExecutionCancelled "example"
        ]
        for command, event in matches do
            Assert.True(Validator.validateStep wfId runId 9 command event |> Result.isOk)
        let mutable rejected = 0
        for command, event, field in mismatches do
            match Validator.validateStep wfId runId 9 command event with
            | Error report ->
                Assert.Equal(9, report.StepIndex)
                Assert.Contains(field, report.Details)
                Assert.DoesNotContain("fixture-private-value", report.ToString())
                rejected <- rejected + 1
            | Ok () -> ()
        Assert.Equal(mismatches.Length, rejected)

    [<Fact>]
    let ``Offline transcript reports first divergent row and missing observations`` () =
        let wfId = WorkflowId "projected-synthetic"
        let runId = RunId (Guid.Parse("11111111-2222-3333-4444-555555555555"))
        let timer = TimerId "example-timer"
        let first = WorkflowCommand.StartTimer(timer, Duration.FromSeconds 5L, Timestamp 100L)
        let second = WorkflowCommand.CancelTimer timer
        let third = WorkflowCommand.CompleteWorkflow [| 7uy |]
        let record n event = JournalRecord.Create(SequenceNumber n, Timestamp n, event, 0u)
        let r1 = record 1L (WorkflowEvent.TimerStarted(timer, Duration.FromSeconds 5L, Timestamp 100L))
        let r2 = record 5L (WorkflowEvent.TimerCancelled timer)
        let r3 = record 10L (WorkflowEvent.WorkflowExecutionCompleted [| 7uy |])
        let commands = [first; second; third]
        let records = [r1; r2; r3]
        let validate = Validator.validateTranscript wfId runId
        Assert.Equal(Ok 3, validate commands records)
        Assert.Equal(Ok 0, validate [] [])
        let expectError (step: int) (details: string) (result: Result<int, DivergenceReport>) =
            match result with
            | Error report ->
                Assert.Equal(step, report.StepIndex)
                Assert.Contains(details, report.Details)
            | Ok count -> Assert.Fail(sprintf "Expected divergence, got %d matching comparisons" count)
        expectError 3 "WorkflowResult" (validate commands [r1; r2; { r3 with Event = WorkflowEvent.WorkflowExecutionCompleted [| 8uy |] }])
        expectError 2 "sequence" (validate commands [r1; { r2 with SequenceNumber = SequenceNumber 1L }; r3])
        expectError 1 "sequence" (validate commands [{ r1 with SequenceNumber = SequenceNumber.Zero }; r2; r3])
        expectError 2 "no recorded event" (validate commands [r1])
        expectError 2 "no corresponding command" (validate [first] records)
        expectError 1 "variant" (validate [third] [r1])
        // A long comparison-only transcript, with literal per-row positions.
        // Sequence gaps are valid because this is an explicit projection.
        let count = 4096
        let manyCommands = List.init count (fun i -> WorkflowCommand.CancelTimer(TimerId (string i)))
        let manyRecords = List.init count (fun i -> record (int64 (i * 3 + 1)) (WorkflowEvent.TimerCancelled(TimerId (string i))))
        Assert.Equal(Ok count, validate manyCommands manyRecords)
        let altered = manyRecords |> List.mapi (fun i row -> if i = 2047 then { row with Event = WorkflowEvent.TimerCancelled(TimerId "other") } else row)
        expectError 2048 "TimerId" (validate manyCommands altered)

module StateMachineTests =

    [<Fact>]
    let ``State machine tracks pending activities and completions`` () =
        let wfId = WorkflowId "wf-sm"
        let runId = RunId (Guid.NewGuid())
        let initial = WorkflowInstanceSnapshot.Create(wfId, runId, "OrderWorkflow", Timestamp.Zero)

        let ts1 = Timestamp.FromUnixTimeMilliseconds 1000L
        let r1 = JournalRecord.Create(SequenceNumber 1L, ts1, WorkflowEvent.WorkflowExecutionStarted("OrderWorkflow", [||], "main", None, None, HeaderMap.empty, 1), 0u)
        let s1 = transition initial r1
        Assert.Equal(ExecutionStatus.Running, s1.Status)

        let actId = ActivityId "act-auth"
        let r2 = JournalRecord.Create(SequenceNumber 2L, ts1.AddMilliseconds 50L, WorkflowEvent.ActivityTaskScheduled(actId, "Authorize", [||], ActivityOptions.Create("main", Duration.FromSeconds 5L), HeaderMap.empty), r1.RecordHash)
        let s2 = transition s1 r2
        Assert.True(s2.PendingActivities.ContainsKey actId.Value)

        let r3 = JournalRecord.Create(SequenceNumber 3L, ts1.AddMilliseconds 150L, WorkflowEvent.ActivityTaskCompleted(actId, [| 42uy |]), r2.RecordHash)
        let s3 = transition s2 r3
        Assert.False(s3.PendingActivities.ContainsKey actId.Value)
        Assert.Equal(3, s3.HistoryLength)

module ActorInstanceTests =

    [<Fact>]
    let ``WorkflowInstance executes end to end with actor mailbox`` () =
        let twoStepWorkflow () = workflow {
            let! res1 = Workflow.activity<int, int> "DoubleNumber" 21 None
            do! Workflow.sleep (Duration.FromSeconds 1L)
            return sprintf "Final: %d" (res1 * 2)
        }

        let wfId = WorkflowId "wf-actor-test"
        let runId = RunId (Guid.NewGuid())
        let mutable currentTicks = 100000000L
        let clock () = Timestamp currentTicks

        let instance = WorkflowInstance(wfId, runId, twoStepWorkflow, History.Empty(wfId, runId), clock)

        // Step 1: Initial step should schedule DoubleNumber
        let cmd1 = instance.Step() |> Async.RunSynchronously
        Assert.Single(cmd1) |> ignore
        match cmd1.[0] with
        | WorkflowCommand.ScheduleActivity(actId, actType, inputBytes, _, _) ->
            Assert.Equal("DoubleNumber", actType)
            let input = Json.deserializeFromBytes<int>(inputBytes)
            Assert.Equal(21, input)

            // Step 2: Resolve DoubleNumber with result 42
            currentTicks <- currentTicks + 1000000L
            let resBytes = Json.serializeToBytes 42
            let cmd2 = instance.ResolveActivity(actId, resBytes) |> Async.RunSynchronously
            Assert.Single(cmd2) |> ignore

            // Step 3: Now it yields StartTimer
            match cmd2.[0] with
            | WorkflowCommand.StartTimer(tId, dur, _) ->
                Assert.Equal(1.0, dur.TotalSeconds)

                // Step 4: Fire the timer
                currentTicks <- currentTicks + 10000000L
                let cmd3 = instance.FireTimer(tId) |> Async.RunSynchronously
                Assert.Single(cmd3) |> ignore

                // Step 5: Workflow completes!
                match cmd3.[0] with
                | WorkflowCommand.CompleteWorkflow resultBytes ->
                    let finalOutput = Json.deserializeFromBytes<string>(resultBytes)
                    Assert.Equal("Final: 84", finalOutput)
                | other -> Assert.Fail(sprintf "Expected CompleteWorkflow, got %A" other)

            | other -> Assert.Fail(sprintf "Expected StartTimer, got %A" other)
        | other -> Assert.Fail(sprintf "Expected ScheduleActivity, got %A" other)
