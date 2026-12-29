module Spindle.ReplayCheck

open System
open System.IO
open System.Text.Json
open Spindle.Core.Domain
open Spindle.Core.Commands
open Spindle.Core.Events
open Spindle.Core.Metadata
open Spindle.Engine.Determinism

// Deliberately separate from the execution CLI. This program compares only
// explicitly constructed synthetic fixtures and never starts a workflow.
let private maxBytes = 512 * 1024
let private maxRows = 4096

type private Sample =
    | Activity of input: byte * timeoutTicks: int64 * header: bool
    | Timer of durationTicks: int64 * fireAtTicks: int64
    | TimerCancel
    | Complete of result: byte
    | Failed of nonRetryable: bool
    | Cancelled of alternate: bool

let private require condition =
    if not condition then raise (FormatException())

let private property (element: JsonElement) (name: string) =
    let mutable value = Unchecked.defaultof<JsonElement>
    require (element.ValueKind = JsonValueKind.Object && element.TryGetProperty(name, &value))
    value

let private schema (element: JsonElement) (names: string list) =
    require (element.ValueKind = JsonValueKind.Object)
    let actual = element.EnumerateObject() |> Seq.map (fun p -> p.Name) |> Seq.toList
    require (actual.Length = names.Length && Set.ofList actual = Set.ofList names)

let private integer element name minimum maximum =
    let value = property element name
    let mutable n = 0L
    require (value.ValueKind = JsonValueKind.Number && value.TryGetInt64(&n))
    require (n >= minimum && n <= maximum)
    n

let private flag element name =
    match (property element name).ValueKind with
    | JsonValueKind.True -> true
    | JsonValueKind.False -> false
    | _ -> raise (FormatException())

let private parseRow (isRecord: bool) (element: JsonElement) =
    let kind = property element "kind"
    require (kind.ValueKind = JsonValueKind.String)
    let fields names =
        schema element (["kind"] @ (if isRecord then ["sequence"] else []) @ names)
    let ticks name = integer element name 0L 1000000000000L
    let octet name = integer element name 0L 255L |> byte
    let sample =
        match kind.GetString() with
        | "activity" ->
            fields ["input"; "timeoutTicks"; "header"]
            Activity (octet "input", ticks "timeoutTicks", flag element "header")
        | "timer" ->
            fields ["durationTicks"; "fireAtTicks"]
            Timer (ticks "durationTicks", ticks "fireAtTicks")
        | "timerCancel" ->
            fields []
            TimerCancel
        | "complete" ->
            fields ["result"]
            Complete (octet "result")
        | "failed" ->
            fields ["nonRetryable"]
            Failed (flag element "nonRetryable")
        | "cancelled" ->
            fields ["alternate"]
            Cancelled (flag element "alternate")
        | _ -> raise (FormatException())
    let sequence = if isRecord then integer element "sequence" 1L Int64.MaxValue else 0L
    sequence, sample

let private rows root name isRecord =
    let value = property root name
    require (value.ValueKind = JsonValueKind.Array)
    require (value.GetArrayLength() <= maxRows)
    value.EnumerateArray() |> Seq.map (parseRow isRecord) |> Seq.toList

let private activityId = ActivityId "fixture-activity"
let private timerId = TimerId "fixture-timer"
let private activityOptions ticks = ActivityOptions.Create("fixture", Duration ticks)
let private headers present =
    if present then HeaderMap.ofSeq ["fixture", "present"] else HeaderMap.empty
let private failure nonRetryable =
    { ErrorType = "Fixture"; Message = "synthetic"; StackTrace = None; NonRetryable = nonRetryable }
let private reason alternate = if alternate then "fixture-alternate" else "fixture-default"

let private command sample =
    match sample with
    | Activity (input, timeout, header) ->
        WorkflowCommand.ScheduleActivity(activityId, "Fixture", [|input|], activityOptions timeout, headers header)
    | Timer (duration, fireAt) -> WorkflowCommand.StartTimer(timerId, Duration duration, Timestamp fireAt)
    | TimerCancel -> WorkflowCommand.CancelTimer timerId
    | Complete result -> WorkflowCommand.CompleteWorkflow [|result|]
    | Failed nonRetryable -> WorkflowCommand.FailWorkflow (failure nonRetryable)
    | Cancelled alternate -> WorkflowCommand.CancelWorkflow (reason alternate)

let private record (sequence, sample) =
    let event =
        match sample with
        | Activity (input, timeout, header) ->
            WorkflowEvent.ActivityTaskScheduled(activityId, "Fixture", [|input|], activityOptions timeout, headers header)
        | Timer (duration, fireAt) -> WorkflowEvent.TimerStarted(timerId, Duration duration, Timestamp fireAt)
        | TimerCancel -> WorkflowEvent.TimerCancelled timerId
        | Complete result -> WorkflowEvent.WorkflowExecutionCompleted [|result|]
        | Failed nonRetryable -> WorkflowEvent.WorkflowExecutionFailed (failure nonRetryable)
        | Cancelled alternate -> WorkflowEvent.WorkflowExecutionCancelled (reason alternate)
    JournalRecord.Create(SequenceNumber sequence, Timestamp.Zero, event, 0u)

// Fixed vocabulary; never print a parser exception, raw fixture string,
// or the validator's general-purpose diagnostic (which may contain IDs).
let private field (details: string) =
    match details with
    | "ActivityInput mismatch" -> "ActivityInput"
    | "ActivityOptions mismatch" -> "ActivityOptions"
    | "ActivityHeaders mismatch" -> "ActivityHeaders"
    | "TimerDuration mismatch" -> "TimerDuration"
    | "TimerFireAt mismatch" -> "TimerFireAt"
    | "WorkflowResult mismatch" -> "WorkflowResult"
    | "WorkflowFailure mismatch" -> "WorkflowFailure"
    | "CancelReason mismatch" -> "CancelReason"
    | "Command has no recorded event" -> "MissingRecord"
    | "Recorded event has no corresponding command" -> "MissingCommand"
    | "Journal sequence does not strictly increase" -> "Sequence"
    | _ -> "Variant"

let private readFixture () =
    use input = Console.OpenStandardInput()
    let buffer = Array.zeroCreate<byte> (maxBytes + 1)
    let mutable count = 0
    let mutable doneReading = false
    while not doneReading && count <= maxBytes do
        let n = input.Read(buffer, count, buffer.Length - count)
        if n = 0 then doneReading <- true
        else count <- count + n
    require (count <= maxBytes)
    JsonDocument.Parse(ReadOnlyMemory<byte>(buffer, 0, count), JsonDocumentOptions(MaxDepth = 12))

[<EntryPoint>]
let main argv =
    let invalid () =
        Console.Error.WriteLine("INVALID_FIXTURE")
        2
    if argv.Length <> 0 then invalid ()
    else
        try
            use document = readFixture ()
            let root = document.RootElement
            schema root ["version"; "commands"; "records"]
            require (integer root "version" 1L 1L = 1L)
            let commands = rows root "commands" false |> List.map (snd >> command)
            let records = rows root "records" true |> List.map record
            match Validator.validateTranscript (WorkflowId "synthetic") (RunId Guid.Empty) commands records with
            | Ok count ->
                printfn "MATCHED %d" count
                0
            | Error report ->
                printfn "DIVERGENCE row=%d field=%s" report.StepIndex (field report.Details)
                3
        with
        | :? FormatException
        | :? JsonException
        | :? IOException -> invalid ()
