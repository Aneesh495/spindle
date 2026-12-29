namespace Spindle.Engine

open System
open Spindle.Core.Domain
open Spindle.Core.Commands
open Spindle.Core.Events

/// Divergence diagnostics and determinism verification for workflow history replay.
module Determinism =

    /// Comprehensive diagnostic record explaining a replay divergence violation.
    type DivergenceReport = {
        WorkflowId: WorkflowId
        RunId: RunId
        StepIndex: int
        ExpectedEvent: string
        ActualCommand: string
        Details: string
    } with
        override this.ToString() =
            sprintf "[DIVERGENCE at Step %d] Workflow %s (Run %s): Expected history event '%s', but replaying workflow emitted command '%s'. Reason: %s"
                this.StepIndex
                this.WorkflowId.Value
                (this.RunId.ToString())
                this.ExpectedEvent
                this.ActualCommand
                this.Details

    /// Exception raised whenever history replay diverges from recorded journal commands.
    type NonDeterministicReplayException(report: DivergenceReport) =
        inherit Exception(report.ToString())
        member _.Report = report

    /// Replay validation engine comparing emitted commands against recorded journal events.
    module Validator =

        /// Validates that an emitted command corresponds causally to the recorded journal event.
        let validateStep
            (wfId: WorkflowId)
            (runId: RunId)
            (stepIndex: int)
            (command: WorkflowCommand)
            (recordedEvent: WorkflowEvent)
            : Result<unit, DivergenceReport> =

            let failWith details expected actual =
                Error {
                    WorkflowId = wfId
                    RunId = runId
                    StepIndex = stepIndex
                    ExpectedEvent = expected
                    ActualCommand = actual
                    Details = details
                }

            let commandName = WorkflowCommand.commandType command
            let (eventCase, _) = Microsoft.FSharp.Reflection.FSharpValue.GetUnionFields(recordedEvent, typeof<WorkflowEvent>)
            let mismatch field = failWith (field + " mismatch") eventCase.Name commandName

            match command, recordedEvent with
            | WorkflowCommand.ScheduleActivity(actId, actType, input, options, headers),
              WorkflowEvent.ActivityTaskScheduled(histActId, histActType, histInput, histOptions, histHeaders) ->
                if actId <> histActId then
                    failWith (sprintf "ActivityId mismatch: workflow generated '%s', history recorded '%s'" actId.Value histActId.Value)
                             (sprintf "ActivityTaskScheduled(%s)" histActId.Value)
                             (sprintf "ScheduleActivity(%s)" actId.Value)
                elif actType <> histActType then
                    failWith (sprintf "ActivityType mismatch for activity '%s': workflow invoked '%s', history recorded '%s'" actId.Value actType histActType)
                             (sprintf "ActivityTaskScheduled(%s, %s)" histActId.Value histActType)
                             (sprintf "ScheduleActivity(%s, %s)" actId.Value actType)
                elif input <> histInput then mismatch "ActivityInput"
                elif options <> histOptions then mismatch "ActivityOptions"
                elif headers <> histHeaders then mismatch "ActivityHeaders"
                else
                    Ok ()

            | WorkflowCommand.StartTimer(tId, duration, fireAt),
              WorkflowEvent.TimerStarted(histTId, histDuration, histFireAt) ->
                if tId <> histTId then
                    failWith (sprintf "TimerId mismatch: workflow started '%s', history recorded '%s'" tId.Value histTId.Value)
                             (sprintf "TimerStarted(%s)" histTId.Value)
                             (sprintf "StartTimer(%s)" tId.Value)
                elif duration <> histDuration then mismatch "TimerDuration"
                elif fireAt <> histFireAt then mismatch "TimerFireAt"
                else
                    Ok ()

            | WorkflowCommand.CancelTimer(tId),
              WorkflowEvent.TimerCancelled(histTId) ->
                if tId <> histTId then
                    failWith (sprintf "TimerId mismatch on cancel: workflow cancelled '%s', history recorded '%s'" tId.Value histTId.Value)
                             (sprintf "TimerCancelled(%s)" histTId.Value)
                             (sprintf "CancelTimer(%s)" tId.Value)
                else
                    Ok ()

            | WorkflowCommand.CompleteWorkflow result,
              WorkflowEvent.WorkflowExecutionCompleted histResult ->
                if result = histResult then Ok () else mismatch "WorkflowResult"

            | WorkflowCommand.FailWorkflow failure,
              WorkflowEvent.WorkflowExecutionFailed histFailure ->
                // Stack traces are diagnostic data, not deterministic semantics.
                if failure.ErrorType = histFailure.ErrorType
                   && failure.Message = histFailure.Message
                   && failure.NonRetryable = histFailure.NonRetryable then Ok ()
                else mismatch "WorkflowFailure"

            | WorkflowCommand.CancelWorkflow reason,
              WorkflowEvent.WorkflowExecutionCancelled histReason ->
                if reason = histReason then Ok () else mismatch "CancelReason"

            | _ ->
                // Report variant names, not complete payload/header contents.
                failWith "Mismatched command and event variant types during deterministic replay"
                         eventCase.Name commandName

        /// Compare an explicit, ordered projection of command-bearing journal
        /// records. Gaps in journal sequence are allowed; duplicate or reversed
        /// record positions and missing/extra observations are not.
        /// This is a comparison-only diagnostic, not a workflow executor.
        let validateTranscript
            (wfId: WorkflowId)
            (runId: RunId)
            (commands: WorkflowCommand list)
            (records: JournalRecord list)
            : Result<int, DivergenceReport> =
            let fail step expected actual details =
                Error {
                    WorkflowId = wfId
                    RunId = runId
                    StepIndex = step
                    ExpectedEvent = expected
                    ActualCommand = actual
                    Details = details
                }
            let eventName (event: WorkflowEvent) =
                let (eventCase, _) = Microsoft.FSharp.Reflection.FSharpValue.GetUnionFields(event, typeof<WorkflowEvent>)
                eventCase.Name
            let rec loop (step: int) (previous: int64) (remainingCommands: WorkflowCommand list) (remainingRecords: JournalRecord list) =
                match remainingCommands, remainingRecords with
                | [], [] -> Ok (step - 1)
                | command :: _, [] ->
                    fail step "MissingRecord" (WorkflowCommand.commandType command) "Command has no recorded event"
                | [], record :: _ ->
                    fail step (eventName record.Event) "MissingCommand" "Recorded event has no corresponding command"
                | command :: commandsTail, record :: recordsTail ->
                    if record.SequenceNumber.Value <= previous then
                        fail step (eventName record.Event) (WorkflowCommand.commandType command)
                             "Journal sequence does not strictly increase"
                    else
                        match validateStep wfId runId step command record.Event with
                        | Error divergence -> Error divergence
                        | Ok () -> loop (step + 1) record.SequenceNumber.Value commandsTail recordsTail
            loop 1 0L commands records
