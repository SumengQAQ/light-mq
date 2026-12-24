---- MODULE ConcurrentDatabase ----
EXTENDS Integers, FiniteSets, Common

CONSTANTS
    EVENT_MAX_NUM,
    MAX_RETRY,
    EnableDirectPendingToDead,
    EnableDirectProcessingToDead

VARIABLES
    event,
    event_group_state,
    timeout_table,
    pc,
    sended,
    abort_count

vars ≜ ⟨
    event,
    event_group_state,
    timeout_table,
    pc,
    sended,
    abort_count
⟩

dbVars ≜ ⟨event, event_group_state, timeout_table⟩

Database ≜ INSTANCE DatabaseWithTimeout

StateMachine ≜ INSTANCE StateMachine WITH
    state ← event_group_state.state,
    retry ← event_group_state.retry

Actors ≜ {"Writer", "Reader", "Scanner", "Handler"}

AbortConstraint ≜ abort_count ≤ 10

Init ≜
    ∧ Database!Init
    ∧ pc = [a ∈ Actors ↦ "Idle"]
    ∧ sended = FALSE
    ∧ abort_count = 0

AcquirLock(actor) ≜
    ∧ ∀ a ∈ Actors: pc[a] = "Idle"
    ∧ pc' = [pc EXCEPT ![actor] = "Locked"]
    ∧ UNCHANGED ⟨event, event_group_state, timeout_table, sended, abort_count⟩

Abort(actor) ≜
    ∧ pc[actor] = "Locked"
    ∧ pc' = [pc EXCEPT ![actor] = "Idle"]
    ∧ abort_count' = abort_count + 1
    ∧ UNCHANGED ⟨event, event_group_state, timeout_table, sended⟩

Commit(actor, action) ≜
    ∧ pc[actor] = "Locked"
    ∧ action
    ∧ pc' = [pc EXCEPT ![actor] = "Idle"]
    ∧ UNCHANGED abort_count

CommitAddEvent(seq, end) ≜
    ∧ Commit("Writer", Database!AddNewEvent(seq, end))
    ∧ UNCHANGED sended

CommitHandlePendingOrProcessingTimeout ≜
    Commit(
        "Reader",
        (
            ∨ (Database!ReadAndDistribute ∧ sended' = TRUE)
            ∨ (Database!HandlePendingTimeout ∧ UNCHANGED sended)
            ∨ (Database!HandleProcessingTimeout ∧ UNCHANGED sended)
        )
    )
ScanUnreachedTimeout ≜
    ∧ pc["Scanner"] = "Idle"
    ∧ ∃ x ∈ timeout_table: x.timeout = Database!Overdue
    ∧ pc' = [pc EXCEPT !["Scanner"] = "FoundCandidateGroup"]
    ∧ UNCHANGED ⟨event, event_group_state, timeout_table, sended, abort_count⟩


TryHandleUnreachedTimeout ≜
    ∧ pc["Scanner"] = "FoundCandidateGroup"
    ∧ IF ENABLED Database!HandleUnreachedTimeout ∧ ∀ a ∈ Actors: pc[a] ≠ "Locked"
      THEN pc' = [pc EXCEPT !["Scanner"] = "Locked"]
      ELSE pc' = [pc EXCEPT !["Scanner"] = "Idle"]
    ∧ UNCHANGED ⟨event, event_group_state, timeout_table, sended, abort_count⟩

handle_unreached_timeout ≜
    ∧ StateMachine!can_transfer(event_group_state.state, StateDead)
    ∧ event_group_state' = [event_group_state EXCEPT !.state = StateDead, !.timeout = FALSE]
    ∧ timeout_table' = {}
    ∧ UNCHANGED ⟨event, sended, abort_count⟩

CommitHandleUnreachedTimeout ≜
    ∧ Commit("Scanner", handle_unreached_timeout)
    ∧ UNCHANGED sended

HandleReturnedResults(success) ≜
    ∧ sended
    ∧ Commit("Handler", Database!HandleReturnedResults(success))
    ∧ UNCHANGED sended

Finish ≜
    ∧ Database!Finish
    ∧ ∀ a ∈ Actors: pc[a] = "Idle"
    ∧ UNCHANGED ⟨pc, sended, abort_count⟩

Next ≜
    \* Scanner是两阶段扫描，不能直接申请排他锁
    ∨ ∃ actor ∈ Actors: (AcquirLock(actor) ∧ actor ≠ "Scanner") ∨ Abort(actor)
    ∨ ∃ seq ∈ 1‥EVENT_MAX_NUM:
        ∃ end ∈ BOOLEAN:
            CommitAddEvent(seq, end)
    ∨ (Database!RandomTimeout ∧ UNCHANGED ⟨pc, sended, abort_count⟩)
    ∨ CommitHandlePendingOrProcessingTimeout
    ∨ ScanUnreachedTimeout
    ∨ TryHandleUnreachedTimeout
    ∨ CommitHandleUnreachedTimeout
    ∨ ∃ success ∈ BOOLEAN: HandleReturnedResults(success)
    ∨ Finish

StateMachineSafety ≜
    ∧ StateMachine!Init
    ∧ □[StateMachine!Next]_StateMachine!vars

DatabaseSafety ≜
    ∧ Database!Init
    ∧ □[Database!Next]_Database!vars

StateMachineRefines ≜ StateMachine!Spec

DatabaseRefines ≜ Database!Spec

MutualExclusion ≜
    Cardinality({a ∈ Actors: pc[a] = "Locked"}) ≤ 1

BoundedNumberOfRetry ≜ StateMachine!BoundedNumberOfRetry
StateConvergence ≜ StateMachine!StateConvergence
FinalState ≜ StateMachine!FinalState
CannotReturnToInitialState ≜ StateMachine!CannotReturnToInitialState
AllTimerIsPermanent ≜ Database!AllTimerIsPermanent
ExistTimer ≜ Database!ExistTimer

Spec ≜
    ∧ Init
    ∧ □[Next]_vars
    \* Scanner不能直接拿排他锁，需要走两阶段扫描
    ∧ WF_vars(∃ actor ∈ Actors: (AcquirLock(actor) ∧ actor ≠ "Scanner") ∨ Abort(actor))
    ∧ WF_vars(∃ seq ∈ 1‥EVENT_MAX_NUM: ∃ end ∈ BOOLEAN: CommitAddEvent(seq, end))
    ∧ WF_vars(CommitHandlePendingOrProcessingTimeout)
    ∧ WF_vars(ScanUnreachedTimeout)
    ∧ WF_vars(TryHandleUnreachedTimeout)
    ∧ WF_vars(CommitHandleUnreachedTimeout)
    ∧ WF_vars(∃ success ∈ BOOLEAN: HandleReturnedResults(success))
====

Model checking completed. No error has been found.
  Estimates of the probability that TLC did not check all reachable states
  because two distinct states had the same fingerprint:
  calculated (optimistic):  val = 5.5E-12
21748 states generated, 6688 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 39.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 7 and the 95th percentile is 3).
Finished in 04s at (2026-12-23 21:05:25)
