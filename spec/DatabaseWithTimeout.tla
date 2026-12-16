---- MODULE DatabaseWithTimeout ----
EXTENDS Integers, FiniteSets, Common

VARIABLES event, event_group_state, timeout_table

vars ≜ ⟨event, event_group_state, timeout_table⟩

CONSTANTS  EVENT_MAX_NUM, MAX_RETRY, EnableDirectPendingToDead, EnableDirectProcessingToDead 

Permanent ≜ "Permanent"
Overdue ≜ "Overdue"
NotOverdue ≜ "NotOverdue"

StateMachine ≜ INSTANCE StateMachine WITH
    state ← event_group_state.state,
    retry ← event_group_state.retry

Database ≜ INSTANCE Database WITH
    event_group_state ← [k ∈ DOMAIN event_group_state \ {"timeout"} ↦ event_group_state[k]]

Init ≜
    ∧ event = {}
    ∧ event_group_state = [
        amount ↦ 0,
        state ↦ StateUninitialized,
        retry ↦ 0,
        end ↦ FALSE,
        end_seq ↦ 0,
        timeout ↦ FALSE \* 这里把update_at直接改为timeout了，因为效果相同
     ]
    ∧ timeout_table = {}

\* 这块截止事件也要同时清理超时表！！！
\* 目前在go里面还没写这部分呢
AddNewEvent(seq, end) ≜
    ∧ event_group_state.state ∈ {StateUninitialized, StatePending}
    ∧ ∀ x ∈ event: seq ≠ x.seq
    ∧ end ⇒ event_group_state.end = FALSE
    ∧ event_group_state.end ⇒ seq < event_group_state.end_seq
    ∧ IF    end
      THEN  LET new_event ≜ {e ∈ event: e.seq < seq} ∪ {[seq ↦ seq, end ↦ TRUE]}
            IN ∧ event_group_state' = [event_group_state EXCEPT
                    !.amount = Cardinality(new_event),
                    !.end = TRUE,
                    !.end_seq = seq,
                    !.state = StatePending,
                    !.timeout = FALSE
                ]
               ∧ event' = new_event
               ∧ timeout_table' = 
                    {t ∈ timeout_table: t.seq < seq} ∪ 
                    {[seq ↦ s, timeout ↦ NotOverdue]: s ∈ 1‥seq-1 \ {x.seq :x ∈ timeout_table}} ∪
                    {[seq ↦ seq, timeout ↦ Permanent]}
      ELSE  ∧ event_group_state' = [event_group_state EXCEPT
                !.amount = @ + 1,
                !.state = StatePending,
                !.timeout = FALSE
             ]
            ∧ event' = event ∪ {[seq ↦ seq, end ↦ FALSE]}
            ∧ timeout_table' = 
                (timeout_table \ {t ∈ timeout_table: t.seq = seq}) ∪ 
                {[seq ↦ s, timeout ↦ NotOverdue]: s ∈ 1‥seq-1 \ {x.seq :x ∈ timeout_table}} ∪
                {[seq ↦ seq, timeout ↦ Permanent]}

ReadAndDistribute ≜
    ∧ event_group_state.state ∈ {StatePending, StateFailed}
    ∧ event_group_state.end = TRUE
    ∧ event_group_state.amount = event_group_state.end_seq
    ∧ ¬event_group_state.timeout
    ∧ StateMachine!can_transfer(event_group_state.state, StateProcessing)
    ∧ event_group_state' = [event_group_state EXCEPT !.state = StateProcessing, !.timeout = FALSE]
    ∧ UNCHANGED ⟨event, timeout_table⟩

HandleReturnedResults(success) ≜
    LET state ≜ event_group_state.state
        retry ≜ event_group_state.retry
    IN  ∧ state ∈ {StateProcessing, StateFailed}
        ∧ IF success 
          THEN ∧ StateMachine!can_transfer(state, StateSuccess)
               ∧ event_group_state' = [event_group_state EXCEPT !.state = StateSuccess, !.timeout = FALSE]
          ELSE IF retry = MAX_RETRY
          THEN ∧ StateMachine!can_transfer(state, StateDead)
               ∧ event_group_state' = [event_group_state EXCEPT !.state = StateDead, !.timeout = FALSE]
          ELSE ∧ StateMachine!can_transfer(state, StateFailed)
               ∧ event_group_state' = [event_group_state EXCEPT !.state = StateFailed, !.retry = @ + 1, !.timeout = FALSE]
        ∧ IF   StateMachine!is_terminal(event_group_state'.state)
          THEN timeout_table' = {} ELSE UNCHANGED timeout_table
        ∧ UNCHANGED event 

RandomTimeout ≜
    ∧ event_group_state.state ∈ {StatePending, StateProcessing}
    ∧ ∨ ∧ event_group_state' = [event_group_state EXCEPT !.timeout = TRUE]
        ∧ UNCHANGED timeout_table
      ∨ ∃ x ∈ timeout_table:
        ∧ x.timeout = NotOverdue
        ∧ timeout_table' = (timeout_table \ {x}) ∪ {[x EXCEPT !.timeout = Overdue]}
        ∧ UNCHANGED event_group_state
    ∧ UNCHANGED event

NoEndEvent ≜
    ∧ Cardinality(event) = EVENT_MAX_NUM
    ∧ ¬(∃ e ∈ event: e.end)
    ∧ event_group_state' = [event_group_state EXCEPT !.timeout = TRUE]
    ∧ UNCHANGED ⟨event, timeout_table⟩

HandleUnreachedTimeout ≜
    ∧ event_group_state.state = StatePending ∧ ¬(event_group_state.end ∧ event_group_state.amount = event_group_state.end_seq)
    ∧ ∃ x ∈ timeout_table: x.timeout = Overdue
    ∧ StateMachine!can_transfer(event_group_state.state, StateDead)
    ∧ event_group_state' = [event_group_state EXCEPT !.state = StateDead, !.timeout = FALSE]
    ∧ timeout_table' = {}
    ∧ UNCHANGED event

HandlePendingTimeout ≜
    ∧ event_group_state.state = StatePending
    ∧ event_group_state.timeout
    ∧ StateMachine!can_transfer(event_group_state.state, StateDead)
    ∧ event_group_state' = [event_group_state EXCEPT !.state = StateDead, !.timeout = FALSE]
    ∧ timeout_table' = {}
    ∧ UNCHANGED event

HandleProcessingTimeout ≜
    ∧ event_group_state.state = StateProcessing
    ∧ event_group_state.timeout
    ∧ HandleReturnedResults(FALSE)

Finish ≜
    ∧ StateMachine!is_terminal(event_group_state.state)
    ∧ UNCHANGED vars

StateMachineSafety ≜
    ∧ StateMachine!Init
    ∧ □[StateMachine!Next]_StateMachine!vars

DatabaseSafety ≜
    ∧ Database!Init
    ∧ □[Database!Next]_Database!vars

StateMachineRefines ≜ StateMachine!Spec

DatabaseRefines ≜ Database!Spec

BoundedNumberOfRetry ≜ StateMachine!BoundedNumberOfRetry
StateConvergence ≜ StateMachine!StateConvergence
FinalState ≜ StateMachine!FinalState
CannotReturnToInitialState ≜ StateMachine!CannotReturnToInitialState

AllTimerIsPermanent ≜
    (event_group_state.end ∧ event_group_state.amount = event_group_state.end_seq) ⇒ ∀ t ∈ timeout_table: t.timeout = Permanent

ExistTimer ≜ 
    (event_group_state.amount >= 1 ∧ ¬StateMachine!is_terminal(event_group_state.state)) ⇔ timeout_table ≠ {}

Next ≜
    ∨ ∃ seq ∈ 1‥EVENT_MAX_NUM: ∃ bool ∈ BOOLEAN: AddNewEvent(seq, bool)
    ∨ ReadAndDistribute
    ∨ ∃ success ∈ BOOLEAN: HandleReturnedResults(success)
    ∨ RandomTimeout
    ∨ NoEndEvent
    ∨ HandleUnreachedTimeout
    ∨ HandlePendingTimeout
    ∨ HandleProcessingTimeout
    ∨ Finish

Spec ≜
    ∧ Init
    ∧ □[Next]_vars
    ∧ WF_vars(∃ seq ∈ 1‥EVENT_MAX_NUM: ∃ bool ∈ BOOLEAN: AddNewEvent(seq, bool))
    ∧ WF_vars(ReadAndDistribute)
    ∧ WF_vars(∃ success ∈ BOOLEAN: HandleReturnedResults(success))
    ∧ WF_vars(NoEndEvent)
    ∧ WF_vars(HandleUnreachedTimeout)
    ∧ WF_vars(HandlePendingTimeout)
    ∧ WF_vars(HandleProcessingTimeout)
====

Model checking completed. No error has been found.
  Estimates of the probability that TLC did not check all reachable states
  because two distinct states had the same fingerprint:
  calculated (optimistic):  val = 1.7E-15
393 states generated, 116 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 10.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 6 and the 95th percentile is 3).
Finished in 00s at (2026-12-16 14:54:13)
