---- MODULE Database ----
EXTENDS Integers, FiniteSets, Common

VARIABLES event, event_group_state

vars ≜ ⟨event, event_group_state⟩

CONSTANTS EVENT_MAX_NUM, MAX_RETRY, EnableDirectPendingToDead, EnableDirectProcessingToDead 

StateMachine ≜ INSTANCE StateMachine WITH
    state ← event_group_state.state,
    retry ← event_group_state.retry,
    MAX_RETRY ← MAX_RETRY

Init ≜
    ∧ event = {}
    ∧ event_group_state = [
        amount ↦ 0,
        state ↦ StateUninitialized,
        retry ↦ 0,
        end ↦ FALSE,
        end_seq ↦ 0
     ]

AddNewEvent(seq, end) ≜
    ∧ event_group_state.state ∈ {StateUninitialized, StatePending}
    ∧ ∀ x ∈ event: seq ≠ x.seq
    ∧ end ⇒ event_group_state.end = FALSE
    ∧ event_group_state.end ⇒ seq < event_group_state.end_seq
    ∧ IF    end
      THEN  LET new_event ≜ {e ∈ event: e.seq < seq} ∪ {[seq ↦ seq, end ↦ TRUE]}
            IN ∧ event_group_state' = [event_group_state EXCEPT !.amount = Cardinality(new_event), !.end = TRUE, !.end_seq = seq, !.state = StatePending]
               ∧ event' = new_event
      ELSE  ∧ event_group_state' = [event_group_state EXCEPT !.amount = @ + 1, !.state = StatePending]
            ∧ event' = event ∪ {[seq ↦ seq, end ↦ FALSE]}

ReadAndDistribute ≜
    ∧ event_group_state.state ∈ {StatePending, StateFailed}
    ∧ event_group_state.end = TRUE
    ∧ event_group_state.amount = event_group_state.end_seq
    ∧ StateMachine!can_transfer(event_group_state.state, StateProcessing)
    ∧ event_group_state' = [event_group_state EXCEPT !.state = StateProcessing]
    ∧ UNCHANGED event

HandleReturnedResults ≜
    ∧ LET s ≜ event_group_state.state
      IN ∧ s ∈ {StateProcessing, StateFailed}
         ∧ ∨ ∧ StateMachine!can_transfer(s, StateSuccess)
             ∧ event_group_state' = [event_group_state EXCEPT !.state = StateSuccess]
           ∨ ∧ StateMachine!can_transfer(s, StateDead)
             ∧ event_group_state.retry = MAX_RETRY
             ∧ event_group_state' = [event_group_state EXCEPT !.state = StateDead]
           ∨ ∧ StateMachine!can_transfer(s, StateFailed)
             ∧ event_group_state.retry < MAX_RETRY
             ∧ event_group_state' = [event_group_state EXCEPT !.state = StateFailed, !.retry = @ + 1]
    ∧ UNCHANGED event

DirectFromPendingToDead ≜
    ∧ event_group_state.state = StatePending
    ∧ StateMachine!can_transfer(event_group_state.state, StateDead)
    ∧ event_group_state' = [event_group_state EXCEPT !.state = StateDead]
    ∧ UNCHANGED event

DirectFromProcessingToDead ≜
    ∧ event_group_state.state = StateProcessing
    ∧ StateMachine!can_transfer(event_group_state.state, StateDead)
    ∧ event_group_state' = [event_group_state EXCEPT !.state = StateDead]
    ∧ UNCHANGED event

Finish ≜
    ∧ ∨ event_group_state.state ∈ {StateSuccess, StateDead}
      ∨ ∀ e ∈ event: e.end = FALSE
    ∧ UNCHANGED vars

Safety ≜
    ∧ StateMachine!Init
    ∧ □[StateMachine!Next]_StateMachine!vars

Refines ≜ StateMachine!Spec

BoundedNumberOfRetry ≜ StateMachine!BoundedNumberOfRetry

StateConvergence ≜ StateMachine!StateConvergence

Next ≜
    ∨ ∃ seq ∈ 1‥EVENT_MAX_NUM: ∃ bool ∈ BOOLEAN: AddNewEvent(seq, bool)
    ∨ ReadAndDistribute
    ∨ HandleReturnedResults
    ∨ IF EnableDirectPendingToDead THEN DirectFromPendingToDead ELSE FALSE
    ∨ IF EnableDirectProcessingToDead THEN DirectFromProcessingToDead ELSE FALSE
    ∨ Finish

Spec ≜
    ∧ Init
    ∧ □[Next]_vars
    ∧ WF_vars(∃ seq ∈ 1‥EVENT_MAX_NUM: ∃ bool ∈ BOOLEAN: AddNewEvent(seq, bool))
    ∧ WF_vars(ReadAndDistribute)
    ∧ WF_vars(HandleReturnedResults)
====

Model checking completed. No error has been found.
  Estimates of the probability that TLC did not check all reachable states
  because two distinct states had the same fingerprint:
  calculated (optimistic):  val = 1.5E-16
107 states generated, 51 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 9.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 6 and the 95th percentile is 3).
Finished in 00s at (2026-12-14 14:40:25)
