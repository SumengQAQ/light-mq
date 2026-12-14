---- MODULE Database ----
EXTENDS Integers, FiniteSets

VARIABLES event, event_group_state

vars ≜ ⟨event, event_group_state⟩

CONSTANTS EVENT_MAX_NUM, MAX_RETRY

Abstract ≜ INSTANCE StateMachine WITH
    state ← event_group_state.state,
    retry ← event_group_state.retry,
    MAX_RETRY ← MAX_RETRY

Init ≜
    ∧ event = {}
    ∧ event_group_state = [
        amount ↦ 0,
        state ↦ Abstract!StateUninitialized,
        retry ↦ 0,
        end ↦ FALSE,
        end_seq ↦ 0
     ]

AddNewEvent(seq, end) ≜
    ∧ event_group_state.state ∈ {Abstract!StateUninitialized, Abstract!StatePending}
    ∧ ∀ x ∈ event: seq ≠ x.seq
    ∧ end ⇒ event_group_state.end = FALSE
    ∧ event_group_state.end ⇒ seq < event_group_state.end_seq
    ∧ IF    end
      THEN  LET new_event ≜ {e ∈ event: e.seq < seq} ∪ {[seq ↦ seq, end ↦ TRUE]}
            IN ∧ event_group_state' = [event_group_state EXCEPT !.amount = Cardinality(new_event), !.end = TRUE, !.end_seq = seq, !.state = Abstract!StatePending]
               ∧ event' = new_event
      ELSE  ∧ event_group_state' = [event_group_state EXCEPT !.amount = @ + 1, !.state = Abstract!StatePending]
            ∧ event' = event ∪ {[seq ↦ seq, end ↦ FALSE]}

ReadAndDistribute ≜
    ∧ event_group_state.state ∈ {Abstract!StatePending, Abstract!StateFailed}
    ∧ event_group_state.end = TRUE
    ∧ event_group_state.amount = event_group_state.end_seq
    ∧ Abstract!can_transfer(event_group_state.state, Abstract!StateProcessing)
    ∧ event_group_state' = [event_group_state EXCEPT !.state = Abstract!StateProcessing]
    ∧ UNCHANGED event

HandleReturnedResults ≜
    ∧ LET s ≜ event_group_state.state
      IN ∧ s ∈ {Abstract!StateProcessing, Abstract!StateFailed}
         ∧ ∨ ∧ Abstract!can_transfer(s, Abstract!StateSuccess)
             ∧ event_group_state' = [event_group_state EXCEPT !.state = Abstract!StateSuccess]
           ∨ ∧ Abstract!can_transfer(s, Abstract!StateDead)
             ∧ event_group_state.retry = MAX_RETRY
             ∧ event_group_state' = [event_group_state EXCEPT !.state = Abstract!StateDead]
           ∨ ∧ Abstract!can_transfer(s, Abstract!StateFailed)
             ∧ event_group_state.retry < MAX_RETRY
             ∧ event_group_state' = [event_group_state EXCEPT !.state = Abstract!StateFailed, !.retry = @ + 1]
    ∧ UNCHANGED event

Finish ≜
    ∧ ∨ event_group_state.state ∈ {Abstract!StateSuccess, Abstract!StateDead}
      ∨ ∀ e ∈ event: e.end = FALSE
    ∧ UNCHANGED vars

Safety ≜
    ∧ Abstract!Init
    ∧ □[Abstract!Next]_Abstract!vars

Refines ≜ Abstract!Spec

BoundedNumberOfRetry ≜ Abstract!BoundedNumberOfRetry

StateConvergence ≜ Abstract!StateConvergence

Next ≜
    ∨ ∃ seq ∈ 1‥EVENT_MAX_NUM: ∃ bool ∈ BOOLEAN: AddNewEvent(seq, bool)
    ∨ ReadAndDistribute
    ∨ HandleReturnedResults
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
