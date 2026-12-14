---- MODULE StateMachine ----
EXTENDS Integers, TLC

VARIABLES state, retry

vars ≜ ⟨state, retry⟩

CONSTANTS MAX_RETRY

StateUninitialized ≜ "Uninitialized"
StatePending ≜ "Pending"
StateProcessing ≜ "Processing"
StateSuccess ≜ "Success"
StateFailed ≜ "Failed"
StateDead ≜ "Dead"

States ≜ {StatePending, StateProcessing, StateSuccess, StateFailed, StateDead}

FromPending ≜ {StateProcessing, StateDead}
FromProcessing ≜ {StateSuccess, StateFailed, StateDead}
FromSuccess ≜ {}
FromFailed ≜ {StateProcessing, StateSuccess, StateFailed, StateDead}
FromDead ≜ {}

is_terminal(s) ≜ s ∈ {StateSuccess, StateDead}

state_transition_matrix ≜ 
    StatePending :> FromPending @@ 
    StateProcessing :> FromProcessing @@ 
    StateSuccess :> FromSuccess @@
    StateFailed :> FromFailed @@
    StateDead :> FromDead

Init ≜ state = StateUninitialized ∧ retry = 0

Initialize ≜ state = StateUninitialized ∧ state' = StatePending ∧ UNCHANGED retry

can_transfer(from, to) ≜ from ∈ DOMAIN state_transition_matrix ∧ to ∈ state_transition_matrix[from]

MarkProcessing ≜
    ∧ can_transfer(state, StateProcessing)
    ∧ state' = StateProcessing
    ∧ UNCHANGED retry

markDead ≜ 
    ∧ can_transfer(state, StateDead)                                                    
    ∧ state' = StateDead
    ∧ UNCHANGED retry

ApplyResult(bool) ≜
    IF    bool 
    THEN  ∧ can_transfer(state, StateSuccess)
          ∧ state' = StateSuccess
          ∧ UNCHANGED retry
    ELSE  IF   retry = MAX_RETRY
          THEN ∧ can_transfer(state, StateDead)
               ∧ state' = StateDead
               ∧ UNCHANGED retry
          ELSE ∧ can_transfer(state, StateFailed)
               ∧ state' = StateFailed
               ∧ retry' = retry + 1

UnreachedTimeout ≜ markDead

PendingTimeout ≜ markDead

ProcessingTimeout ≜ ApplyResult(FALSE)

BoundedNumberOfRetry ≜ retry ∈ 0‥MAX_RETRY

StateConvergence ≜
    □(
        ∧ state = StateSuccess ⇒ □(state = StateSuccess)
        ∧ state = StateDead ⇒ □(state = StateDead)
    )

FinalState ≜ ◇□is_terminal(state)

CannotReturnToInitialState ≜
    □(
        ∧ state = StateUninitialized ⇒ ◇□(state ≠ StateUninitialized)
        ∧ state = StatePending ⇒ ◇□(state ∉ {StateUninitialized, StatePending})
    )
    
Next ≜
    ∨ Initialize
    ∨ MarkProcessing
    ∨ UnreachedTimeout
    ∨ PendingTimeout
    ∨ ProcessingTimeout
    ∨ ∃ bool ∈ BOOLEAN: ApplyResult(bool)
    ∨ (state ∈ {StateSuccess, StateDead} ∧ UNCHANGED ⟨retry, state⟩)

Spec ≜
    ∧ Init
    ∧ [][Next]_vars
    ∧ WF_vars(Initialize)
    ∧ WF_vars(MarkProcessing)
    ∧ WF_vars(∃ bool ∈ BOOLEAN: ApplyResult(bool))
====

Model checking completed. No error has been found.
  Estimates of the probability that TLC did not check all reachable states
  because two distinct states had the same fingerprint:
  calculated (optimistic):  val = 3.1E-17
51 states generated, 17 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 7.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 4 and the 95th percentile is 4).
Finished in 00s at (2026-12-14 14:15:21)
