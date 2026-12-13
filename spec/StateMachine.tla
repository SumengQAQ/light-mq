---- MODULE StateMachine ----
EXTENDS Integers, TLC

VARIABLES state, retry

vars ≜ ⟨state, retry⟩

CONSTANTS MAX_RETRY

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

Init ≜ state = StatePending ∧ retry = 0

can_transfer(from, to) ≜ from ∈ DOMAIN state_transition_matrix ∧ to ∈ state_transition_matrix[from]

TransferTo(s) ≜
    ∧ can_transfer(state, s)
    ∧ state' = s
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

Invariant ≜ retry ≤ MAX_RETRY

Liveness ≜
    ∧ ◇□is_terminal(state)
    ∧ □(state = StatePending ⇒ ◇□(state ≠ StatePending))
    ∧ □(state = StateSuccess ⇒ □(state = StateSuccess)) 
    ∧ □(state = StateDead ⇒ □(state = StateDead))

Next ≜
    ∨ ∃ s ∈ States: TransferTo(s)
    ∨ ∃ bool ∈ BOOLEAN: ApplyResult(bool)
    ∨ (state ∈ {StateSuccess, StateDead} ∧ UNCHANGED ⟨retry, state⟩)

Spec ≜
    ∧ Init
    ∧ [][Next]_vars
    ∧ WF_vars(∃ s ∈ States: TransferTo(s))
    ∧ WF_vars(∃ bool ∈ BOOLEAN: ApplyResult(bool))
====

Model checking completed. No error has been found.
  Estimates of the probability that TLC did not check all reachable states
  because two distinct states had the same fingerprint:
  calculated (optimistic):  val = 3.5E-17
55 states generated, 17 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 6.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 4 and the 95th percentile is 4).
Finished in 00s at (2026-12-13 10:56:05)
