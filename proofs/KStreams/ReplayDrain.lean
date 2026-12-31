/-!
The simulated application drains its backward seeks before the group can stop (K-26). One
state is enough per group partition. The debt is shared and does not change on member loss.
-/

namespace KStreams.ReplayDrain

structure State where
  draining : Bool := false
  debt : Option Nat := none

def seek (s : State) (through : Nat) : State :=
  if s.draining then s else { s with debt := some (max (s.debt.getD 0) through) }

def drain (s : State) : State := { s with draining := true }

def acknowledge (s : State) (cursor : Nat) : State :=
  match s.debt with
  | none => s
  | some through => if s.draining && decide (through ≤ cursor) then { s with debt := none } else s

def canFinish (s : State) : Prop := s.draining = true ∧ s.debt = none

/-- The coordinator's earlier offset is no substitute for acknowledging the replay. -/
theorem completion_requires_an_acknowledged_replay {s : State} {through cursor : Nat}
    (owed : s.debt = some through) (done : canFinish (acknowledge (drain s) cursor)) :
    through ≤ cursor := by
  by_cases caughtUp : through ≤ cursor
  · exact caughtUp
  · simp [canFinish, acknowledge, drain, owed, caughtUp] at done

/-- Starting to drain freezes the owed positions; membership changes do not replace them. -/
theorem no_new_seek_during_drain (s : State) (through : Nat) :
    seek (drain s) through = drain s := by
  simp [seek, drain]

def commitResult (s : State) (cursor : Nat) (accepted : Bool) : State :=
  if accepted then acknowledge s cursor else s

theorem retry_keeps_debt (s : State) (cursor through : Nat) (owed : s.debt = some through) :
    ¬canFinish (commitResult (drain s) cursor false) := by
  simp [canFinish, commitResult, drain, owed]

end KStreams.ReplayDrain
