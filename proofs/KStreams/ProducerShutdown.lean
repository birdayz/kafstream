/-!
The producer retry loop after its last handle is dropped (K-26). Time is monotonic. Each turn
checks the fixed deadline before doing work and arms its timer for no later than that deadline.
-/

namespace KStreams.ProducerShutdown

inductive Action where
  | stop
  | waitUntil (wakeAt : Nat)
  deriving DecidableEq

def next (now deadline otherWake : Nat) (finished : Bool) : Action :=
  if finished || decide (deadline ≤ now) then .stop else .waitUntil (min deadline otherWake)

theorem stops_at_deadline {now deadline : Nat} (h : deadline ≤ now) (otherWake : Nat)
    (finished : Bool) : next now deadline otherWake finished = .stop := by
  simp [next, h]

theorem waits_no_later_than_deadline {now deadline otherWake wakeAt : Nat} {finished : Bool}
    (h : next now deadline otherWake finished = .waitUntil wakeAt) : wakeAt ≤ deadline := by
  unfold next at h
  split at h
  · contradiction
  · cases h
    exact Nat.min_le_left ..

-- The gate recheck and publication happen while holding the same lock as the scan.
structure Publication where
  gate : Option Nat
  pending : Nat
  scanned : Option Nat := none

def publish (s : Publication) (stamp : Nat) : Publication :=
  if s.gate = some stamp then { s with pending := s.pending + 1 } else s

def closeGate (s : Publication) : Publication := { s with gate := none }

def scan (s : Publication) : Publication := { s with scanned := some s.pending }

/-- An append from before sealing is either seen by the scan or rejected. -/
theorem a_sealed_scan_cannot_miss_a_publication (s : Publication) (stamp : Nat) :
    let scanned := scan (closeGate s)
    (publish scanned stamp).pending = s.pending ∧ scanned.scanned = some s.pending := by
  simp [publish, closeGate, scan]

-- After joining, the list of last possible send times is fixed (sender exit or host death).
-- The broker is checked after the last completion, not while a sender can still enroll.
def drainedAt (joined : Nat) : List Nat → Nat
  | [] => joined
  | t :: ts => max t (drainedAt joined ts)

theorem final_end_needs_every_sender (joined settled : Nat) (senders : List Nat)
    (afterDrain : drainedAt joined senders ≤ settled) :
    joined ≤ settled ∧ ∀ t ∈ senders, t ≤ settled := by
  induction senders with
  | nil => exact ⟨afterDrain, by simp⟩
  | cons t ts ih =>
    have bounds := Nat.max_le.mp afterDrain
    have rest := ih bounds.2
    exact ⟨rest.1, by simpa using And.intro bounds.1 rest.2⟩

end KStreams.ProducerShutdown
