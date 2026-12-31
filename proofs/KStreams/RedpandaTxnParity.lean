namespace RedpandaTxnParity

structure Producer where
  id : Nat
  epoch : Nat
  deriving DecidableEq

inductive Result where
  | ok | epoch | mapping | membership
  deriving DecidableEq

def coordinator (known : Option Producer) (incoming : Producer) : Result :=
  match known with
  | none => .mapping
  | some current =>
    if incoming == current then .ok
    else if incoming.id == current.id && incoming.epoch < current.epoch then .epoch
    else .mapping

structure Enrollment where
  producer : Producer
  group : Nat
  openGroup : Bool

def stage (enrolled : Enrollment) (incoming : Producer) (group : Nat) (membership : Bool) : Result :=
  if !membership then .membership
  else if enrolled.openGroup && enrolled.producer == incoming && enrolled.group == group then .ok
  else .epoch

theorem staged_implies_enrolled (e : Enrollment) (incoming : Producer) (group : Nat) (member : Bool)
    (ok : stage e incoming group member = .ok) :
    e.openGroup = true ∧ e.producer = incoming ∧ e.group = group ∧ member = true := by
  cases member <;> simp [stage, Bool.and_eq_true] at ok ⊢
  exact ok

theorem terminal_cannot_stage (e : Enrollment) (incoming : Producer) (group : Nat) (member : Bool)
    (done : e.openGroup = false) : stage e incoming group member ≠ .ok := by
  cases member <;> simp [stage, done]

structure OffsetSlot where
  visible : Option Nat
  pending : Option Nat
  deriving DecidableEq

def delete (slot : OffsetSlot) (redpanda : Bool) : OffsetSlot :=
  { visible := none, pending := if redpanda then slot.pending else none }

def commitMarker (slot : OffsetSlot) : OffsetSlot :=
  { visible := slot.pending.or slot.visible, pending := none }

theorem marker_replays_pending (slot : OffsetSlot) (offset : Nat)
    (pending : slot.pending = some offset) : (commitMarker slot).visible = some offset := by
  simp [commitMarker, pending]

theorem marker_after_delete (slot : OffsetSlot) (offset : Nat)
    (pending : slot.pending = some offset) :
    (commitMarker (delete slot true)).visible = some offset ∧
      (commitMarker (delete slot false)).visible = none := by
  simp [delete, commitMarker, pending]

end RedpandaTxnParity
