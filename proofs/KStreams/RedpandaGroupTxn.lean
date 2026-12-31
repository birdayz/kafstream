namespace RedpandaGroupTxn

inductive Phase where
  | empty | joining | syncing | stable
  deriving DecidableEq

inductive Reply where
  | okay | concurrent
  deriving DecidableEq

def enlist (phase : Phase) : Reply := if phase == .syncing then .concurrent else .okay

theorem syncCannotEnlist : enlist .syncing = .concurrent := rfl

theorem otherStatesAllowEnlist (phase : Phase) (h : phase ≠ .syncing) : enlist phase = .okay := by
  cases phase <;> simp_all [enlist]

def close (markerEpoch : Nat) (enrolled : Option Nat) : Option Nat :=
  enrolled.filter (fun epoch => markerEpoch < epoch)

def checkIdentity (epoch : Nat) (enrolled : Option Nat) : Bool := enrolled == some epoch

theorem staleMarkerKeepsNewEnrollment (markerEpoch enrollment : Nat) (h : markerEpoch < enrollment) :
    close markerEpoch (some enrollment) = some enrollment := by
  simp [close, Option.filter, h]

theorem enrollmentClosesAtMarker (markerEpoch enrollment : Nat) (h : enrollment ≤ markerEpoch) :
    checkIdentity enrollment (close markerEpoch (some enrollment)) = false := by
  simp [close, Option.filter, Nat.not_lt_of_ge h, checkIdentity]

inductive DeleteResult where
  | notFound | refused | deleted
  deriving DecidableEq

def delete (registered : Bool) (enrolled : Option Nat) : DeleteResult :=
  if !registered then .notFound
  else if enrolled.isSome then .refused else .deleted

theorem enrolledEmptyGroupCannotBeDeleted (epoch : Nat) : delete true (some epoch) = .refused := rfl

theorem markerAllowsDeletion (markerEpoch enrollment : Nat) (h : enrollment ≤ markerEpoch) :
    delete true (close markerEpoch (some enrollment)) = .deleted := by
  simp [delete, close, Option.filter, Nat.not_lt_of_ge h]

end RedpandaGroupTxn
