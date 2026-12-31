namespace RedpandaGroupWire

inductive Result where
  | deleted | notFound
  deriving DecidableEq

def delete (present : Bool) : Result × Bool :=
  if present then (.deleted, false) else (.notFound, false)

def sameKeyTwice (redpanda : Bool) (present : Bool) : List Result :=
  let first := delete present
  if redpanda then [first.1, (delete first.2).1] else [first.1]

theorem repeatedDeletionSeesNewState :
    sameKeyTwice true true = [.deleted, .notFound] := rfl

theorem apacheDeduplicates : sameKeyTwice false true = [.deleted] := rfl

def leader (redpanda canSkip : Bool) (old replacement : Nat) : Nat :=
  if redpanda || canSkip then replacement else old

theorem legacyLeaderDifference (old replacement : Nat) :
    leader true false old replacement = replacement ∧ leader false false old replacement = old :=
  ⟨rfl, rfl⟩

end RedpandaGroupWire
