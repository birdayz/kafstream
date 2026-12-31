/-!
The order check for a producer that may write a batch twice (K-26). A repeat does not add a first
appearance, but a repeat whose offset was acknowledged still counts in the other projection.
-/

namespace KStreams.ProducerOrder

def firstAppearances : List Nat → List Nat → List Nat
  | _, [] => []
  | seen, id :: tail =>
    if seen.contains id then firstAppearances seen tail else id :: firstAppearances (id :: seen) tail

/-- Inserting copies of records already seen cannot change the first appearances. -/
theorem known_copies_do_not_change_first_appearances (seen copies tail : List Nat)
    (known : ∀ id ∈ copies, seen.contains id = true) :
    firstAppearances seen (copies ++ tail) = firstAppearances seen tail := by
  induction copies with
  | nil => rfl
  | cons id copies ih =>
    have head : seen.contains id = true := known id (by simp)
    simp only [List.cons_append, firstAppearances, ite_eq_left head]
    exact ih (fun n mem => known n (by simp [mem]))

abbrev AtOffset := Nat × Nat

def reported (acks log : List AtOffset) : List AtOffset :=
  log.filter acks.contains

/-- Only copies whose offsets were not reported may be omitted from the acknowledgment check. -/
theorem unreported_copies_do_not_change_reported_order (acks copies tail : List AtOffset)
    (unreported : ∀ pair ∈ copies, acks.contains pair = false) :
    reported acks (copies ++ tail) = reported acks tail := by
  induction copies with
  | nil => rfl
  | cons pair copies ih =>
    have head : acks.contains pair = false := unreported pair (by simp)
    simp only [List.cons_append, reported, List.filter_cons, head, Bool.false_eq_true, ite_false]
    exact ih (fun p mem => unreported p (by simp [mem]))

end KStreams.ProducerOrder
