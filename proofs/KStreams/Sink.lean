/-!
Exactly-once into another system (O-16 in `docs/spec`).

Kafka decides which checkpoints of a task are committed. What each of them writes is kept until the other system has it.
Any number of owners of the task, also old ones that wake up, try to write at any time, and never know whether an
earlier attempt has worked. The other system only has to do one thing: write some rows together with the number of
the checkpoint, if it still has the number that was expected.
-/

namespace KStreams.Sink

variable {A : Type}

structure Sys (A : Type) where
  /-- The rows of each committed checkpoint. -/
  committed : List (List A)
  /-- Those of the first ones are deleted. -/
  deleted : Nat
  /-- The other system: all rows in the order in which they were written, and the number of the checkpoint. -/
  rows : List A
  number : Nat

def init : Sys A := ⟨[], 0, [], 0⟩

/-- The rows of the checkpoints after `a` up to `b`. -/
def between (l : List (List A)) (a b : Nat) : List A := ((l.drop a).take (b - a)).flatten

/-- `careless` systems do not look at the number. -/
inductive Step (careless : Bool) : Sys A → Sys A → Prop where
  | commit {s} (new : List A) : Step careless s { s with committed := s.committed ++ [new] }
  /-- An owner writes one or several checkpoints. Nobody gets to know whether it has worked. -/
  | write {s} (a b : Nat) (hd : s.deleted ≤ a) (hab : a ≤ b) (hb : b ≤ s.committed.length)
      (hn : careless = false → s.number = a) :
      Step careless s { s with rows := s.rows ++ between s.committed a b, number := b }
  | delete {s} (n : Nat) (ho : s.deleted ≤ n) (h : n ≤ s.number) : Step careless s { s with deleted := n }

inductive Reachable (careless : Bool) : Sys A → Prop where
  | init : Reachable careless init
  | step {s s'} (h : Reachable careless s) (hs : Step careless s s') : Reachable careless s'

structure Inv (s : Sys A) : Prop where
  rows : s.rows = (s.committed.take s.number).flatten
  number : s.number ≤ s.committed.length
  deleted : s.deleted ≤ s.number

theorem inv {s : Sys A} (h : Reachable false s) : Inv s := by
  induction h with
  | init => exact ⟨rfl, Nat.le_refl _, Nat.le_refl _⟩
  | step _ hs ih =>
    cases hs with
    | commit new =>
      refine ⟨?_, ?_, ih.deleted⟩
      · show _ = (List.take _ (_ ++ _)).flatten
        rw [List.take_append_of_le_length ih.number]; exact ih.rows
      · simp only [List.length_append]
        exact Nat.le_add_right_of_le ih.number
    | write a b hd hab hb hn =>
      have hn := hn rfl
      refine ⟨?_, hb, Nat.le_trans hd hab⟩
      show _ ++ between _ a b = (List.take b _).flatten
      rw [ih.rows, hn, between, ← List.flatten_append, ← List.take_add, Nat.add_sub_cancel' hab]
    | delete n _ h => exact ⟨ih.rows, ih.number, h⟩

/-- **Exactly once.** The other system has the rows of the first checkpoints, each one once and in order, and its number
says how many. -/
theorem exactly_once {s : Sys A} (h : Reachable false s) : s.rows = (s.committed.take s.number).flatten :=
  (inv h).rows

/-- **It can always catch up**, with one write, whatever has happened before. -/
theorem way_forward {s : Sys A} (h : Reachable false s) :
    ∃ s', Step false s s' ∧ s'.committed = s.committed ∧ s'.rows = s.committed.flatten := by
  have i := inv h
  refine ⟨_, .write s.number s.committed.length i.deleted i.number (Nat.le_refl _) (fun _ => rfl), rfl, ?_⟩
  show _ ++ between _ _ _ = _
  rw [i.rows, between, ← List.flatten_append, ← List.take_add, Nat.add_sub_cancel' i.number, List.take_length]

/-- Without looking at the number, the same rows are written twice. -/
theorem careless_writes_twice : ∃ s : Sys Unit, Reachable true s ∧ s.committed.flatten.length = 1 ∧ s.rows.length = 2 := by
  have h1 := (Reachable.init (A := Unit) (careless := true)).step (.commit [()])
  have h2 := h1.step (.write 0 1 (Nat.le_refl _) (Nat.zero_le _) (Nat.le_refl _) (fun c => by cases c))
  have h3 := h2.step (.write 0 1 (Nat.le_refl _) (Nat.zero_le _) (Nat.le_refl _) (fun c => by cases c))
  exact ⟨_, h3, rfl, rfl⟩

/-- The first write may skip older checkpoints that never had this sink. Later writes may skip
empty checkpoints as well. The comparison still starts at the sink's actual position. -/
theorem skip_empty {s : Sys A} (h : Reachable false s) (b : Nat)
    (hab : s.number ≤ b) (hb : b ≤ s.committed.length)
    (empty : between s.committed s.number b = []) :
    ∃ s', Step false s s' ∧ s'.number = b ∧ s'.rows = s.rows := by
  refine ⟨{ s with number := b }, ?_, rfl, rfl⟩
  have w := Step.write (careless := false) (s := s) s.number b (inv h).deleted hab hb (fun _ => rfl)
  simpa only [empty, List.append_nil] using w

/-- The state holds redo items both before and after the Kafka commit. Recovery keeps exactly
those with an epoch at most `committed`, not the ones staged by the crashed owner. -/
theorem pending_after_recovery (redo : List (Nat × A)) (position committed : Nat) (item : Nat × A) :
    item ∈ ((redo.filter (fun r => r.1 ≤ committed)).filter (fun r => position < r.1)) ↔
      item ∈ redo ∧ position < item.1 ∧ item.1 ≤ committed := by
  simp [List.mem_filter, and_left_comm]

/-- A table write leaves the same last value per key if it uses the newest change in the batch
(or the old value if there is no change). A value can itself be a deletion. -/
theorem newest_in_batch {K : Type} [BEq K] (key : K) (new old : List (K × A)) :
    (new ++ old).find? (fun row => row.1 == key) =
      (new.find? (fun row => row.1 == key)).or (old.find? (fun row => row.1 == key)) := by
  exact List.find?_append

end KStreams.Sink
