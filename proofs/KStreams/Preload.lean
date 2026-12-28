/-!
# Loading the state while it is used (S-5)

A scan reads the database as it was when the scan began. Meanwhile, entries are loaded one by one when somebody needs them,
are changed, and the changes are written to the database. The scan adds only what is not in memory, and until it is done,
nothing leaves the memory.
-/

namespace KStreams.Preload

open Classical

variable {K V : Type}

structure State (K V : Type) where
  /-- What the state should be. -/
  full : K → Option V
  db : K → Option V
  /-- What the scan sees. -/
  seen : K → Option V
  /-- `none` if it is not in memory, `some none` if it is known not to exist. -/
  mem : K → Option (Option V)
  /-- What the scan has been through. -/
  scanned : K → Prop

noncomputable def set {α : Type} (f : K → α) (k : K) (x : α) : K → α := fun j => if j = k then x else f j

/-- While the scan is running. -/
inductive Step : State K V → State K V → Prop
  /-- Somebody needs it. -/
  | load (s : State K V) (k : K) : s.mem k = none → Step s { s with mem := set s.mem k (some (s.db k)) }
  /-- Only what is in memory is changed. -/
  | change (s : State K V) (k : K) (v : Option V) : s.mem k ≠ none →
      Step s { s with mem := set s.mem k (some v), full := set s.full k v }
  /-- Some of the changes are written to the database: those of committed checkpoints. -/
  | apply (s : State K V) (k : K) (v : Option V) : s.mem k ≠ none → Step s { s with db := set s.db k v }
  /-- An entry that exists, and is not in memory. -/
  | add (s : State K V) (k : K) : s.mem k = none → s.seen k ≠ none →
      Step s { s with mem := set s.mem k (some (s.seen k)), scanned := fun j => j = k ∨ s.scanned j }
  /-- One that is in memory already, or does not exist. -/
  | pass (s : State K V) (k : K) : s.mem k ≠ none ∨ s.seen k = none →
      Step s { s with scanned := fun j => j = k ∨ s.scanned j }

inductive Reachable (db : K → Option V) : State K V → Prop
  | start : Reachable db ⟨db, db, db, fun _ => none, fun _ => False⟩
  | next {s t : State K V} : Reachable db s → Step s t → Reachable db t

theorem good (db : K → Option V) (s : State K V) (h : Reachable db s) (k : K) :
    (∀ v, s.mem k = some v → s.full k = v) ∧
    (s.mem k = none → s.full k = s.db k ∧ s.seen k = s.db k) ∧
    (s.scanned k → s.mem k = none → s.seen k = none) := by
  induction h with
  | start => simp
  | @next s t _ step ih =>
    obtain ⟨h1, h2, h3⟩ := ih
    cases step with
    | load j hj =>
      by_cases hk : k = j
      · subst hk; simp [set, (h2 hj).1]
      · simpa [set, hk] using ⟨h1, h2, h3⟩
    | change j v hj =>
      by_cases hk : k = j
      · subst hk; simp [set]
      · simpa [set, hk] using ⟨h1, h2, h3⟩
    | apply j v hj =>
      by_cases hk : k = j
      · subst hk; exact ⟨h1, fun hn => absurd hn hj, h3⟩
      · simpa [set, hk] using ⟨h1, h2, h3⟩
    | add j hj he =>
      by_cases hk : k = j
      · subst hk; have := h2 hj; simp [set, this.1, this.2]
      · simpa [set, hk] using ⟨h1, h2, h3⟩
    | pass j hj =>
      refine ⟨h1, h2, fun hs hn => ?_⟩
      rcases hs with rfl | hs
      · exact hj.resolve_left (fun h => h hn)
      · exact h3 hs hn

/-- What is in memory is right at any time, wherever it came from. -/
theorem always_right (db : K → Option V) (s : State K V) (h : Reachable db s) (k : K) (v : Option V)
    (hm : s.mem k = some v) : s.full k = v :=
  (good db s h k).1 v hm

/-- When the scan is through, a key that is not in memory does not exist. So nobody has to ask the database any more. -/
theorem complete_at_the_end (db : K → Option V) (s : State K V) (h : Reachable db s) (all : ∀ k, s.scanned k) (k : K)
    (hm : s.mem k = none) : s.full k = none := by
  obtain ⟨-, h2, h3⟩ := good db s h k
  rw [(h2 hm).1, ← (h2 hm).2]
  exact h3 (all k) hm

/-- Why nothing may leave before that, even if the database has it: it is loaded, changed from 1 to 2, written and dropped.
Then the scan comes by, with what it has seen at the start. -/
theorem dropped_entries_come_back_old :
    let start : State Unit Nat := ⟨fun _ => some 1, fun _ => some 1, fun _ => some 1, fun _ => none, fun _ => False⟩
    ∃ changed added : State Unit Nat,
      Reachable (fun _ => some 1) changed ∧ changed.full () = some 2 ∧ changed.db () = some 2 ∧
      Step { changed with mem := fun _ => none } added ∧ added.mem () = some (some 1) ∧ start.full () = some 1 := by
  intro start
  let loaded : State Unit Nat := { start with mem := set start.mem () (some (start.db ())) }
  let changed : State Unit Nat := { loaded with mem := set loaded.mem () (some (some 2)), full := set loaded.full () (some 2) }
  let applied : State Unit Nat := { changed with db := set changed.db () (some 2) }
  have hl : Reachable (fun _ => some 1) loaded := .next .start (.load _ () rfl)
  have hc : Reachable (fun _ => some 1) changed := .next hl (.change _ () (some 2) (by simp [loaded, set]))
  have ha : Reachable (fun _ => some 1) applied := .next hc (.apply _ () (some 2) (by simp [changed, set]))
  exact ⟨applied, _, ha, by simp [applied, changed, set], by simp [applied, set],
    .add _ () rfl (by simp [applied, changed, loaded, start]), by simp [applied, changed, loaded, start, set], rfl⟩

end KStreams.Preload
