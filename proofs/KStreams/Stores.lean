/-!
# Which data belongs to which store

Versions of an application come and go, and each has its own set of stores (S-6, S-7, S-17 in
`docs/spec/04-state.md`). The database of a task has a list of them. This is about one task. That only one owner
at a time can write to its database is proven in `Task`.
-/

namespace KStreams.Stores

structure Store where
  name : String
  id : Nat
  /-- If the last version did not have this store: the number of records at that time. -/
  left : Option Nat

structure World where
  /-- The next free ID. -/
  next : Nat
  stores : List Store
  /-- Whose data is under an ID. Only for the proof, like `since` and `seen`. -/
  data : Nat → Option String
  /-- Records that the task has processed, by any version. The code uses the number of the checkpoint. -/
  records : Nat
  /-- How many there were when an ID was assigned, and how many this store has seen. -/
  since : Nat → Nat
  seen : Nat → Nat

def World.initial : World := ⟨0, [], fun _ => none, 0, fun _ => 0, fun _ => 0⟩

def set {α : Type} (f : Nat → α) (i : Nat) (x : α) : Nat → α := fun j => if j = i then x else f j

/-- The store with this ID, if the current version has it. -/
def World.active (w : World) (i : Nat) : Option Store := w.stores.find? fun s => s.id == i && s.left.isNone

def leave (name : String) (now : Nat) (s : Store) : Store :=
  if s.name = name ∧ s.left = none then { s with left := some now } else s

def back (name : String) (now : Nat) (s : Store) : Store :=
  if s.name = name ∧ s.left = some now then { s with left := none } else s

/-- Data after the owner has written to some of its stores. -/
def World.write (w : World) (wrote : Nat → Bool) (i : Nat) : Option String :=
  match w.active i with
  | some s => if wrote i then some s.name else w.data i
  | none => w.data i

def World.see (w : World) (i : Nat) : Nat :=
  match w.active i with
  | some _ => w.seen i + 1
  | none => w.seen i

inductive Step : World → World → Prop
  /-- A version without this store takes over. -/
  | leave (w : World) (name : String) : Step w { w with stores := w.stores.map (leave name w.records) }
  /-- A version with this store takes over, and it has missed nothing. -/
  | back (w : World) (name : String) : Step w { w with stores := w.stores.map (back name w.records) }
  /-- A version takes over with a store that is not in the list, or that has missed something. -/
  | add (w : World) (name : String) :
    (∀ s ∈ w.stores, s.name = name → s.left ≠ none ∧ s.left ≠ some w.records) →
    Step w { w with
      next := w.next + 1
      stores := ⟨name, w.next, none⟩ :: w.stores.filter fun s => s.name != name
      since := set w.since w.next w.records }
  /-- The owner processes a record. All of its stores see it, and some write something. -/
  | process (w : World) (wrote : Nat → Bool) :
    Step w { w with
      records := w.records + 1
      seen := w.see
      data := w.write wrote }

inductive Reachable : World → Prop
  | initial : Reachable World.initial
  | step {w w' : World} : Reachable w → Step w w' → Reachable w'

structure Inv (w : World) : Prop where
  used : ∀ s ∈ w.stores, s.id < w.next
  /-- An ID belongs to one store. -/
  one : ∀ s ∈ w.stores, ∀ t ∈ w.stores, s.id = t.id → s = t
  free : ∀ i, w.next ≤ i → w.data i = none ∧ w.seen i = 0
  own : ∀ s ∈ w.stores, w.data s.id = none ∨ w.data s.id = some s.name
  complete : ∀ s ∈ w.stores, w.since s.id + w.seen s.id = s.left.getD w.records

theorem leave_same (name : String) (now : Nat) (s : Store) :
    (leave name now s).id = s.id ∧ (leave name now s).name = s.name ∧
      (leave name now s).left.getD now = s.left.getD now := by
  unfold leave; split
  · rename_i h; exact ⟨rfl, rfl, by rw [h.2]; rfl⟩
  · exact ⟨rfl, rfl, rfl⟩

theorem back_same (name : String) (now : Nat) (s : Store) :
    (back name now s).id = s.id ∧ (back name now s).name = s.name ∧
      (back name now s).left.getD now = s.left.getD now := by
  unfold back; split
  · rename_i h; exact ⟨rfl, rfl, by rw [h.2]; rfl⟩
  · exact ⟨rfl, rfl, rfl⟩

/-- For steps that only change `left`. -/
theorem Inv.relabel {w : World} (h : Inv w) (f : Store → Store)
    (hf : ∀ s, (f s).id = s.id ∧ (f s).name = s.name ∧ (f s).left.getD w.records = s.left.getD w.records) :
    Inv { w with stores := w.stores.map f } := by
  refine ⟨?_, ?_, h.free, ?_, ?_⟩
  · intro s hs; obtain ⟨t, ht, rfl⟩ := List.mem_map.mp hs
    rw [(hf t).1]; exact h.used t ht
  · intro s hs t ht he
    obtain ⟨s', hs', rfl⟩ := List.mem_map.mp hs
    obtain ⟨t', ht', rfl⟩ := List.mem_map.mp ht
    rw [(hf s').1, (hf t').1] at he
    rw [h.one s' hs' t' ht' he]
  · intro s hs; obtain ⟨t, ht, rfl⟩ := List.mem_map.mp hs
    rw [(hf t).1, (hf t).2.1]; exact h.own t ht
  · intro s hs; obtain ⟨t, ht, rfl⟩ := List.mem_map.mp hs
    show w.since _ + w.seen _ = (f t).left.getD w.records
    rw [(hf t).1, (hf t).2.2]; exact h.complete t ht

theorem Inv.active {w : World} (h : Inv w) {s : Store} (hs : s ∈ w.stores) :
    w.active s.id = if s.left = none then some s else none := by
  unfold World.active
  cases hf : w.stores.find? (fun t => t.id == s.id && t.left.isNone) with
  | some t =>
    have ht := List.mem_of_find?_eq_some hf
    have hp := List.find?_some hf
    simp only [Bool.and_eq_true, beq_iff_eq, Option.isNone_iff_eq_none] at hp
    have : t = s := h.one t ht s hs hp.1
    subst this; rw [ite_eq_left hp.2]
  | none =>
    rw [List.find?_eq_none] at hf
    have := hf s hs
    simp only [beq_self_eq_true, Bool.true_and, Option.isNone_iff_eq_none] at this
    rw [ite_eq_right this]

theorem Inv.step {w w' : World} (h : Inv w) (hs : Step w w') : Inv w' := by
  cases hs with
  | leave name => exact h.relabel _ (leave_same name w.records)
  | back name => exact h.relabel _ (back_same name w.records)
  | add name hn =>
    have sub : ∀ s, s ∈ w.stores.filter (fun s => s.name != name) → s ∈ w.stores :=
      fun s hs => (List.mem_filter.mp hs).1
    have old : ∀ s ∈ w.stores, s.id ≠ w.next := fun s hs he => Nat.lt_irrefl _ (he ▸ h.used s hs)
    refine ⟨?_, ?_, ?_, ?_, ?_⟩
    · intro s hs
      rcases List.mem_cons.mp hs with rfl | hs
      · exact Nat.lt_succ_self _
      · exact Nat.lt_succ_of_lt (h.used s (sub s hs))
    · intro s hs t ht he
      rcases List.mem_cons.mp hs with rfl | hs <;> rcases List.mem_cons.mp ht with rfl | ht
      · rfl
      · exact absurd he.symm (old t (sub t ht))
      · exact absurd he (old s (sub s hs))
      · exact h.one s (sub s hs) t (sub t ht) he
    · exact fun i hi => h.free i (Nat.le_of_succ_le hi)
    · intro s hs
      rcases List.mem_cons.mp hs with rfl | hs
      · exact .inl (h.free _ (Nat.le_refl _)).1
      · exact h.own s (sub s hs)
    · intro s hs
      rcases List.mem_cons.mp hs with rfl | hs
      · show (if w.next = w.next then w.records else _) + w.seen w.next = w.records
        rw [(h.free _ (Nat.le_refl _)).2]; simp
      · show (if s.id = w.next then w.records else w.since s.id) + w.seen s.id = _
        rw [ite_eq_right (old s (sub s hs))]; exact h.complete s (sub s hs)
  | process wrote =>
    refine ⟨h.used, h.one, ?_, ?_, ?_⟩
    · intro i hi
      have hi : w.next ≤ i := hi
      have hf : w.active i = none := by
        unfold World.active; rw [List.find?_eq_none]; intro s hs hc
        simp only [Bool.and_eq_true, beq_iff_eq] at hc
        have := h.used s hs; omega
      constructor
      · show w.write wrote i = none
        rw [World.write, hf]; exact (h.free i hi).1
      · show w.see i = 0
        rw [World.see, hf]; exact (h.free i hi).2
    · intro s hs
      have ha := h.active hs
      show w.write wrote s.id = none ∨ w.write wrote s.id = some s.name
      unfold World.write
      by_cases hl : s.left = none
      · rw [ha, ite_eq_left hl]
        cases hw : wrote s.id with
        | true => exact .inr rfl
        | false => exact h.own s hs
      · rw [ha, ite_eq_right hl]; exact h.own s hs
    · intro s hs
      have ha := h.active hs
      have hc := h.complete s hs
      show w.since s.id + w.see s.id = s.left.getD (w.records + 1)
      unfold World.see
      by_cases hl : s.left = none
      · rw [ha, ite_eq_left hl]
        rw [hl] at hc ⊢
        have hc : w.since s.id + w.seen s.id = w.records := hc
        show w.since s.id + (w.seen s.id + 1) = w.records + 1
        omega
      · rw [ha, ite_eq_right hl]
        cases hr : s.left with
        | none => exact absurd hr hl
        | some r => rw [hr] at hc; exact hc

theorem Reachable.inv {w : World} (h : Reachable w) : Inv w := by
  induction h with
  | initial =>
    exact ⟨fun _ h => (by cases h), fun _ h => (by cases h), fun _ _ => ⟨rfl, rfl⟩, fun _ h => (by cases h),
      fun _ h => by cases h⟩
  | step _ hs ih => exact ih.step hs

/-- **No store sees data of another one**, whatever versions have run. -/
theorem own_data {w : World} (h : Reachable w) {s : Store} (hs : s ∈ w.stores) :
    w.data s.id = none ∨ w.data s.id = some s.name := h.inv.own _ hs

/-- **No gaps.** A store of the current version has seen every record since it was added. -/
theorem complete_since_added {w : World} (h : Reachable w) {s : Store} (hs : s ∈ w.stores) (hl : s.left = none) :
    w.since s.id + w.seen s.id = w.records := by
  have := h.inv.complete _ hs
  rwa [hl] at this

/-- **Nothing is lost for nothing.** If a version without a store has processed no record, the store can go on
with its ID and its data. -/
theorem nothing_lost {w : World} {s : Store} (hs : s ∈ w.stores) (hl : s.left = some w.records) :
    ∃ w', Step w w' ∧ { s with left := none } ∈ w'.stores ∧ w'.data = w.data := by
  refine ⟨_, .back w s.name, List.mem_map.mpr ⟨s, hs, ?_⟩, rfl⟩
  unfold back; rw [ite_eq_left ⟨rfl, hl⟩]

/-- A store that is added is empty, also if there was one with this name before. -/
theorem starts_empty {w : World} (h : Reachable w) : w.data w.next = none ∧ w.seen w.next = 0 :=
  h.inv.free _ (Nat.le_refl _)

/-! ## One list for the application

The first version had one list that every instance reads when it starts, and writes back. With two instances of
different versions at the same time, both take the same ID. -/

/-- What an instance does with the list that it has read. -/
def assign (list : Nat × List (String × Nat)) (name : String) : Nat × List (String × Nat) :=
  match list.2.find? fun s => s.1 == name with
  | some _ => list
  | none => (list.1 + 1, (name, list.1) :: list.2)

theorem global_ids_mix_up_stores : ∃ (list : Nat × List (String × Nat)) (a b : String), a ≠ b ∧
    ∃ id, (a, id) ∈ (assign list a).2 ∧ (b, id) ∈ (assign list b).2 :=
  ⟨(1, []), "a", "b", by decide, 1, by decide, by decide⟩

end KStreams.Stores
