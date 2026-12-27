/-!
# Systems that only take items (O-24)

The items of a task are committed in Kafka, one after the other. Any number of owners send them, also old ones that wake
up, and never know whether an earlier attempt has worked. The position is in our own database. It only goes on when
everything before it was sent.
-/

namespace KStreams.LooseSink

variable {A : Type}

structure Sys (A : Type) where
  committed : List A
  /-- Everything before this will not be sent again by a new owner. -/
  position : Nat
  /-- What the system got: the number of the item, which makes the ID and the version, and the item. -/
  arrived : List (Nat × A)

inductive Step : Sys A → Sys A → Prop
  | commit (s new) : Step s { s with committed := s.committed ++ [new] }
  /-- An item arrives, now or again. -/
  | send (s i a) : s.committed[i]? = some a → Step s { s with arrived := s.arrived ++ [(i, a)] }
  | save (s n) : s.position ≤ n → (∀ i, s.position ≤ i → i < n → ∃ a, (i, a) ∈ s.arrived) →
    Step s { s with position := n }

inductive Reachable : Sys A → Prop
  | init : Reachable ⟨[], 0, []⟩
  | step {s t} : Reachable s → Step s t → Reachable t

structure Inv (s : Sys A) : Prop where
  real : ∀ x ∈ s.arrived, s.committed[x.1]? = some x.2
  before : ∀ i, i < s.position → ∃ a, (i, a) ∈ s.arrived

theorem inv {s : Sys A} (h : Reachable s) : Inv s := by
  induction h with
  | init => exact ⟨by simp, by simp⟩
  | step _ st ih =>
    cases st with
    | commit new =>
      refine ⟨fun x hx => ?_, ih.before⟩
      have h := ih.real x hx
      have := (List.getElem?_eq_some_iff.mp h).1
      show (_ ++ _)[x.1]? = _
      rw [List.getElem?_append_left this]
      exact h
    | send i a hi =>
      refine ⟨fun x hx => ?_, fun j hj => ?_⟩
      · rcases List.mem_append.mp hx with hx | hx
        · exact ih.real x hx
        · simp only [List.mem_singleton] at hx
          subst hx
          exact hi
      · obtain ⟨b, hb⟩ := ih.before j hj
        exact ⟨b, List.mem_append_left _ hb⟩
    | save n _ hall =>
      refine ⟨ih.real, fun i hi => ?_⟩
      by_cases hp : i < Sys.position ‹_›
      · exact ih.before i hp
      · exact hall i (Nat.not_lt.mp hp) hi

/-- **Nothing is lost**: whatever is not sent again has arrived, as it was committed. -/
theorem at_least_once {s : Sys A} (h : Reachable s) {i : Nat} (hi : i < s.position) :
    ∃ a, s.committed[i]? = some a ∧ (i, a) ∈ s.arrived := by
  obtain ⟨a, ha⟩ := (inv h).before i hi
  exact ⟨a, (inv h).real _ ha, ha⟩

/-- **An ID always stands for the same item.** So a system that ignores those that it knows has each item once. -/
theorem same_id_same_item {s : Sys A} (h : Reachable s) {i : Nat} {a b : A} (ha : (i, a) ∈ s.arrived)
    (hb : (i, b) ∈ s.arrived) : a = b := by
  have h1 := (inv h).real _ ha
  have h2 := (inv h).real _ hb
  simp only at h1 h2
  rw [h1] at h2
  exact Option.some.inj h2

/-- A database that replaces a row only by one with a higher version. -/
def replace (old : Option (Nat × A)) (x : Nat × A) : Option (Nat × A) :=
  match old with
  | none => some x
  | some o => if o.1 < x.1 then some x else some o

def newest (l : List (Nat × A)) : Option (Nat × A) := l.foldl replace none

theorem newest_is_highest (l : List (Nat × A)) :
    (∀ x ∈ l, ∃ o, newest l = some o ∧ x.1 ≤ o.1) ∧ ∀ o, newest l = some o → o ∈ l := by
  suffices h : ∀ (l before : List (Nat × A)) (old : Option (Nat × A)),
      ((∀ x ∈ before, ∃ o, old = some o ∧ x.1 ≤ o.1) ∧ ∀ o, old = some o → o ∈ before) →
      let new := l.foldl replace old
      (∀ x ∈ before ++ l, ∃ o, new = some o ∧ x.1 ≤ o.1) ∧ ∀ o, new = some o → o ∈ before ++ l by
    simpa [newest] using h l [] none (by simp)
  intro l
  induction l with
  | nil => intro b old h; simpa using h
  | cons x l ih =>
    intro b old h
    have := ih (b ++ [x]) (replace old x) ?_
    · simpa using this
    · cases old with
      | none =>
        have hb : b = [] := by
          cases b with
          | nil => rfl
          | cons y ys => obtain ⟨o, ho, _⟩ := h.1 y (List.mem_cons_self ..); cases ho
        subst hb
        simp [replace]
      | some o =>
        have hm := h.2 o rfl
        have hle : ∀ y ∈ b, y.1 ≤ o.1 := by
          intro y hy
          obtain ⟨p, hp, hle⟩ := h.1 y hy
          cases hp
          exact hle
        by_cases hlt : o.1 < x.1
        · simp only [replace, hlt, ite_true]
          refine ⟨fun y hy => ⟨x, rfl, ?_⟩, fun p hp => ?_⟩
          · rcases List.mem_append.mp hy with hy | hy
            · have := hle y hy; omega
            · simp only [List.mem_singleton] at hy; subst hy; exact Nat.le_refl _
          · cases hp; simp
        · simp only [replace, hlt, ite_false]
          refine ⟨fun y hy => ⟨o, rfl, ?_⟩, fun p hp => ?_⟩
          · rcases List.mem_append.mp hy with hy | hy
            · exact hle y hy
            · simp only [List.mem_singleton] at hy; subst hy; omega
          · cases hp; exact List.mem_append_left _ hm

/-- **A row ends up with the last value of its key**, whatever came twice and late: if everything has arrived, the one
with the highest version is the last that was committed. -/
theorem last_value_wins {s : Sys A} (h : Reachable s) (all : s.position = s.committed.length)
    (some_item : s.committed ≠ []) :
    ∃ o, newest s.arrived = some o ∧ s.committed[s.committed.length - 1]? = some o.2 := by
  have hpos : 0 < s.committed.length := List.length_pos_iff.mpr some_item
  obtain ⟨a, ha, harr⟩ := at_least_once h (i := s.committed.length - 1) (by omega)
  obtain ⟨o, ho, hle⟩ := (newest_is_highest s.arrived).1 _ harr
  have hreal := (inv h).real o ((newest_is_highest s.arrived).2 o ho)
  have hlt := (List.getElem?_eq_some_iff.mp hreal).1
  simp only at hle
  have : o.1 = s.committed.length - 1 := by omega
  exact ⟨o, ho, this ▸ hreal⟩

end KStreams.LooseSink
