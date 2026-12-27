/-!
# The order of several sources (T-6)

A source is the list of the times of its records that are available. The next record is one with the lowest time among
the first ones of all sources. How ties are resolved does not matter here, so any of them is allowed.
-/

namespace KStreams.Merge

/-- Processes the first record of the source `i`, if no other source has an older one. The trace has sources and times. -/
inductive Step : List (List Nat) × List (Nat × Nat) → List (List Nat) × List (Nat × Nat) → Prop
  | take (ss out i t rest) : ss[i]? = some (t :: rest) →
    (∀ s ∈ ss, ∀ h ∈ s.head?, t ≤ h) →
    Step (ss, out) (ss.set i rest, out ++ [(i, t)])

inductive Run : List (List Nat) × List (Nat × Nat) → List (List Nat) × List (Nat × Nat) → Prop
  | refl (a) : Run a a
  | step {a b c} : Run a b → Step b c → Run a c

def Sorted (l : List Nat) : Prop := l.Pairwise (· ≤ ·)

theorem mem_set {ss : List (List Nat)} {i : Nat} {rest s : List Nat} (hs : s ∈ ss.set i rest) : s ∈ ss ∨ s = rest := by
  rcases List.mem_or_eq_of_mem_set hs with h | h
  · exact .inl h
  · exact .inr h

/-- What holds all the time: everything that is left is at least as late as what was processed. -/
structure Good (a : List (List Nat) × List (Nat × Nat)) : Prop where
  sources : ∀ s ∈ a.1, Sorted s
  done : Sorted (a.2.map Prod.snd)
  later : ∀ x ∈ a.2, ∀ s ∈ a.1, ∀ t ∈ s, x.2 ≤ t

theorem step_good {a b : List (List Nat) × List (Nat × Nat)} (h : Good a) (st : Step a b) : Good b := by
  cases st with
  | take ss out i t rest hi hmin =>
    have hm : t :: rest ∈ ss := List.mem_of_getElem? hi
    have hsorted := h.sources _ hm
    have hrest : Sorted rest := (List.pairwise_cons.mp hsorted).2
    have hbelow : ∀ x ∈ rest, t ≤ x := (List.pairwise_cons.mp hsorted).1
    refine ⟨?_, ?_, ?_⟩
    · intro s hs
      rcases mem_set hs with hs | rfl
      · exact h.sources s hs
      · exact hrest
    · show Sorted ((out ++ [(i, t)]).map Prod.snd)
      rw [List.map_append]
      refine List.pairwise_append.mpr ⟨h.done, by simp, ?_⟩
      intro x hx y hy
      obtain ⟨e, he, rfl⟩ := List.mem_map.mp hx
      simp only [List.map_cons, List.map_nil, List.mem_singleton] at hy
      subst hy
      exact h.later e he _ hm _ (List.mem_cons_self ..)
    · intro x hx s hs u hu
      rcases List.mem_append.mp hx with old | new
      · rcases mem_set hs with hs | rfl
        · exact h.later x old s hs u hu
        · exact h.later x old _ hm u (List.mem_cons_of_mem _ hu)
      · simp only [List.mem_singleton] at new
        subst new
        rcases mem_set hs with hs | rfl
        · cases s with
          | nil => cases hu
          | cons first more =>
            have h1 : t ≤ first := hmin _ hs first rfl
            rcases List.mem_cons.mp hu with rfl | hu
            · exact h1
            · exact Nat.le_trans h1 ((List.pairwise_cons.mp (h.sources _ hs)).1 u hu)
        · exact hbelow u hu

/-- **Everything that is available together is processed in the order of the times**, if each source has that order. -/
theorem in_order {ss : List (List Nat)} {b : List (List Nat) × List (Nat × Nat)} (sorted : ∀ s ∈ ss, Sorted s)
    (h : Run (ss, []) b) : Sorted (b.2.map Prod.snd) := by
  suffices good : ∀ a, Good a → Run a b → Good b from
    (good (ss, []) ⟨sorted, List.Pairwise.nil, by simp⟩ h).done
  intro a ha hr
  clear h
  induction hr with
  | refl => exact ha
  | step _ st ih => exact step_good ih st

/-- What was processed of a source, and then what is left. -/
def history (a : List (List Nat) × List (Nat × Nat)) (i : Nat) : List Nat :=
  (a.2.filter fun x => x.1 == i).map Prod.snd ++ a.1[i]?.getD []

/-- **The order within a source never changes**, and nothing gets lost, also if its times are not in order. -/
theorem each_source_in_its_order {a b : List (List Nat) × List (Nat × Nat)} (h : Run a b) (i : Nat) :
    history b i = history a i := by
  induction h with
  | refl => rfl
  | step _ st ih =>
    rw [← ih]
    cases st with
    | take ss out j t rest hj hmin =>
      have hlen : j < ss.length := (List.getElem?_eq_some_iff.mp hj).1
      unfold history
      by_cases hij : j = i
      · subst hij
        have he := (List.getElem?_eq_some_iff.mp hj).2
        simp [List.filter_append, hlen, he]
      · simp [List.filter_append, hij]

/-- As long as there are records, one can be processed: a source without any holds up nobody. -/
theorem can_go_on {ss : List (List Nat)} (out : List (Nat × Nat)) (h : ∃ s ∈ ss, s ≠ []) :
    ∃ b, Step (ss, out) b := by
  have lowest : ∀ n, (∃ s ∈ ss, ∃ t ∈ s.head?, t ≤ n) →
      ∃ s ∈ ss, ∃ t ∈ s.head?, ∀ u ∈ ss, ∀ x ∈ u.head?, t ≤ x := by
    intro n
    induction n with
    | zero =>
      rintro ⟨s, hs, t, ht, hle⟩
      exact ⟨s, hs, t, ht, fun _ _ _ _ => by omega⟩
    | succ n ih =>
      rintro ⟨s, hs, t, ht, hle⟩
      by_cases hb : ∃ u ∈ ss, ∃ x ∈ u.head?, x < t
      · obtain ⟨u, hu, x, hx, hlt⟩ := hb
        exact ih ⟨u, hu, x, hx, by omega⟩
      · refine ⟨s, hs, t, ht, fun u hu x hx => ?_⟩
        exact Nat.le_of_not_lt fun hlt => hb ⟨u, hu, x, hx, hlt⟩
  obtain ⟨s, hs, hne⟩ := h
  obtain ⟨t, rest, rfl⟩ := List.exists_cons_of_ne_nil hne
  obtain ⟨s, hs, t, ht, hmin⟩ := lowest t ⟨_, hs, t, rfl, Nat.le_refl _⟩
  obtain ⟨i, hi⟩ := List.getElem?_of_mem hs
  cases s with
  | nil => cases ht
  | cons first rest =>
    cases ht
    exact ⟨_, .take ss out i t rest hi hmin⟩

/-- Records of all sources that are not later than `t`. -/
def upTo (t : Nat) (ss : List (List Nat)) : Nat := (ss.map fun s => s.countP fun x => decide (x ≤ t)).sum

/-- **No source waits forever.** While a record with the time `t` is the next one of its source, each step processes one
that is not later. So it is its turn after as many steps as there are such records, however many later ones there are. -/
theorem nobody_waits_forever {ss : List (List Nat)} {out : List (Nat × Nat)} {b : List (List Nat) × List (Nat × Nat)}
    (st : Step (ss, out) b) {s : List Nat} (hs : s ∈ ss) {t : Nat} (ht : s.head? = some t) :
    upTo t b.1 + 1 = upTo t ss := by
  cases st with
  | take _ _ i u rest hi hmin =>
    have hu : u ≤ t := hmin s hs t ht
    clear hmin hs ht
    unfold upTo
    induction ss generalizing i with
    | nil => simp at hi
    | cons first ss ih =>
      cases i with
      | zero =>
        simp only [List.getElem?_cons_zero, Option.some.injEq] at hi
        subst hi
        simp [List.set, hu]
        omega
      | succ i =>
        simp only [List.getElem?_cons_succ] at hi
        have := ih i hi
        simp only [List.set, List.map_cons, List.sum_cons] at this ⊢
        omega

end KStreams.Merge
