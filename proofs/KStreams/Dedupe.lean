/-!
# Dropping what came twice (A-34)

About one key and one ID. The task knows when it saw the last one that it let pass, and forgets that at any time after it
is too old.
-/

namespace KStreams.Dedupe

inductive Event
  /-- A record with the time `own` comes when the time of the task is `now`. -/
  | record (now own : Nat)
  | forget (now : Nat)

structure State where
  seen : Option Nat
  /-- When those that passed count from, the newest one first, and when others were dropped. -/
  passed : List Nat
  dropped : List Nat

variable (keep : Nat)

def isOld (now : Nat) : Option Nat → Bool
  | none => true
  | some t => decide (t + keep ≤ now)

def step (s : State) : Event → State
  | .record now own =>
    if isOld keep now s.seen then { s with seen := some (max now own), passed := max now own :: s.passed }
    else { s with dropped := now :: s.dropped }
  | .forget now => if isOld keep now s.seen then { s with seen := none } else s

/-- What the rule says, without forgetting anything: only the last one that passed counts. -/
def spec (s : List Nat × List Nat) : Event → List Nat × List Nat
  | .record now own => if isOld keep now s.1.head? then (max now own :: s.1, s.2) else (s.1, now :: s.2)
  | .forget _ => s

/-- The times of the events. The time of a task never goes back. -/
def timeOf : Event → Nat
  | .record now _ | .forget now => now

theorem same (events : List Event) (sorted : (events.map timeOf).Pairwise (· ≤ ·)) :
    let s := events.foldl (step keep) ⟨none, [], []⟩
    (s.passed, s.dropped) = events.foldl (spec keep) ([], []) := by
  suffices h : ∀ (s : State) (low : Nat), (∀ e ∈ events, low ≤ timeOf e) →
      (s.seen = s.passed.head? ∨ s.seen = none ∧ isOld keep low s.passed.head? = true) →
      let r := events.foldl (step keep) s
      (r.passed, r.dropped) = events.foldl (spec keep) (s.passed, s.dropped) from
    h ⟨none, [], []⟩ 0 (fun _ _ => Nat.zero_le _) (.inl rfl)
  induction events with
  | nil => intro s low _ _; rfl
  | cons e es ih =>
    intro s low hlow h
    obtain ⟨h1, h2⟩ := List.pairwise_cons.mp sorted
    have hes : ∀ x ∈ es, timeOf e ≤ timeOf x := fun x hx => h1 _ (List.mem_map.mpr ⟨x, hx, rfl⟩)
    have hle : low ≤ timeOf e := hlow e (List.mem_cons_self ..)
    have later : ∀ (o : Option Nat) (a b : Nat), a ≤ b → isOld keep a o = true → isOld keep b o = true := by
      intro o a b hab ho
      cases o with
      | none => rfl
      | some t => simp only [isOld, decide_eq_true_eq] at ho ⊢; omega
    cases e with
    | record now own =>
      have eq : isOld keep now s.seen = isOld keep now s.passed.head? := by
        rcases h with h | ⟨hn, ho⟩
        · rw [h]
        · rw [hn, later _ low now hle ho]; rfl
      simp only [List.foldl_cons, step, spec, ← eq]
      split
      · exact ih h2 _ now hes (.inl rfl)
      · rename_i hf
        refine ih h2 _ now hes ?_
        rcases h with h | ⟨hn, _⟩
        · exact .inl h
        · rw [hn] at hf; exact absurd rfl hf
    | forget now =>
      simp only [List.foldl_cons, step, spec]
      split
      · rename_i ho
        refine ih h2 _ now hes (.inr ⟨rfl, ?_⟩)
        rcases h with h | ⟨_, h⟩
        · rw [← h]; exact ho
        · exact later _ low now hle h
      · refine ih h2 _ now hes ?_
        rcases h with h | ⟨hn, h⟩
        · exact .inl h
        · exact .inr ⟨hn, later _ low now hle h⟩

/-- **It does not matter when the task forgets**: the same records pass as if it never did. -/
theorem forgetting_changes_nothing (a b : List Event) (ha : (a.map timeOf).Pairwise (· ≤ ·))
    (hb : (b.map timeOf).Pairwise (· ≤ ·))
    (h : a.foldl (spec keep) ([], []) = b.foldl (spec keep) ([], [])) :
    (a.foldl (step keep) ⟨none, [], []⟩).passed = (b.foldl (step keep) ⟨none, [], []⟩).passed := by
  have h1 := same keep a ha
  have h2 := same keep b hb
  rw [h] at h1
  exact congrArg Prod.fst (h1.trans h2.symm)

/-- **Of those that pass, two are never closer than `keep`.** -/
theorem far_apart (events : List Event) : (events.foldl (spec keep) ([], [])).1.Pairwise fun a b => b + keep ≤ a := by
  suffices h : ∀ s : List Nat × List Nat, s.1.Pairwise (fun a b => b + keep ≤ a) →
      (events.foldl (spec keep) s).1.Pairwise fun a b => b + keep ≤ a from h _ List.Pairwise.nil
  induction events with
  | nil => exact fun _ h => h
  | cons e es ih =>
    intro s h
    refine ih _ ?_
    cases e with
    | forget _ => exact h
    | record now own =>
      simp only [spec]
      split
      · rename_i ho
        refine List.pairwise_cons.mpr ⟨fun x hx => ?_, h⟩
        obtain ⟨l, _⟩ := s
        cases l with
        | nil => cases hx
        | cons first rest =>
          simp only [List.head?_cons, isOld, decide_eq_true_eq] at ho
          rcases List.mem_cons.mp hx with rfl | hx
          · exact Nat.le_trans ho (Nat.le_max_left ..)
          · have := (List.pairwise_cons.mp h).1 x hx
            have := Nat.le_max_left now own
            omega
      · exact h

end KStreams.Dedupe
