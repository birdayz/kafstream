/-!
# Joins of two streams

`join_within` from `docs/spec/07-joins.md`: all pairs with the same key whose times are at most `d` apart. This is
about one key. The task forgets records after some time, and must not lose pairs by that.
-/

namespace KStreams.Join

structure Rec where
  left : Bool
  timestamp : Nat
  /-- Tells records apart that are otherwise the same. -/
  id : Nat
  deriving DecidableEq

inductive Event
  | record (r : Rec)
  /-- The time of the task moves on. -/
  | time (t : Nat)

structure State where
  now : Nat
  kept : List Rec
  output : List (Rec × Rec)

section
variable (d grace : Nat)

def matches' (a b : Rec) : Bool :=
  a.left != b.left && decide (a.timestamp ≤ b.timestamp + d) && decide (b.timestamp ≤ a.timestamp + d)

/-- What the task does. `late` tells which records it drops (J-10). -/
def step (late : Nat → Rec → Bool) (s : State) : Event → State
  | .time t =>
    let now := max s.now t
    { s with now, kept := s.kept.filter fun r => decide (now ≤ r.timestamp + d + grace) }
  | .record r =>
    if late s.now r then s
    else { s with
      kept := s.kept ++ [r]
      output := s.output ++ (s.kept.filter (matches' d r)).map (·, r) }

/-- A record is late if the time of the task is more than the grace period past it. -/
def late (now : Nat) (r : Rec) : Bool := decide (r.timestamp + grace < now)

def run (events : List Event) : State := events.foldl (step d grace (late grace)) ⟨0, [], []⟩

/-- The records that were not late, in order. -/
def accepted : List Event → Nat → List Rec
  | [], _ => []
  | .time t :: es, now => accepted es (max now t)
  | .record r :: es, now => if late grace now r then accepted es now else r :: accepted es now

/-- All pairs that belong together, by looking at everything. The specification. -/
def pairs (l : List Rec) : List (Rec × Rec) :=
  (l.foldl (fun (s : List Rec × List (Rec × Rec)) r =>
    (s.1 ++ [r], s.2 ++ (s.1.filter (matches' d r)).map (·, r))) ([], [])).2
end

variable {d grace : Nat}

theorem run_from (events : List Event) (s : State) (all : List Rec) (out : List (Rec × Rec))
    (hk : s.kept = all.filter fun r => decide (s.now ≤ r.timestamp + d + grace)) (ho : s.output = out) :
    (events.foldl (step d grace (late grace)) s).output =
      ((accepted grace events s.now).foldl (fun (s : List Rec × List (Rec × Rec)) r =>
        (s.1 ++ [r], s.2 ++ (s.1.filter (matches' d r)).map (·, r))) (all, out)).2 := by
  induction events generalizing s all out with
  | nil => exact ho
  | cons e es ih =>
    cases e with
    | time t =>
      refine ih _ all out ?_ ho
      show (s.kept.filter _) = _
      rw [hk, List.filter_filter]
      congr 1
      funext r
      show (decide (max s.now t ≤ _) && decide (s.now ≤ _)) = decide (max s.now t ≤ _)
      by_cases h : max s.now t ≤ r.timestamp + d + grace
      · have : s.now ≤ r.timestamp + d + grace := Nat.le_trans (Nat.le_max_left _ _) h
        simp [h, this]
      · simp [h]
    | record r =>
      by_cases hl : late grace s.now r = true
      · have h1 : step d grace (late grace) s (.record r) = s := by simp [step, hl]
        have h2 : accepted grace (.record r :: es) s.now = accepted grace es s.now := by simp [accepted, hl]
        rw [List.foldl_cons, h1, h2]
        exact ih s all out hk ho
      · have hin : s.now ≤ r.timestamp + grace := by simpa [late] using hl
        have h2 : accepted grace (.record r :: es) s.now = r :: accepted grace es s.now := by simp [accepted, hl]
        -- Every partner of a record that is not late is still there.
        have same : s.kept.filter (matches' d r) = all.filter (matches' d r) := by
          rw [hk, List.filter_filter]
          congr 1
          funext x
          by_cases hm : matches' d r x = true
          · have hx : r.timestamp ≤ x.timestamp + d := by
              simp only [matches', Bool.and_eq_true, decide_eq_true_eq] at hm; exact hm.1.2
            have : s.now ≤ x.timestamp + d + grace := by omega
            simp [this]
          · simp [hm]
        rw [List.foldl_cons, h2, List.foldl_cons]
        have h1 : step d grace (late grace) s (.record r) =
            { s with kept := s.kept ++ [r], output := s.output ++ (s.kept.filter (matches' d r)).map (·, r) } := by
          simp [step, hl]
        rw [h1]
        refine ih _ (all ++ [r]) _ ?_ ?_
        · show s.kept ++ [r] = _
          have : s.now ≤ r.timestamp + d + grace := by omega
          rw [List.filter_append, ← hk]
          simp [this]
        · show s.output ++ _ = _
          rw [ho, same]

/-- **No pair is lost by forgetting.** The output is that of a join that keeps everything forever, for the records
that were not late. -/
theorem complete (events : List Event) : (run d grace events).output = pairs d (accepted grace events 0) :=
  run_from events ⟨0, [], []⟩ [] [] rfl rfl

theorem mem_pairs_from (l all : List Rec) (out : List (Rec × Rec)) (a b : Rec) :
    (a, b) ∈ (l.foldl (fun (s : List Rec × List (Rec × Rec)) r =>
        (s.1 ++ [r], s.2 ++ (s.1.filter (matches' d r)).map (·, r))) (all, out)).2 ↔
      (a, b) ∈ out ∨ ∃ before after, l = before ++ b :: after ∧ a ∈ all ++ before ∧ matches' d b a = true := by
  induction l generalizing all out with
  | nil => simp
  | cons r l ih =>
    rw [List.foldl_cons, ih]
    constructor
    · rintro (h | ⟨before, after, rfl, ha, hm⟩)
      · rcases List.mem_append.mp h with h | h
        · exact .inl h
        · obtain ⟨x, hx, he⟩ := List.mem_map.mp h
          cases he
          obtain ⟨h1, h2⟩ := List.mem_filter.mp hx
          exact .inr ⟨[], l, rfl, by simpa using h1, h2⟩
      · exact .inr ⟨r :: before, after, rfl, by simpa using ha, hm⟩
    · rintro (h | ⟨before, after, he, ha, hm⟩)
      · exact .inl (List.mem_append_left _ h)
      · cases before with
        | nil =>
          cases he
          refine .inl (List.mem_append_right _ (List.mem_map.mpr ⟨a, List.mem_filter.mpr ⟨?_, hm⟩, rfl⟩))
          simpa using ha
        | cons x before =>
          cases he
          exact .inr ⟨before, after, rfl, by simpa using ha, hm⟩

/-- What the pairs are: a record, and one that came before it, from the other side and near in time. -/
theorem mem_pairs (l : List Rec) (a b : Rec) :
    (a, b) ∈ pairs d l ↔ ∃ before after, l = before ++ b :: after ∧ a ∈ before ∧ matches' d b a = true := by
  have h := mem_pairs_from (d := d) l [] [] a b
  simp only [List.nil_append, List.not_mem_nil, false_or] at h
  exact h

/-- If records only counted as late when they are forgotten, pairs would get lost. That was the first version of
J-10. -/
theorem other_lateness_loses_pairs : ∃ events : List Event,
    let kind := fun now (r : Rec) => decide (r.timestamp + 10 + 0 < now)
    let s := events.foldl (step 10 0 kind) ⟨0, [], []⟩
    ∃ a b : Rec, (.record a) ∈ events ∧ b ∈ s.kept ∧ matches' 10 b a = true ∧ s.output = [] := by
  let a : Rec := ⟨true, 0, 0⟩
  let b : Rec := ⟨false, 5, 1⟩
  refine ⟨[.record a, .time 12, .record b], a, b, ?_, ?_, ?_, ?_⟩
  · exact List.mem_cons_self ..
  all_goals decide

end KStreams.Join
