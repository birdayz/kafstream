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

/-! ## Records without a partner (J-11)

The task notes for each record whether it has a partner. When it is certain that none can come any more, it sends those
without one, and forgets the note. -/

structure Alone where
  now : Nat
  /-- Records that can still get a partner, and whether they have one. -/
  waiting : List (Rec × Bool)
  /-- Sent without a partner. -/
  sent : List Rec
  /-- Ghost: all records that were not late. -/
  all : List Rec

section
variable (d grace : Nat)

def certain (now : Nat) (r : Rec) : Bool := decide (r.timestamp + d + grace < now)

def hasPartner (l : List Rec) (r : Rec) : Bool := l.any (matches' d r)

def aloneStep (s : Alone) : Event → Alone
  | .time t =>
    let now := max s.now t
    { s with
      now
      waiting := s.waiting.filter fun x => !certain d grace now x.1
      sent := s.sent ++ (s.waiting.filter fun x => certain d grace now x.1 && !x.2).map Prod.fst }
  | .record r =>
    if late grace s.now r then s
    else { s with
      waiting := (s.waiting.map fun x => (x.1, x.2 || matches' d r x.1)) ++
        [(r, s.waiting.any fun x => matches' d r x.1)]
      all := s.all ++ [r] }

def aloneRun (events : List Event) : Alone := events.foldl (aloneStep d grace) ⟨0, [], [], []⟩
end

theorem matches_symm {a b : Rec} (h : matches' d a b = true) : matches' d b a = true := by
  simp only [matches', Bool.and_eq_true, decide_eq_true_eq, bne_iff_ne] at h ⊢
  exact ⟨⟨fun e => h.1.1 e.symm, h.2⟩, h.1.2⟩

theorem not_self (r : Rec) : matches' d r r = false := by simp [matches']

structure Good (s : Alone) : Prop where
  waiting : s.waiting = (s.all.filter fun r => !certain d grace s.now r).map fun r => (r, hasPartner d s.all r)
  sent : s.sent.Perm (s.all.filter fun r => certain d grace s.now r && !hasPartner d s.all r)

theorem partner_of_a_new_one {now : Nat} {r x : Rec} (hr : late grace now r = false) (hx : certain d grace now x = true) :
    matches' d x r = false := by
  cases h : matches' d x r with
  | false => rfl
  | true =>
    simp only [matches', Bool.and_eq_true, decide_eq_true_eq] at h
    simp only [late, decide_eq_false_iff_not] at hr
    simp only [certain, decide_eq_true_eq] at hx
    omega

theorem hasPartner_append (l : List Rec) (r x : Rec) :
    hasPartner d (l ++ [r]) x = (hasPartner d l x || matches' d x r) := by simp [hasPartner]

theorem alone_good (events : List Event) : Good (d := d) (grace := grace) (aloneRun d grace events) := by
  suffices h : ∀ s : Alone, Good (d := d) (grace := grace) s →
      Good (d := d) (grace := grace) (events.foldl (aloneStep d grace) s) from h _ ⟨rfl, .refl _⟩
  induction events with
  | nil => exact fun _ h => h
  | cons e es ih =>
    intro s h
    refine ih _ ?_
    cases e with
    | time t =>
      have mono : ∀ r, certain d grace s.now r = true → certain d grace (max s.now t) r = true := by
        intro r hr
        simp only [certain, decide_eq_true_eq] at hr ⊢
        exact Nat.lt_of_lt_of_le hr (Nat.le_max_left ..)
      refine ⟨?_, ?_⟩
      · show s.waiting.filter _ = _
        rw [h.waiting, List.filter_map, List.filter_filter]
        congr 2
        funext r
        show (!certain d grace (max s.now t) r && !certain d grace s.now r) = !certain d grace (max s.now t) r
        cases h1 : certain d grace s.now r with
        | false => simp
        | true => simp [mono r h1]
      · show (s.sent ++ _).Perm _
        rw [h.waiting]
        refine (h.sent.append_right _).trans ?_
        rw [List.filter_map, List.map_map, List.filter_filter]
        have : (s.all.filter fun r => certain d grace (max s.now t) r && !hasPartner d s.all r).Perm
            ((s.all.filter fun r => certain d grace s.now r && !hasPartner d s.all r) ++
              s.all.filter fun r => (certain d grace (max s.now t) r && !hasPartner d s.all r) &&
                !certain d grace s.now r) := by
          have split := (List.filter_append_perm (certain d grace s.now)
            (s.all.filter fun r => certain d grace (max s.now t) r && !hasPartner d s.all r)).symm
          refine split.trans ?_
          rw [List.filter_filter, List.filter_filter]
          refine List.Perm.of_eq ?_
          congr 1
          · congr 1
            funext r
            cases h1 : certain d grace s.now r with
            | false => simp
            | true => simp [mono r h1]
          · congr 1
            funext r
            exact Bool.and_comm _ _
        refine List.Perm.trans ?_ this.symm
        refine List.Perm.append_left _ (List.Perm.of_eq ?_)
        show List.map (fun r => r) _ = _
        rw [List.map_id']
        rfl
    | record r =>
      simp only [aloneStep]
      split
      · exact h
      · rename_i hl
        have hl : late grace s.now r = false := by simpa using hl
        have hc : certain d grace s.now r = false := by
          simp only [late, decide_eq_false_iff_not] at hl
          simp only [certain, decide_eq_false_iff_not]
          omega
        refine ⟨?_, ?_⟩
        · show (s.waiting.map _) ++ [_] = _
          rw [List.filter_append, List.map_append, h.waiting, List.map_map]
          congr 1
          · refine List.map_congr_left fun x _ => ?_
            show (x, hasPartner d s.all x || matches' d r x) = (x, _)
            rw [hasPartner_append]
            congr 2
            cases h1 : matches' d r x with
            | true => exact (matches_symm h1).symm
            | false =>
              cases h2 : matches' d x r with
              | false => rfl
              | true => rw [matches_symm h2] at h1; cases h1
          · rw [List.filter_cons_of_pos (by simp [hc]), List.filter_nil, List.map_cons, List.map_nil]
            show [(r, _)] = [(r, _)]
            congr 2
            rw [hasPartner_append, not_self, Bool.or_false]
            -- Those that are not waiting any more cannot be its partner.
            simp only [hasPartner, List.any_map]
            rw [Bool.eq_iff_iff, List.any_eq_true, List.any_eq_true]
            constructor
            · rintro ⟨x, hx, hm⟩
              exact ⟨x, (List.mem_filter.mp hx).1, hm⟩
            · rintro ⟨x, hx, hm⟩
              refine ⟨x, List.mem_filter.mpr ⟨hx, ?_⟩, hm⟩
              cases h1 : certain d grace s.now x with
              | false => rfl
              | true => have := matches_symm hm; rw [partner_of_a_new_one hl h1] at this; cases this
        · show s.sent.Perm _
          rw [List.filter_append, List.filter_cons_of_neg (by simp [hc]), List.filter_nil, List.append_nil]
          refine h.sent.trans (List.Perm.of_eq (List.filter_congr fun x _ => ?_))
          cases h1 : certain d grace s.now x with
          | false => rfl
          | true => rw [hasPartner_append, partner_of_a_new_one hl h1, Bool.or_false]

/-- **Each record without a partner is sent once, when it is certain that none will come, and no other is.** -/
theorem alone_once (events : List Event) :
    let s := aloneRun d grace events
    s.sent.Perm (s.all.filter fun r => certain d grace s.now r && !hasPartner d s.all r) :=
  (alone_good events).sent

end KStreams.Join
