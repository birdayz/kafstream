/-!
# Windows (W-3 to W-10 and W-15)

First one window of one key: what `closed` sends, what the table shows, and that it does not matter when the
rounds of W-10 come to it. Then the time for the steps behind `closed`, and then sessions.
-/

namespace KStreams.Windows

/-! ## One window -/

inductive Event (R : Type)
  | time (t : Nat)
  | record (r : R)
  /-- A round comes to this window. That can take any time after its time is up. -/
  | close
  | delete
  /-- A checkpoint writes the current value to the outputs. -/
  | checkpoint

/-- `accepted` and `inTime` are ghosts: what the rules say, whatever the rounds do. -/
structure Window (R : Type) where
  now : Nat
  /-- The aggregate is a function of this. -/
  items : List R
  /-- Behind the cursor, or noted as closed early. -/
  done : Bool
  results : List (List R)
  shown : List R
  accepted : List R
  inTime : List R

section one
variable {R : Type} (due old : Nat)

/-- A window without records has no result. -/
def result (l : List R) : List (List R) := if l.isEmpty then [] else [l]

def Window.finish (w : Window R) : Window R :=
  if w.done then w else { w with done := true, results := w.results ++ result w.items }

/-- With `careful`, a late record first closes the window if no round has done that. -/
def step (careful : Bool) (w : Window R) : Event R → Window R
  | .time t => { w with now := max w.now t }
  | .record r =>
    if old ≤ w.now then w
    else
      let v := if careful && decide (due ≤ w.now) then w.finish else w
      { v with
        items := v.items ++ [r]
        accepted := w.accepted ++ [r]
        inTime := if w.now < due then w.inTime ++ [r] else w.inTime }
  | .close => if due ≤ w.now then w.finish else w
  | .delete =>
    if old ≤ w.now ∧ w.done then
      { w with items := [], shown := if w.items.isEmpty then w.shown else w.items }
    else w
  | .checkpoint => { w with shown := if w.items.isEmpty then w.shown else w.items }

def empty : Window R := ⟨0, [], false, [], [], [], []⟩

def run (events : List (Event R)) : Window R := events.foldl (step due old true) empty

structure Good (w : Window R) : Prop where
  waiting : w.done = false → w.results = [] ∧ w.accepted = w.inTime ∧ w.items = w.accepted
  done : w.done = true → due ≤ w.now ∧ w.results = result w.inTime
  items : w.items = w.accepted ∨ (w.items = [] ∧ old ≤ w.now ∧ w.shown = w.accepted)

theorem finish_good {w : Window R} (h : Good due old w) (hd : due ≤ w.now) : Good due old w.finish := by
  unfold Window.finish
  split
  · exact h
  · rename_i hf
    obtain ⟨h1, h2, h3⟩ := h.waiting (by simpa using hf)
    exact ⟨by simp, fun _ => ⟨hd, by simp [h1, h3, h2]⟩, h.items⟩

theorem finish_fields (w : Window R) : w.finish.now = w.now ∧ w.finish.items = w.items ∧
    w.finish.shown = w.shown ∧ w.finish.accepted = w.accepted ∧ w.finish.inTime = w.inTime ∧
    w.finish.done = true := by
  unfold Window.finish
  split <;> simp_all

theorem good (events : List (Event R)) : Good due old (run due old events) := by
  suffices h : ∀ w : Window R, Good due old w → Good due old (events.foldl (step due old true) w) from
    h _ ⟨fun _ => ⟨rfl, rfl, rfl⟩, by simp [empty], .inl rfl⟩
  induction events with
  | nil => exact fun _ h => h
  | cons e es ih =>
    intro w h
    refine ih _ ?_
    cases e with
    | time t =>
      refine ⟨h.waiting, fun hd => ⟨Nat.le_trans (h.done hd).1 (Nat.le_max_left ..), (h.done hd).2⟩, ?_⟩
      rcases h.items with hi | ⟨h1, h2, h3⟩
      · exact .inl hi
      · exact .inr ⟨h1, Nat.le_trans h2 (Nat.le_max_left ..), h3⟩
    | record r =>
      simp only [step]
      split
      · exact h
      · rename_i ho
        have hi : w.items = w.accepted := by
          rcases h.items with hi | ⟨_, h2, _⟩
          · exact hi
          · exact absurd h2 ho
        by_cases hd : due ≤ w.now
        · have hg := finish_good due old h hd
          obtain ⟨f1, f2, f3, f4, f5, f6⟩ := finish_fields w
          have hn : ¬ w.now < due := Nat.not_lt.mpr hd
          refine ⟨?_, ?_, .inl ?_⟩
          · simp [hd, f6]
          · intro _
            have := (hg.done f6).2
            simp [hd, hn, f1, this, f5]
          · simp [hd, f2, hi]
        · have hf : w.done = false := by
            cases hw : w.done with
            | false => rfl
            | true => exact absurd (h.done hw).1 hd
          obtain ⟨h1, h2, h3⟩ := h.waiting hf
          have hn : w.now < due := Nat.not_le.mp hd
          refine ⟨?_, ?_, .inl ?_⟩ <;> simp [hd, hn, h1, h2, h3, hf]
    | close =>
      simp only [step]
      split
      · rename_i hd; exact finish_good due old h hd
      · exact h
    | delete =>
      simp only [step]
      split
      · rename_i hc
        refine ⟨fun hf => ?_, h.done, ?_⟩
        · have := hc.2; simp_all
        · rcases h.items with hi | ⟨h1, h2, h3⟩
          · by_cases he : w.items.isEmpty
            · simp only [List.isEmpty_iff] at he
              exact .inl (by simp [← hi, he])
            · exact .inr ⟨rfl, hc.1, by rw [ite_eq_right he]; exact hi⟩
          · exact .inr ⟨rfl, hc.1, by simp [h1, h3]⟩
      · exact h
    | checkpoint =>
      refine ⟨h.waiting, h.done, ?_⟩
      rcases h.items with hi | ⟨h1, h2, h3⟩
      · exact .inl hi
      · exact .inr ⟨h1, h2, by simp [step, h1, h3]⟩

/-- **One result, with everything that came in time.** Before a round comes to the window there is none. -/
theorem closed_once (events : List (Event R)) :
    let w := run due old events
    w.results = if w.done then result w.inTime else [] := by
  intro w
  have h := good due old events
  cases hd : w.done with
  | false => have := (h.waiting hd).1; simpa using this
  | true => have := (h.done hd).2; simpa using this

/-- **The table has every record that is not too late**, also after the window was deleted. -/
theorem table_is_complete (events : List (Event R)) :
    (run due old (events ++ [.checkpoint])).shown = (run due old events).accepted ∨
      (run due old events).accepted = [] := by
  have h := good due old events
  have hs : run due old (events ++ [.checkpoint]) = step due old true (run due old events) .checkpoint := by
    simp [run, List.foldl_append]
  rw [hs]
  revert h
  generalize run due old events = w
  intro h
  simp only [step]
  rcases h.items with hi | ⟨h1, _, h3⟩
  · by_cases he : w.items.isEmpty
    · right; rw [← hi]; simpa using he
    · left; rw [ite_eq_right he]; exact hi
  · left; simp [h1, h3]

/-- Until the time has come, the state is there. -/
theorem not_deleted_early (events : List (Event R))
    (h : (run due old events).now < old) : (run due old events).items = (run due old events).accepted := by
  rcases (good due old events).items with hi | ⟨_, h2, _⟩
  · exact hi
  · omega

/-- What a user of the application can influence: records and time. -/
def Event.isInput : Event R → Bool
  | .time _ | .record _ => true
  | _ => false

theorem ghosts (careful : Bool) (events : List (Event R)) (v w : Window R)
    (h : v.now = w.now ∧ v.accepted = w.accepted ∧ v.inTime = w.inTime) :
    let a := events.foldl (step due old careful) v
    let b := (events.filter Event.isInput).foldl (step due old careful) w
    a.now = b.now ∧ a.accepted = b.accepted ∧ a.inTime = b.inTime := by
  induction events generalizing v w with
  | nil => exact h
  | cons e es ih =>
    obtain ⟨h1, h2, h3⟩ := h
    have fv := finish_fields v
    have fw := finish_fields w
    cases e with
    | time t => exact ih _ _ ⟨by simp [step, h1], h2, h3⟩
    | record r =>
      refine ih _ _ ?_
      simp only [step, h1]
      split
      · exact ⟨h1, h2, h3⟩
      · split <;> split <;> simp_all
    | close => exact ih _ _ (by simp only [step]; split <;> simp_all)
    | delete => exact ih _ _ (by simp only [step]; split <;> simp_all)
    | checkpoint => exact ih _ _ ⟨h1, h2, h3⟩

/-- **It does not matter how the work is spread.** With the same records and times, the result is the same, however
many rounds and checkpoints there were in between. -/
theorem rounds_do_not_matter (a b : List (Event R))
    (same : a.filter Event.isInput = b.filter Event.isInput)
    (ha : (run due old a).done) (hb : (run due old b).done) :
    (run due old a).results = (run due old b).results ∧ (run due old a).accepted = (run due old b).accepted := by
  have h1 := ghosts due old true a empty empty ⟨rfl, rfl, rfl⟩
  have h2 := ghosts due old true b empty empty ⟨rfl, rfl, rfl⟩
  rw [← same] at h2
  have c1 := closed_once due old a
  have c2 := closed_once due old b
  simp only [ha, hb, ite_true] at c1 c2
  exact ⟨by rw [c1, c2]; unfold run; rw [h1.2.2, h2.2.2], by unfold run; rw [h1.2.1, h2.2.1]⟩
end one

/-- Without closing it first, a late record gets into the result if the round is slow. -/
theorem careless_depends_on_rounds : ∃ a b : List (Event Nat),
    a.filter Event.isInput = b.filter Event.isInput ∧
    (a.foldl (step 10 20 false) empty).results = [[1]] ∧ (b.foldl (step 10 20 false) empty).results = [[1, 2]] :=
  ⟨[.record 1, .time 10, .close, .record 2], [.record 1, .time 10, .record 2, .close], by
    simp [Event.isInput, List.filter], by decide, by decide⟩

/-! ## The time behind `closed` (W-15)

The result of a window with the end `e` has the time `e - 1`, and comes at `e + wait` or later. -/

structure Gate where
  now : Nat
  /-- Ends of the windows that still have to send a result, in their order. -/
  waiting : List Nat
  /-- The last end in a round that was full. -/
  opened : Option Nat
  /-- Ghost: the highest time that steps behind it have seen. -/
  seen : Nat

namespace Gate
variable (wait : Nat)

/-- The time for the steps behind it. -/
def behind (g : Gate) : Nat :=
  match g.opened with
  | none => g.now - wait
  | some e => min (e - 1) (g.now - wait)

def look (g : Gate) : Gate := { g with seen := max g.seen (g.behind wait) }

/-- Closes up to `n` windows that are due, the first ones first. -/
def round (n : Nat) (g : Gate) : Gate :=
  let due := g.waiting.filter fun e => decide (e + wait ≤ g.now)
  { g with
    waiting := due.drop n ++ g.waiting.filter fun e => !decide (e + wait ≤ g.now)
    opened := if n ≤ due.length then (due.take n).getLast? else none }

inductive Step : Gate → Gate → Prop
  /-- A window gets its first record. If it is due already, it never has a result, see above. -/
  | add (g e) : 0 < e → g.now < e + wait → Step g { g with
      waiting := (g.waiting.filter fun x => decide (x ≤ e)) ++ e :: g.waiting.filter fun x => !decide (x ≤ e) }
  /-- The round comes right after the time moves on, before anything else happens. -/
  | time (g t n) : g.now ≤ t → 0 < n → Step g ((Gate.round wait n { g with now := t }).look wait)
  | round (g n) : 0 < n → Step g ((g.round wait n).look wait)

inductive Run : Gate → Prop
  | start : Run ⟨0, [], none, 0⟩
  | step {a b} : Run a → Step wait a b → Run b
structure Good (g : Gate) : Prop where
  sorted : g.waiting.Pairwise (· ≤ ·)
  later : ∀ e ∈ g.waiting, 0 < e ∧ g.seen < e ∧ g.behind wait < e
  seen : g.seen ≤ g.now - wait

theorem behind_le (g : Gate) : g.behind wait ≤ g.now - wait := by
  unfold behind
  split
  · exact Nat.le_refl _
  · exact Nat.min_le_right ..

theorem round_good {g : Gate} (n : Nat) (hn : 0 < n) (hs : g.waiting.Pairwise (· ≤ ·))
    (hl : ∀ e ∈ g.waiting, 0 < e ∧ g.seen < e) (hseen : g.seen ≤ g.now - wait) :
    Good wait ((g.round wait n).look wait) := by
  have hnow : (g.round wait n).now = g.now := rfl
  have hb : ∀ e ∈ (g.round wait n).waiting, (g.round wait n).behind wait < e := by
    intro e he
    have hle := behind_le wait (g.round wait n)
    rw [hnow] at hle
    rcases List.mem_append.mp he with he | he
    · -- Not all that were due had room in this round, and those that had come before the others.
      have hd : (g.waiting.filter fun e => decide (e + wait ≤ g.now)).Pairwise (· ≤ ·) := hs.filter _
      have hm := (List.mem_filter.mp (List.mem_of_mem_drop he)).1
      revert he hd
      simp only [behind, round]
      generalize (g.waiting.filter fun e => decide (e + wait ≤ g.now)) = due
      intro he hd
      have hlen : n ≤ due.length := by
        have := List.length_pos_of_mem he
        rw [List.length_drop] at this
        omega
      rw [ite_eq_left hlen]
      have hne : due.take n ≠ [] := by
        intro h
        have := congrArg List.length h
        rw [List.length_take] at this
        simp only [List.length_nil] at this
        omega
      rw [List.getLast?_eq_some_getLast hne]
      have hx := List.getLast_mem hne
      have hsplit : (due.take n ++ due.drop n).Pairwise (· ≤ ·) := by rwa [List.take_append_drop]
      have := (List.pairwise_append.mp hsplit).2.2 _ hx _ he
      have := (hl e hm).1
      show min (_ - 1) _ < e
      omega
    · obtain ⟨hm, hn⟩ := List.mem_filter.mp he
      have := (hl e hm).1
      simp only [Bool.not_eq_true', decide_eq_false_iff_not] at hn
      omega
  have hsub : ∀ e ∈ (g.round wait n).waiting, e ∈ g.waiting := by
    intro e he
    rcases List.mem_append.mp he with he | he
    · exact (List.mem_filter.mp (List.mem_of_mem_drop he)).1
    · exact (List.mem_filter.mp he).1
  refine ⟨?_, ?_, ?_⟩
  · show ((g.waiting.filter _).drop n ++ g.waiting.filter _).Pairwise (· ≤ ·)
    refine List.pairwise_append.mpr ⟨(hs.filter _).sublist (List.drop_sublist ..), hs.filter _, ?_⟩
    intro a ha b hb
    have h1 := (List.mem_filter.mp (List.mem_of_mem_drop ha)).2
    have h2 := (List.mem_filter.mp hb).2
    simp only [decide_eq_true_eq, Bool.not_eq_true', decide_eq_false_iff_not] at h1 h2
    omega
  · intro e he
    have h1 := hl e (hsub e he)
    exact ⟨h1.1, Nat.max_lt.mpr ⟨h1.2, hb e he⟩, hb e he⟩
  · exact Nat.max_le.mpr ⟨hseen, by have := behind_le wait (g.round wait n); rwa [hnow] at this⟩

theorem add_good {g : Gate} (h : Good wait g) {e : Nat} (he : 0 < e) (hw : g.now < e + wait) :
    Good wait { g with
      waiting := (g.waiting.filter fun x => decide (x ≤ e)) ++ e :: g.waiting.filter fun x => !decide (x ≤ e) } := by
  refine ⟨?_, ?_, h.seen⟩
  · refine List.pairwise_append.mpr ⟨h.sorted.filter _, List.pairwise_cons.mpr ⟨?_, h.sorted.filter _⟩, ?_⟩
    · intro x hx
      have := (List.mem_filter.mp hx).2
      simp only [Bool.not_eq_true', decide_eq_false_iff_not] at this
      omega
    · intro x hx y hy
      have hx := (List.mem_filter.mp hx).2
      simp only [decide_eq_true_eq] at hx
      rcases List.mem_cons.mp hy with rfl | hy
      · exact hx
      · have := (List.mem_filter.mp hy).2
        simp only [Bool.not_eq_true', decide_eq_false_iff_not] at this
        omega
  · intro x hx
    rcases List.mem_append.mp hx with hx | hx
    · exact h.later x (List.mem_filter.mp hx).1
    · rcases List.mem_cons.mp hx with rfl | hx
      · have h1 := h.seen
        have h2 := behind_le wait g
        exact ⟨he, show g.seen < x by omega, show g.behind wait < x by omega⟩
      · exact h.later x (List.mem_filter.mp hx).1

theorem good {g : Gate} (h : Run wait g) : Good wait g := by
  induction h with
  | start => exact ⟨List.Pairwise.nil, by simp, Nat.zero_le _⟩
  | step _ s ih =>
    cases s with
    | add e he hw => exact add_good wait ih he hw
    | time t n ht hn =>
      refine round_good wait n hn ih.sorted (fun e he => ⟨(ih.later e he).1, (ih.later e he).2.1⟩) ?_
      exact Nat.le_trans ih.seen (Nat.sub_le_sub_right ht _)
    | round n hn => exact round_good wait n hn ih.sorted (fun e he => ⟨(ih.later e he).1, (ih.later e he).2.1⟩) ih.seen

/-- **Nothing that was held back is late behind the gate.** Whatever these steps have seen as their time, now or before:
it is not after the time of a result that is still to come. -/
theorem results_are_never_late {g : Gate} (h : Run wait g) : ∀ e ∈ g.waiting, g.seen ≤ e - 1 := by
  intro e he
  have := (good wait h).later e he
  omega

/-- With the time of the task instead, every result is late. -/
theorem task_time_is_wrong {g : Gate} {e : Nat} (h : 0 < e) (due : e + wait ≤ g.now) : e - 1 < g.now := by omega
end Gate

/-! ## Sessions

About the times of the records of one key. -/

namespace Session
variable (gap : Nat)

def Near (a b : Nat) : Prop := a < b + gap ∧ b < a + gap

instance (a b : Nat) : Decidable (Near gap a b) := inferInstanceAs (Decidable (_ ∧ _))

theorem Near.symm {gap a b : Nat} (h : Near gap a b) : Near gap b a := ⟨h.2, h.1⟩

/-- One can go from `a` to `b` over records of the list, without a step as long as the gap. -/
inductive Linked (l : List Nat) : Nat → Nat → Prop
  | self {a} : a ∈ l → Linked l a a
  | step {a b c} : Linked l a b → c ∈ l → Near gap b c → Linked l a c

variable {gap}

theorem Linked.mem {l : List Nat} {a b : Nat} (h : Linked gap l a b) : a ∈ l ∧ b ∈ l := by
  induction h with
  | self h => exact ⟨h, h⟩
  | step _ hc _ ih => exact ⟨ih.1, hc⟩

theorem Linked.mono {l m : List Nat} (hs : ∀ x ∈ l, x ∈ m) {a b : Nat} (h : Linked gap l a b) : Linked gap m a b := by
  induction h with
  | self h => exact .self (hs _ h)
  | step _ hc hn ih => exact .step ih (hs _ hc) hn

theorem Linked.trans {l : List Nat} {a b c : Nat} (h : Linked gap l a b) (g : Linked gap l b c) : Linked gap l a c := by
  induction g with
  | self _ => exact h
  | step _ hc hn ih => exact .step ih hc hn

theorem Linked.symm {l : List Nat} {a b : Nat} (h : Linked gap l a b) : Linked gap l b a := by
  induction h with
  | self h => exact .self h
  | step h hc hn ih => exact (Linked.step (.self hc) h.mem.2 hn.symm).trans ih

def touches (gap t : Nat) (s : List Nat) : Bool := s.any fun x => decide (Near gap t x)

/-- A record joins all sessions that it touches. -/
def add (gap : Nat) (ss : List (List Nat)) (t : Nat) : List (List Nat) :=
  (t :: (ss.filter (touches gap t)).flatten) :: ss.filter fun s => !touches gap t s

structure Good (gap : Nat) (records : List Nat) (ss : List (List Nat)) : Prop where
  mem : ∀ x, x ∈ records ↔ ∃ s ∈ ss, x ∈ s
  linked : ∀ s ∈ ss, ∀ a ∈ s, ∀ b ∈ s, Linked gap s a b
  apart : ∀ s ∈ ss, ∀ u ∈ ss, ∀ a ∈ s, ∀ b ∈ u, Near gap a b → s = u

theorem add_good {records : List Nat} {ss : List (List Nat)} (h : Good gap records ss) (t : Nat) :
    Good gap (records ++ [t]) (add gap ss t) := by
  have hit : ∀ s, touches gap t s = true ↔ ∃ x ∈ s, Near gap t x := by simp [touches]
  refine ⟨?_, ?_, ?_⟩
  · intro x
    rw [List.mem_append, List.mem_singleton, h.mem]
    simp only [add, List.mem_cons, List.mem_filter]
    constructor
    · rintro (⟨s, hs, hx⟩ | rfl)
      · cases ht : touches gap t s with
        | true => exact ⟨_, .inl rfl, List.mem_cons_of_mem _ (List.mem_flatten.mpr ⟨s, List.mem_filter.mpr ⟨hs, ht⟩, hx⟩)⟩
        | false => exact ⟨s, .inr ⟨hs, by simp [ht]⟩, hx⟩
      · exact ⟨_, .inl rfl, List.mem_cons_self ..⟩
    · rintro ⟨s, rfl | ⟨hs, _⟩, hx⟩
      · rcases List.mem_cons.mp hx with rfl | hx
        · exact .inr rfl
        · obtain ⟨u, hu, hx⟩ := List.mem_flatten.mp hx
          exact .inl ⟨u, (List.mem_filter.mp hu).1, hx⟩
      · exact .inl ⟨s, hs, hx⟩
  · intro s hs
    rcases List.mem_cons.mp hs with rfl | hs
    · -- Everybody is linked to the new record.
      have to : ∀ a ∈ t :: (ss.filter (touches gap t)).flatten,
          Linked gap (t :: (ss.filter (touches gap t)).flatten) t a := by
        intro a ha
        rcases List.mem_cons.mp ha with rfl | ha
        · exact .self (List.mem_cons_self ..)
        · obtain ⟨u, hu, ha⟩ := List.mem_flatten.mp ha
          obtain ⟨x, hx, hn⟩ := (hit u).mp (List.mem_filter.mp hu).2
          have sub : ∀ y ∈ u, y ∈ t :: (ss.filter (touches gap t)).flatten :=
            fun y hy => List.mem_cons_of_mem _ (List.mem_flatten.mpr ⟨u, hu, hy⟩)
          exact (Linked.step (.self (List.mem_cons_self ..)) (sub x hx) hn).trans
            ((h.linked u (List.mem_filter.mp hu).1 x hx a ha).mono sub)
      exact fun a ha b hb => (to a ha).symm.trans (to b hb)
    · exact h.linked s (List.mem_filter.mp hs).1
  · -- What is near to the new session would have been touched, or was near to one of its parts before.
    have new : ∀ u ∈ ss, touches gap t u = false → ∀ a ∈ t :: (ss.filter (touches gap t)).flatten, ∀ b ∈ u,
        ¬ Near gap a b := by
      intro u hu hf a ha b hb hn
      rcases List.mem_cons.mp ha with rfl | ha
      · have := (hit u).mpr ⟨b, hb, hn⟩
        simp [hf] at this
      · obtain ⟨s, hs, ha⟩ := List.mem_flatten.mp ha
        obtain ⟨hs, ht⟩ := List.mem_filter.mp hs
        rw [h.apart s hs u hu a ha b hb hn, hf] at ht
        cases ht
    intro s hs u hu a ha b hb hn
    rcases List.mem_cons.mp hs with rfl | hs <;> rcases List.mem_cons.mp hu with rfl | hu
    · rfl
    · obtain ⟨hu, hf⟩ := List.mem_filter.mp hu
      exact absurd hn (new u hu (by simpa using hf) a ha b hb)
    · obtain ⟨hs, hf⟩ := List.mem_filter.mp hs
      exact absurd hn.symm (new s hs (by simpa using hf) b hb a ha)
    · exact h.apart s (List.mem_filter.mp hs).1 u (List.mem_filter.mp hu).1 a ha b hb hn

theorem good (records : List Nat) : Good gap records (records.foldl (add gap) []) := by
  suffices h : ∀ before ss, Good gap before ss → Good gap (before ++ records) (records.foldl (add gap) ss) from
    h [] [] ⟨by simp, by simp, by simp⟩
  induction records with
  | nil => intro b ss h; simpa using h
  | cons t l ih =>
    intro b ss h
    have := ih _ _ (add_good h t)
    simpa using this

/-- **What a session is.** Two records are in the same one exactly if one can go from one to the other without a pause as
long as the gap. -/
theorem together (records : List Nat) {s : List Nat} (hs : s ∈ records.foldl (add gap) []) {a b : Nat}
    (ha : a ∈ s) : b ∈ s ↔ Linked gap records a b := by
  have h := good (gap := gap) records
  constructor
  · intro hb
    exact (h.linked s hs a ha b hb).mono fun x hx => (h.mem x).mpr ⟨s, hs, hx⟩
  · intro hl
    induction hl with
    | self _ => exact ha
    | step _ hc hn ih =>
      obtain ⟨u, hu, hc⟩ := (h.mem _).mp hc
      rw [h.apart s hs u hu _ ih _ hc hn]
      exact hc

/-- **The order of the records does not matter.** -/
theorem any_order {l m : List Nat} (h : l.Perm m) {s u : List Nat} (hs : s ∈ l.foldl (add gap) [])
    (hu : u ∈ m.foldl (add gap) []) {a : Nat} (ha : a ∈ s) (ha' : a ∈ u) : ∀ b, b ∈ s ↔ b ∈ u := by
  intro b
  rw [together l hs ha, together m hu ha']
  exact ⟨Linked.mono fun x hx => h.mem_iff.mp hx, Linked.mono fun x hx => h.mem_iff.mpr hx⟩

/-- The state only has the first and the last time of each session. That is enough to see which one a record touches. -/
theorem bounds_are_enough (hg : 0 < gap) {s : List Nat} (hl : ∀ a ∈ s, ∀ b ∈ s, Linked gap s a b) {first last t : Nat}
    (hf : first ∈ s) (he : last ∈ s) (hmin : ∀ x ∈ s, first ≤ x) (hmax : ∀ x ∈ s, x ≤ last) :
    touches gap t s = true ↔ first < t + gap ∧ t < last + gap := by
  have hit : touches gap t s = true ↔ ∃ x ∈ s, Near gap t x := by simp [touches]
  rw [hit]
  constructor
  · rintro ⟨x, hx, hn⟩
    have := hmin x hx; have := hmax x hx
    exact ⟨Nat.lt_of_le_of_lt (hmin x hx) hn.2, by have := hn.1; omega⟩
  · rintro ⟨h1, h2⟩
    by_cases ha : t < first
    · exact ⟨first, hf, ⟨by omega, h1⟩⟩
    · by_cases hb : last < t
      · exact ⟨last, he, ⟨h2, by omega⟩⟩
      · have walk : ∀ b, Linked gap s first b → t ≤ b → ∃ x ∈ s, Near gap t x := by
          intro b h
          induction h with
          | self hm => intro hb; exact ⟨_, hm, ⟨by omega, by omega⟩⟩
          | @step b c h hc hn ih =>
            intro hb
            by_cases hx : t ≤ b
            · exact ih hx
            · exact ⟨b, h.mem.2, ⟨by have := hn.2; omega, by omega⟩⟩
        exact walk last (hl _ hf _ he) (by omega)

/-! With `closed`, a session whose result was sent never takes a record that still has to be reported. -/

structure Table where
  /-- Not sent yet. -/
  live : List (List Nat)
  results : List (List Nat)
  /-- Ghost: the records that came in time, and late ones that joined a session that was not sent yet. -/
  chosen : List Nat

inductive Step (gap : Nat) : Table → Table → Prop
  | record (s t) : Step gap s { s with live := add gap s.live t, chosen := t :: s.chosen }
  /-- A late record. It changes a session that was sent, which is not part of this. -/
  | correction (s) : Step gap s s
  | close (s before one after) : s.live = before ++ one :: after →
    Step gap s { s with live := before ++ after, results := one :: s.results }

inductive Run (gap : Nat) : Table → Prop
  | start : Run gap ⟨[], [], []⟩
  | step {a b} : Run gap a → Step gap a b → Run gap b

theorem add_perm (ss : List (List Nat)) (t : Nat) : (add gap ss t).flatten.Perm (t :: ss.flatten) := by
  simp only [add, List.flatten_cons, List.cons_append]
  refine List.Perm.cons t ?_
  rw [← List.flatten_append]
  exact (List.filter_append_perm (touches gap t) ss).flatten

/-- **Every record that came in time is in exactly one result**, or in a session that is still to be sent. -/
theorem in_one_result {s : Table} (h : Run gap s) : (s.live.flatten ++ s.results.flatten).Perm s.chosen := by
  induction h with
  | start => exact .refl _
  | step _ st ih =>
    cases st with
    | record t => exact ((add_perm _ t).append_right _).trans (.cons t ih)
    | correction => exact ih
    | close before one after he =>
      refine .trans ?_ ih
      rw [he]
      simp only [List.flatten_append, List.flatten_cons, List.append_assoc]
      refine List.Perm.append_left _ ?_
      rw [← List.append_assoc, ← List.append_assoc]
      exact List.Perm.append_right _ List.perm_append_comm
end Session

/-! ## Aggregations (A-29) -/

section aggregate
variable {In A : Type} (init : A) (add : A → In → A) (merge : A → A → A)

/-- What `check_aggregate` tests. -/
def CanBeSplit : Prop :=
  ∀ x y : List In, merge (x.foldl add init) (y.foldl add init) = (x ++ y).foldl add init

/-- A state that came about by any number of additions and merges, and its values. -/
inductive Built : A → List In → Prop
  | empty : Built init []
  | add {a l} (v) : Built a l → Built (add a v) (l ++ [v])
  | merge {a b l m} : Built a l → Built b m → Built (merge a b) (l ++ m)

/-- **It does not matter how the values were split**: the state is that of adding all of them. -/
theorem any_split (h : CanBeSplit init add merge) {a : A} {l : List In} (b : Built init add merge a l) :
    a = l.foldl add init := by
  induction b with
  | empty => rfl
  | add v _ ih => rw [List.foldl_append, ih]; rfl
  | merge _ _ ih1 ih2 => rw [ih1, ih2]; exact h ..
end aggregate

end KStreams.Windows
