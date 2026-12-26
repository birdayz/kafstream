/-!
# When is a point in time over?

Two small protocols from `docs/spec/05-time.md`, which decide how far the time of a task may go. Both have
the same danger: if it goes too far, records count as late although they are not.

Times are numbers. A record is late if the time of the task is more than `grace` past its timestamp.
-/

namespace KStreams.Time

/-! ## Topics that the application writes itself (T-4)

Any number of tasks write to a partition, in transactions, and one task reads it. Each writer commits its own
time together with its records. The reader takes the lowest time of all writers, *then* asks for the end of the
partition, and uses that time when it has read up to there. -/

inductive Status
  | running
  | committed
  | aborted
  deriving DecidableEq

structure Entry where
  writer : Nat
  /-- Committed time of the writer when it began the transaction. An owner that was replaced has an old one. -/
  base : Nat
  timestamp : Nat
  status : Status

structure World where
  log : List Entry
  /-- The committed time of each writer. -/
  time : Nat → Nat
  /-- Position and time of the reader, now and in its last checkpoint. -/
  pos : Nat
  now : Nat
  savedPos : Nat
  savedNow : Nat
  /-- What the reader has found out: the lowest time, and the end of the log after that. -/
  asked : Option (Nat × Option Nat)

def World.initial : World := ⟨[], fun _ => 0, 0, 0, 0, 0, none⟩

def setTime (time : Nat → Nat) (u t : Nat) : Nat → Nat := fun v => if v = u then t else time v

/-- The commit of writer `u`. It only works for transactions that began after its last commit, because an owner
that was replaced cannot commit. -/
def commitEntry (u base : Nat) (e : Entry) : Entry :=
  if e.writer = u ∧ e.base = base ∧ e.status = .running then { e with status := .committed } else e

def abortEntry (which : Entry → Bool) (e : Entry) : Entry :=
  if which e ∧ e.status = .running then { e with status := .aborted } else e

section
variable (writers grace : Nat) (hasty : Bool)

inductive Step : World → World → Prop
  /-- Somebody writes a record that is not late for the writer. Its owner may have been replaced long ago. -/
  | append (w : World) (e : Entry) : e.writer < writers → e.status = .running → e.base ≤ e.timestamp + grace →
    Step w { w with log := w.log ++ [e] }
  | commit (w : World) (u t : Nat) : w.time u ≤ t →
    Step w { w with time := setTime w.time u t, log := w.log.map (commitEntry u (w.time u)) }
  | abort (w : World) (which : Entry → Bool) : Step w { w with log := w.log.map (abortEntry which) }
  /-- The times are read one after the other, so all that counts is that no writer is behind `m` now. -/
  | askTimes (w : World) (m : Nat) : (∀ u, u < writers → m ≤ w.time u) → Step w { w with asked := some (m, none) }
  /-- The end of everything that was written, also by transactions that are still running. -/
  | askEnd (w : World) (m : Nat) : w.asked = some (m, none) →
    Step w { w with asked := some (m, some w.log.length) }
  /-- The reader waits until it is clear what happens to a record. -/
  | read (w : World) (e : Entry) : w.log[w.pos]? = some e → e.status ≠ .running → Step w { w with pos := w.pos + 1 }
  | advance (w : World) (m n : Nat) : w.asked = some (m, some n) → n ≤ w.pos →
    Step w { w with now := max w.now m, asked := none }
  | checkpoint (w : World) : Step w { w with savedPos := w.pos, savedNow := w.now }
  | crash (w : World) : Step w { w with pos := w.savedPos, now := w.savedNow, asked := none }
  /-- The wrong order, which only exists if `hasty` is set: first the end, then the times. -/
  | askEndFirst (w : World) : hasty = true → Step w { w with asked := some (0, some w.log.length) }
  | askTimesLast (w : World) (k m n : Nat) : hasty = true → w.asked = some (k, some n) →
    (∀ u, u < writers → m ≤ w.time u) → Step w { w with asked := some (m, some n) }

inductive Reachable : World → Prop
  | initial : Reachable World.initial
  | step {w w' : World} : Reachable w → Step writers grace hasty w w' → Reachable w'
end

/-- From position `p` on, nothing has been or will be committed that is late at time `t`. -/
def Safe (writers : Nat) (w : World) (p t : Nat) : Prop :=
  (∀ u, u < writers → t ≤ w.time u) ∧
  ∀ (i : Nat) (e : Entry), p ≤ i → w.log[i]? = some e → e.status = .committed → t ≤ e.base

structure Inv (writers grace : Nat) (w : World) : Prop where
  writer : ∀ e ∈ w.log, e.writer < writers ∧ e.base ≤ e.timestamp + grace
  now : Safe writers w w.pos w.now
  saved : Safe writers w w.savedPos w.savedNow
  asked : ∀ m, w.asked = some (m, none) → ∀ u, u < writers → m ≤ w.time u
  asked' : ∀ m n, w.asked = some (m, some n) → Safe writers w n m

section
variable {writers grace : Nat} {w : World}

theorem Safe.append {p t : Nat} (h : Safe writers w p t) (e : Entry) (he : e.status = .running) :
    Safe writers { w with log := w.log ++ [e] } p t := by
  refine ⟨h.1, fun i x hi hx hc => ?_⟩
  rcases List.getElem?_append (l₁ := w.log) (l₂ := [e]) (i := i) ▸ hx with hx
  split at hx
  · exact h.2 i x hi hx hc
  · have : x ∈ [e] := List.mem_of_getElem? hx
    rw [List.mem_singleton] at this
    rw [this, he] at hc; cases hc

theorem Safe.commit {p t : Nat} (h : Safe writers w p t) (hw : ∀ e ∈ w.log, e.writer < writers) (u t' : Nat)
    (ht : w.time u ≤ t') :
    Safe writers { w with time := setTime w.time u t', log := w.log.map (commitEntry u (w.time u)) } p t := by
  constructor
  · intro v hv
    show t ≤ if v = u then t' else w.time v
    split
    · rename_i hvu; subst hvu; exact Nat.le_trans (h.1 v hv) ht
    · exact h.1 v hv
  · intro i x hi hx hc
    rw [List.getElem?_map] at hx
    obtain ⟨e, he, rfl⟩ := Option.map_eq_some_iff.mp hx
    unfold commitEntry at hc ⊢
    split
    · rename_i hcond
      show t ≤ e.base
      rw [hcond.2.1, ← hcond.1]
      exact h.1 _ (hw e (List.mem_of_getElem? he))
    · rename_i hcond
      rw [ite_eq_right hcond] at hc
      exact h.2 i e hi he hc

theorem Safe.abort {p t : Nat} (h : Safe writers w p t) (which : Entry → Bool) :
    Safe writers { w with log := w.log.map (abortEntry which) } p t := by
  refine ⟨h.1, fun i x hi hx hc => ?_⟩
  rw [List.getElem?_map] at hx
  obtain ⟨e, he, rfl⟩ := Option.map_eq_some_iff.mp hx
  unfold abortEntry at hc ⊢
  split
  · rename_i hcond; rw [ite_eq_left hcond] at hc; cases hc
  · rename_i hcond; rw [ite_eq_right hcond] at hc; exact h.2 i e hi he hc

theorem Safe.later {p p' t : Nat} (h : Safe writers w p t) (hp : p ≤ p') : Safe writers w p' t :=
  ⟨h.1, fun i e hi => h.2 i e (Nat.le_trans hp hi)⟩

theorem Inv.step {w' : World} (h : Inv writers grace w) (hs : Step writers grace false w w') :
    Inv writers grace w' := by
  have hw := fun e he => (h.writer e he).1
  cases hs with
  | append e h1 h2 h3 =>
    refine ⟨?_, h.now.append e h2, h.saved.append e h2, h.asked, fun m n ha => (h.asked' m n ha).append e h2⟩
    intro x hx
    rcases List.mem_append.mp hx with hx | hx
    · exact h.writer x hx
    · rw [List.mem_singleton] at hx; subst hx; exact ⟨h1, h3⟩
  | commit u t ht =>
    refine ⟨?_, h.now.commit hw u t ht, h.saved.commit hw u t ht, ?_,
      fun m n ha => (h.asked' m n ha).commit hw u t ht⟩
    · intro x hx
      obtain ⟨e, he, rfl⟩ := List.mem_map.mp hx
      unfold commitEntry; split <;> exact h.writer e he
    · intro m ha v hv
      show m ≤ if v = u then t else w.time v
      split
      · rename_i hvu; subst hvu; exact Nat.le_trans (h.asked m ha v hv) ht
      · exact h.asked m ha v hv
  | abort which =>
    refine ⟨?_, h.now.abort which, h.saved.abort which, h.asked, fun m n ha => (h.asked' m n ha).abort which⟩
    intro x hx
    obtain ⟨e, he, rfl⟩ := List.mem_map.mp hx
    unfold abortEntry; split <;> exact h.writer e he
  | askTimes m hm =>
    refine ⟨h.writer, h.now, h.saved, ?_, fun _ _ ha => by cases ha⟩
    intro m' ha; cases ha; exact hm
  | askEnd m hm =>
    refine ⟨h.writer, h.now, h.saved, fun _ ha => (by cases ha), ?_⟩
    intro m' n ha; cases ha
    refine ⟨h.asked m hm, fun i e hi he _ => ?_⟩
    rw [List.getElem?_eq_none hi] at he; cases he
  | read e _ _ => exact ⟨h.writer, h.now.later (Nat.le_succ _), h.saved, h.asked, h.asked'⟩
  | advance m n ha hn =>
    have hm := (h.asked' m n ha).later hn
    refine ⟨h.writer, ⟨fun u hu => Nat.max_le.mpr ⟨h.now.1 u hu, hm.1 u hu⟩, fun i e hi he hc =>
      Nat.max_le.mpr ⟨h.now.2 i e hi he hc, hm.2 i e hi he hc⟩⟩, h.saved,
      fun _ ha => (by cases ha), fun _ _ ha => by cases ha⟩
  | checkpoint => exact ⟨h.writer, h.now, h.now, h.asked, h.asked'⟩
  | crash => exact ⟨h.writer, h.saved, h.saved, fun _ ha => (by cases ha), fun _ _ ha => by cases ha⟩
  | askEndFirst hh => cases hh
  | askTimesLast _ _ _ hh => cases hh

theorem Reachable.inv (h : Reachable writers grace false w) : Inv writers grace w := by
  induction h with
  | initial =>
    refine ⟨fun _ h => (by cases h), ⟨fun _ _ => Nat.zero_le _, ?_⟩, ⟨fun _ _ => Nat.zero_le _, ?_⟩,
      fun _ h => (by cases h), fun _ _ h => by cases h⟩ <;> (intro i e _ h; cases h)
  | step _ hs ih => exact ih.step hs

/-- **No record is late only because others were faster.** A record that was not late for the task that wrote it
is not late for the task that reads it: whatever the other writers have done, whoever crashed, and even if
owners that were replaced go on writing. -/
theorem not_late_because_of_others (h : Reachable writers grace false w) {e : Entry}
    (he : w.log[w.pos]? = some e) (hc : e.status = .committed) : w.now ≤ e.timestamp + grace :=
  Nat.le_trans (h.inv.now.2 _ e (Nat.le_refl _) he hc) (h.inv.writer e (List.mem_of_getElem? he)).2

/-- With the wrong order of the two questions, a record that is not late counts as late. -/
theorem other_order_makes_records_late :
    ∃ w e, Reachable 1 0 true w ∧ w.log[w.pos]? = some e ∧ e.status = .committed ∧ ¬ w.now ≤ e.timestamp + 0 := by
  let e : Entry := ⟨0, 0, 5, .running⟩
  have h1 := Reachable.initial (writers := 1) (grace := 0) (hasty := true)
  have h2 := h1.step (.askEndFirst _ rfl)
  have h3 := h2.step (.append _ e (by decide) rfl (by decide))
  have h4 := h3.step (.commit _ 0 10 (by decide))
  have h5 := h4.step (.askTimesLast _ 0 10 0 rfl rfl (fun u hu => by
    have : u = 0 := by omega
    subst this; decide))
  have h6 := h5.step (.advance _ 10 0 rfl (Nat.le_refl _))
  exact ⟨_, { e with status := .committed }, h6, rfl, rfl, by decide⟩
end

/-! ### Time does move on -/

inductive Steps (writers grace : Nat) : World → World → Prop
  | refl (w : World) : Steps writers grace w w
  | tail {w w' w'' : World} : Steps writers grace w w' → Step writers grace false w' w'' → Steps writers grace w w''

/-- **No dead ends.** The reader can always get to the lowest time of all writers, at the latest when the
transactions that are still running have timed out. -/
theorem time_moves_on {writers grace : Nat} {w : World} {m : Nat} (hm : ∀ u, u < writers → m ≤ w.time u)
    (hp : w.pos ≤ w.log.length) : ∃ w', Steps writers grace w w' ∧ w'.time = w.time ∧ m ≤ w'.now := by
  let w1 : World := { w with log := w.log.map (abortEntry fun _ => true) }
  have s1 : Steps writers grace w w1 := (Steps.refl w).tail (.abort w _)
  let w2 : World := { w1 with asked := some (m, some w1.log.length) }
  have s2 : Steps writers grace w w2 :=
    (s1.tail (.askTimes w1 m hm)).tail (.askEnd { w1 with asked := some (m, none) } m rfl)
  have done : ∀ e ∈ w1.log, e.status ≠ .running := by
    intro x hx hr
    obtain ⟨e, -, rfl⟩ := List.mem_map.mp hx
    unfold abortEntry at hr
    split at hr
    · cases hr
    · rename_i hcond; exact hcond ⟨rfl, hr⟩
  have reads : ∀ k, w.pos + k ≤ w1.log.length → Steps writers grace w { w2 with pos := w.pos + k } := by
    intro k
    induction k with
    | zero => exact fun _ => s2
    | succ k ih =>
      intro hk
      have hlt : w.pos + k < w1.log.length := by omega
      have hget := List.getElem?_eq_getElem hlt
      exact (ih (by omega)).tail (.read _ _ hget (done _ (List.getElem_mem hlt)))
  have hlen : w1.log.length = w.log.length := List.length_map _
  have s3 := reads (w1.log.length - w.pos) (by omega)
  have s4 := s3.tail (.advance _ m w1.log.length rfl (by show _ ≤ w.pos + _; omega))
  exact ⟨_, s4, rfl, Nat.le_max_right _ _⟩

/-! ## Topics from outside that are quiet (T-3)

The task asks for the end of the partition. When it has processed up to that end, it has read everything
written before the *question was sent*. Only then can it use that moment, minus `idle`. -/

structure Quiet where
  /-- When a record was written by the real clock, and its timestamp. -/
  log : List (Nat × Nat)
  clock : Nat
  pos : Nat
  now : Nat
  /-- When the question was sent, and the end if the broker has answered. -/
  question : Option (Nat × Option Nat)

section
variable (idle grace : Nat) (hasty : Bool)

inductive QuietStep : Quiet → Quiet → Prop
  | tick (q : Quiet) : QuietStep q { q with clock := q.clock + 1 }
  /-- Somebody writes a record that is at most `idle + grace` old. -/
  | append (q : Quiet) (ts : Nat) : q.clock ≤ ts + idle + grace →
    QuietStep q { q with log := q.log ++ [(q.clock, ts)] }
  | ask (q : Quiet) : QuietStep q { q with question := some (q.clock, none) }
  | answer (q : Quiet) (s : Nat) : q.question = some (s, none) →
    QuietStep q { q with question := some (s, some q.log.length) }
  | read (q : Quiet) (r : Nat × Nat) : q.log[q.pos]? = some r → QuietStep q { q with pos := q.pos + 1 }
  /-- Any time after the answer was sent. -/
  | advance (q : Quiet) (s n : Nat) : q.question = some (s, some n) → n ≤ q.pos →
    QuietStep q { q with now := max q.now (s - idle), question := none }
  /-- Wrong, and only possible if `hasty` is set: the own clock instead of the time of the question. -/
  | advanceByClock (q : Quiet) (s n : Nat) : hasty = true → q.question = some (s, some n) → n ≤ q.pos →
    QuietStep q { q with now := max q.now (q.clock - idle) }

inductive QuietReachable : Quiet → Prop
  | initial : QuietReachable ⟨[], 0, 0, 0, none⟩
  | step {q q' : Quiet} : QuietReachable q → QuietStep idle grace hasty q q' → QuietReachable q'
end

structure QuietInv (idle grace : Nat) (q : Quiet) : Prop where
  delay : ∀ r ∈ q.log, r.1 ≤ r.2 + idle + grace
  now : q.now ≤ q.clock - idle ∧ ∀ (i : Nat) (r : Nat × Nat), q.pos ≤ i → q.log[i]? = some r → q.now ≤ r.1 - idle
  sent : ∀ s b, q.question = some (s, b) → s ≤ q.clock
  answered : ∀ s n, q.question = some (s, some n) →
    ∀ (i : Nat) (r : Nat × Nat), n ≤ i → q.log[i]? = some r → s ≤ r.1

theorem QuietReachable.inv {idle grace : Nat} {q : Quiet} (h : QuietReachable idle grace false q) :
    QuietInv idle grace q := by
  induction h with
  | initial =>
    exact ⟨fun _ h => (by cases h), ⟨Nat.zero_le _, fun _ _ _ h => by cases h⟩, fun _ _ h => (by cases h),
      fun _ _ h => by cases h⟩
  | @step q q' _ hs ih =>
    cases hs with
    | tick =>
      refine ⟨ih.delay, ⟨?_, ih.now.2⟩, fun s b h => Nat.le_succ_of_le (ih.sent s b h), ih.answered⟩
      have := ih.now.1; show q.now ≤ q.clock + 1 - idle; omega
    | append ts hts =>
      have old : ∀ {i : Nat} {r : Nat × Nat}, (q.log ++ [(q.clock, ts)])[i]? = some r →
          q.log[i]? = some r ∨ r = (q.clock, ts) := by
        intro i r hr
        rw [List.getElem?_append] at hr
        split at hr
        · exact .inl hr
        · exact .inr (List.mem_singleton.mp (List.mem_of_getElem? hr))
      refine ⟨?_, ⟨ih.now.1, ?_⟩, ih.sent, ?_⟩
      · intro r hr
        rcases List.mem_append.mp hr with hr | hr
        · exact ih.delay r hr
        · rw [List.mem_singleton] at hr; subst hr; exact hts
      · intro i r hi hr
        rcases old hr with hr | rfl
        · exact ih.now.2 i r hi hr
        · exact ih.now.1
      · intro s n hq i r hi hr
        rcases old hr with hr | rfl
        · exact ih.answered s n hq i r hi hr
        · exact ih.sent s (some n) hq
    | ask =>
      refine ⟨ih.delay, ih.now, ?_, fun _ _ h => by cases h⟩
      intro s b h; cases h; exact Nat.le_refl _
    | answer s hq =>
      refine ⟨ih.delay, ih.now, ?_, ?_⟩
      · intro s' b h; cases h; exact ih.sent s none hq
      · intro s' n hn; cases hn
        intro i r hi hr; rw [List.getElem?_eq_none hi] at hr; cases hr
    | read r hr =>
      exact ⟨ih.delay, ⟨ih.now.1, fun i r hi => ih.now.2 i r (Nat.le_of_succ_le hi)⟩, ih.sent,
        ih.answered⟩
    | advance s n hq hn =>
      have h1 := ih.sent s (some n) hq
      refine ⟨ih.delay, ⟨?_, ?_⟩, fun _ _ h => (by cases h), fun _ _ h => by cases h⟩
      · exact Nat.max_le.mpr ⟨ih.now.1, Nat.sub_le_sub_right h1 _⟩
      · intro i r hi hr
        exact Nat.max_le.mpr ⟨ih.now.2 i r hi hr, Nat.sub_le_sub_right (ih.answered s n hq i r (Nat.le_trans hn hi) hr) _⟩
    | advanceByClock _ _ hh => cases hh

/-- **A quiet topic does not make records late** that reach Kafka at most `idle + grace` after their timestamp,
however long the task hangs or is cut off from the broker. -/
theorem not_late_because_of_quiet {idle grace : Nat} {q : Quiet} (h : QuietReachable idle grace false q)
    {r : Nat × Nat} (hr : q.log[q.pos]? = some r) : q.now ≤ r.2 + grace := by
  have h1 := h.inv.now.2 _ r (Nat.le_refl _) hr
  have h2 := h.inv.delay r (List.mem_of_getElem? hr)
  omega

/-- With its own clock, the task would skip what was written while it was cut off. -/
theorem own_clock_makes_records_late :
    ∃ q r, QuietReachable 0 0 true q ∧ q.log[q.pos]? = some r ∧ ¬ q.now ≤ r.2 + 0 := by
  have h1 := QuietReachable.initial (idle := 0) (grace := 0) (hasty := true)
  have h2 := h1.step (.ask _)
  have h3 := h2.step (.answer _ 0 rfl)
  have h4 := h3.step (.append _ 0 (by decide))
  have h5 := h4.step (.tick _)
  have h6 := h5.step (.advanceByClock _ 0 0 rfl rfl (Nat.le_refl _))
  exact ⟨_, (0, 0), h6, rfl, by decide⟩

end KStreams.Time
