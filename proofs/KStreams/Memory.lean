/-!
# Memory for state (E-3, E-4, E-5, E-7 and E-15)

Three questions. Is the state still right if entries are dropped at any time, also when the scan at the start was stopped in
the middle? Does the control stay below the target, and does it get there? And does everything go on when there is no
memory?
-/

namespace KStreams.Memory

open Classical

/-! ## Dropping -/

variable {K V : Type}

structure State (K V : Type) where
  /-- What the state should be. -/
  full : K → Option V
  db : K → Option V
  /-- What the scan sees. -/
  seen : K → Option V
  /-- `none` if it is not in memory, `some none` if it is known not to exist. -/
  mem : K → Option (Option V)
  scanned : K → Prop
  loading : Prop
  /-- What is not in memory does not exist. -/
  complete : Prop

noncomputable def set {α : Type} (f : K → α) (k : K) (x : α) : K → α := fun j => if j = k then x else f j

inductive Step : State K V → State K V → Prop
  /-- Somebody needs it. -/
  | load (s : State K V) (k : K) : s.mem k = none → ¬ s.complete →
      Step s { s with mem := set s.mem k (some (s.db k)) }
  /-- A key that is not in memory, and does not exist. -/
  | new (s : State K V) (k : K) : s.mem k = none → s.complete → Step s { s with mem := set s.mem k (some none) }
  | change (s : State K V) (k : K) (v : Option V) : s.mem k ≠ none →
      Step s { s with mem := set s.mem k (some v), full := set s.full k v }
  /-- Some of the changes are written to the database: those of committed checkpoints. -/
  | apply (s : State K V) (k : K) (v : Option V) : s.mem k ≠ none → Step s { s with db := set s.db k v }
  | add (s : State K V) (k : K) : s.loading → s.mem k = none → s.seen k ≠ none →
      Step s { s with mem := set s.mem k (some (s.seen k)), scanned := fun j => j = k ∨ s.scanned j }
  | pass (s : State K V) (k : K) : s.loading → s.mem k ≠ none ∨ s.seen k = none →
      Step s { s with scanned := fun j => j = k ∨ s.scanned j }
  /-- The scan is through. -/
  | loaded (s : State K V) : s.loading → (∀ k, s.scanned k) → Step s { s with loading := False, complete := True }
  /-- There is no room for more. -/
  | stop (s : State K V) : s.loading → Step s { s with loading := False }
  /-- Only after the scan, and only what the database has. -/
  | drop (s : State K V) (k : K) : ¬ s.loading → s.mem k = some (s.db k) →
      Step s { s with mem := set s.mem k none, complete := s.complete ∧ s.db k = none }

inductive Reachable (db : K → Option V) : State K V → Prop
  | start : Reachable db ⟨db, db, db, fun _ => none, fun _ => False, True, False⟩
  | next {s t : State K V} : Reachable db s → Step s t → Reachable db t

theorem good (db : K → Option V) (s : State K V) (h : Reachable db s) :
    (∀ k v, s.mem k = some v → s.full k = v) ∧
    (∀ k, s.mem k = none → s.full k = s.db k) ∧
    (s.loading → ∀ k, s.mem k = none → s.seen k = s.db k ∧ (s.scanned k → s.seen k = none)) ∧
    (s.complete → ∀ k, s.mem k = none → s.full k = none) := by
  induction h with
  | start => simp
  | @next s t _ step ih =>
    obtain ⟨h1, h2, h3, h4⟩ := ih
    cases step with
    | load j hj hc =>
      refine ⟨fun k v => ?_, fun k => ?_, fun hl k => ?_, fun hc' => absurd hc' hc⟩ <;> by_cases hk : k = j <;>
        simp only [set, hk, ite_true, ite_false]
      · intro h; simp at h; rw [h2 j hj, h]
      · exact h1 k v
      · simp
      · exact h2 k
      · simp
      · exact h3 hl k
    | new j hj hc =>
      refine ⟨fun k v => ?_, fun k => ?_, fun hl k => ?_, fun hc' k => ?_⟩ <;> by_cases hk : k = j <;>
        simp only [set, hk, ite_true, ite_false]
      · intro h; simp at h; rw [h4 hc j hj, h]
      · exact h1 k v
      · simp
      · exact h2 k
      · simp
      · exact h3 hl k
      · simp
      · exact h4 hc' k
    | change j v hj =>
      refine ⟨fun k w => ?_, fun k => ?_, fun hl k => ?_, fun hc k => ?_⟩ <;> by_cases hk : k = j <;>
        simp only [set, hk, ite_true, ite_false]
      · intro h; simpa using h
      · exact h1 k w
      · simp
      · exact h2 k
      · simp
      · exact h3 hl k
      · simp
      · exact h4 hc k
    | apply j v hj =>
      refine ⟨h1, fun k hn => ?_, fun hl k hn => ?_, h4⟩ <;> have hk : k ≠ j := fun e => hj (e ▸ hn)
      · simpa [set, hk] using h2 k hn
      · simpa [set, hk] using h3 hl k hn
    | add j hl hj he =>
      have := h3 hl j hj
      refine ⟨fun k v => ?_, fun k => ?_, fun _ k => ?_, fun hc k => ?_⟩ <;> by_cases hk : k = j <;>
        simp only [set, hk, ite_true, ite_false]
      · intro h; simp at h; rw [h2 j hj, ← this.1, h]
      · exact h1 k v
      · simp
      · exact h2 k
      · simp
      · simpa [hk] using h3 hl k
      · simp
      · exact h4 hc k
    | pass j hl hj =>
      refine ⟨h1, h2, fun _ k hn => ⟨(h3 hl k hn).1, fun hs => ?_⟩, h4⟩
      rcases hs with rfl | hs
      · exact hj.resolve_left (fun h => h hn)
      · exact (h3 hl k hn).2 hs
    | loaded hl all =>
      refine ⟨h1, h2, fun h => h.elim, fun _ k hn => ?_⟩
      rw [h2 k hn, ← (h3 hl k hn).1]
      exact (h3 hl k hn).2 (all k)
    | stop hl => exact ⟨h1, h2, fun h => h.elim, h4⟩
    | drop j hl hj =>
      refine ⟨fun k v => ?_, fun k => ?_, fun h => absurd h hl, fun hc k => ?_⟩ <;> by_cases hk : k = j <;>
        simp only [set, hk, ite_true, ite_false]
      · simp
      · exact h1 k v
      · intro _; exact h1 j _ hj
      · exact h2 k
      · intro _; rw [h1 j _ hj]; exact hc.2
      · exact h4 hc.1 k

/-- What a function sees: what is in memory, or else nothing if everything is, or else what the database has. -/
noncomputable def read (s : State K V) (k : K) : Option V :=
  match s.mem k with
  | some v => v
  | none => if s.complete then none else s.db k

/-- **It does not matter when entries are dropped, and when the scan is stopped.** Everybody always sees the right state. -/
theorem dropping_changes_nothing (db : K → Option V) (s : State K V) (h : Reachable db s) (k : K) :
    read s k = s.full k := by
  obtain ⟨h1, h2, -, h4⟩ := good db s h
  unfold read
  split
  · next v hm => exact (h1 k v hm).symm
  · next hm =>
    split
    · next hc => exact (h4 hc k hm).symm
    · exact (h2 k hm).symm

/-- Removing a cached deletion after the database has applied it leaves even `complete` unchanged. -/
theorem reclaiming_deletions (db : K → Option V) (s : State K V) (h : Reachable db s) (k : K)
    (idle : ¬ s.loading) (deleted : s.mem k = some none) (applied : s.db k = none) :
    let t := { s with mem := set s.mem k none }
    Reachable db t ∧ ∀ j, read t j = read s j := by
  have step := Step.drop s k idle (by rw [applied, deleted])
  simp only [applied, and_true] at step
  have ht := Reachable.next h step
  exact ⟨ht, fun j => (dropping_changes_nothing db _ ht j).trans (dropping_changes_nothing db s h j).symm⟩

/-! ## The control -/

/-- One step for what others need: more at once, less slowly. -/
def follow (n old now : Nat) : Nat := max now (old - (old - now + (n - 1)) / n)

def budget (target rest held used : Nat) : Nat := min (target - rest) (held + (target - used))

/-- **If the stores fill their budget, it is not more than the target**, unless it is more already. Whatever was measured
before, and also if memory that was given back is still counted. In an emergency the budget is even less. -/
theorem growing_is_safe (target rest held used b : Nat) (h : held ≤ used) (hb : b ≤ budget target rest held used) :
    used - held + max held b ≤ max used target := by
  unfold budget at hb; omega

/-- What others need is never taken for less than what is measured now. -/
theorem follow_is_enough (n old now : Nat) : now ≤ follow n old now := by
  unfold follow; omega

theorem follow_gets_closer (n old now : Nat) (hn : 0 < n) (h : now < old) : follow n old now < old := by
  unfold follow
  have : 1 ≤ (old - now + (n - 1)) / n := (Nat.le_div_iff_mul_le hn).2 (by omega)
  omega

def after (n now : Nat) : Nat → Nat → Nat
  | 0, old => old
  | i + 1, old => after n now i (follow n old now)

theorem after_now (n now : Nat) (i : Nat) : after n now i now = now := by
  induction i with
  | zero => rfl
  | succ i ih => simp [after, follow, ih]

/-- **If nothing changes, it finds out exactly what others need**, from wherever it starts. Then the stores may have all that
they leave. -/
theorem arrives (n now : Nat) (hn : 0 < n) : ∀ old, ∃ i, ∀ j, i ≤ j → after n now j old = now := by
  intro old
  induction old using Nat.strongRecOn with
  | _ old ih =>
    by_cases h : now < old
    · obtain ⟨i, hi⟩ := ih _ (follow_gets_closer n old now hn h)
      refine ⟨i + 1, fun j hj => ?_⟩
      obtain ⟨j, rfl⟩ : ∃ m, j = m + 1 := ⟨j - 1, by omega⟩
      exact hi j (by omega)
    · refine ⟨1, fun j hj => ?_⟩
      obtain ⟨j, rfl⟩ : ∃ m, j = m + 1 := ⟨j - 1, by omega⟩
      have h0 : (old - now + (n - 1)) / n = 0 := Nat.div_eq_of_lt (by omega)
      have : follow n old now = now := by unfold follow; rw [h0]; omega
      simp [after, this, after_now]

/-! ## Going on without memory -/

/-- The rest of one turn, with no pause between batches. Stop at the first pause. -/
def remaining : Nat → List Nat → Nat
  | left, [] => left
  | left, n :: more => if left ≤ n then 0 else remaining (left - n) more

/-- The first pause depends on the work, not the number of batches. -/
theorem small_batches_share_a_turn (left : Nat) (batches : List Nat) :
    remaining left batches = left - batches.sum := by
  induction batches generalizing left with
  | nil => simp [remaining]
  | cons n more ih =>
    simp only [remaining, List.sum_cons]
    split
    · omega
    · rw [ih]; omega

structure Work where
  /-- Records or portions of a tick that are not processed yet. -/
  left : Nat
  /-- Changes that the database does not have. -/
  changed : Nat
  /-- Entries that can be dropped. -/
  idle : Nat
  /-- Until somebody may process something again. -/
  wait : Nat

/-- In any unit of time. -/
def pause : Nat := 1000

/-- While the memory is full the whole time: nothing helps, for example because others have all of it. -/
inductive Go : Work → Work → Prop
  | drop (w : Work) : 0 < w.idle → Go w { w with idle := 0 }
  | write (w : Work) : 0 < w.changed → Go w { w with changed := 0, idle := w.idle + w.changed }
  | time (w : Work) : 0 < w.wait → Go w { w with wait := w.wait - 1 }
  /-- The next portion. Only the end of a turn needs a pause. -/
  | process (w : Work) (n delay : Nat) : w.wait = 0 → 0 < n → n ≤ w.left → delay ≤ pause →
      Go w { w with left := w.left - n, changed := w.changed + n, wait := delay }

/-- **Nothing waits forever**: as long as there are records, something can be done. -/
theorem something_can_be_done (w : Work) (h : 0 < w.left) : ∃ t, Go w t := by
  by_cases hw : w.wait = 0
  · exact ⟨_, .process w 1 pause hw (by omega) h (by omega)⟩
  · exact ⟨_, .time w (by omega)⟩

/-- What is left to do, and it gets less with each step. -/
def todo (w : Work) : Nat := w.left * 2000 + w.changed * 2 + (if w.idle = 0 then 0 else 1) + w.wait

theorem each_step_counts (w t : Work) (h : Go w t) : todo t < todo w := by
  cases h with
  | drop h => simp [todo]; split <;> omega
  | write h => simp only [todo]; split <;> split <;> omega
  | time h => simp only [todo]; split <;> omega
  | process n delay hw hn hl hd =>
    unfold pause at hd
    simp only [todo]
    have : (w.left - n) * 2000 + n * 2000 = w.left * 2000 := by rw [← Nat.add_mul]; congr 1; omega
    split <;> omega

/-- **So all records are processed**, whatever is done in which order. -/
theorem everything_is_processed : ∀ (w : Work), Acc (fun t w => Go w t) w := by
  intro w
  exact Subrelation.accessible (fun h => each_step_counts _ _ h) (InvImage.accessible todo (Nat.lt_wfRel.wf.apply (todo w)))

/-- Without that exception, nothing can be done any more once everything is written and dropped. We have planted this bug. -/
theorem waiting_for_memory_is_forever (left : Nat) :
    ∀ t, Go ⟨left, 0, 0, 1⟩ t → t = ⟨left, 0, 0, 0⟩ := by
  intro t h
  cases h with
  | drop h => simp at h
  | write h => simp at h
  | time h => rfl
  | process n delay hw => simp at hw

end KStreams.Memory
