import KStreams.Time

/-!
# The time in a checkpoint (T-1 to T-5)

`Time` proves what a single source can promise. Here we put the sources together. As in `Time`, a takeover
keeps only the owner that can still commit (C-6). Each input's time travels with its processed position.
-/

namespace KStreams.Time

structure Input where
  pos : Nat
  time : Nat

structure Snapshot where
  time : Nat
  inputs : List Input

/-- The nonempty case takes the minimum. An empty list cannot advance a task. -/
def lowest : List Input → Nat
  | [] => 0
  | [i] => i.time
  | i :: j :: rest => min i.time (lowest (j :: rest))

/-- A new source can be behind the task. Do not go back to meet it. -/
def Snapshot.advance (s : Snapshot) (xs : List Input) : Snapshot := ⟨max s.time (lowest xs), xs⟩

theorem lowest_le {i : Input} {xs : List Input} (h : i ∈ xs) : lowest xs ≤ i.time := by
  induction xs with
  | nil => cases h
  | cons x xs ih =>
    cases xs with
    | nil => rw [List.mem_singleton] at h; subst i; exact Nat.le_refl _
    | cons y ys =>
      rw [lowest]
      rcases List.mem_cons.mp h with rfl | hi
      · exact Nat.min_le_left _ _
      · exact Nat.le_trans (Nat.min_le_right _ _) (ih hi)

/-- If the previous task time and the record highs (T-2, clipped at the time of each slice) would not
make the record late, neither can silence or any other source. -/
theorem outside_source {idle grace high : Nat} {s : Snapshot} {xs : List Input} {q : Quiet}
    {r : Nat × Nat} (h : QuietReachable idle grace false q) (hr : q.log[q.pos]? = some r)
    (hi : ⟨q.pos, max high q.now⟩ ∈ xs) (hp : s.time ≤ r.2 + grace) (hh : high ≤ r.2 + grace) :
    (s.advance xs).time ≤ r.2 + grace :=
  Nat.max_le.mpr ⟨hp, Nat.le_trans (lowest_le hi) (Nat.max_le.mpr ⟨hh, not_late_because_of_quiet h hr⟩)⟩

/-- No record high is used for a written topic, even when the other sources are outside topics. -/
theorem written_source {writers grace : Nat} {s : Snapshot} {xs : List Input} {w : World} {e : Entry}
    (h : Reachable writers grace false w) (he : w.log[w.pos]? = some e) (hc : e.status = .committed)
    (hi : ⟨w.pos, w.now⟩ ∈ xs) (hp : s.time ≤ e.timestamp + grace) :
    (s.advance xs).time ≤ e.timestamp + grace :=
  Nat.max_le.mpr ⟨hp, Nat.le_trans (lowest_le hi) (not_late_because_of_others h he hc)⟩

structure Task where
  epoch : Nat
  saved : Snapshot
  live : Snapshot
  dirty : Bool
  /-- Snapshot and whether the commit needs a new number. -/
  pending : Option (Snapshot × Bool)

def resume (n : Nat) (s : Snapshot) : Task := ⟨n, s, s, false, none⟩

inductive Move : Task → Task → Prop
  | takeover (t) : Move t (resume t.epoch t.saved)
  /-- One or several inputs have moved. Records, state changes or output set the dirty bit. -/
  | process (t xs changed) : Move t { t with live := t.live.advance xs, dirty := t.dirty || changed }
  | start (t) : t.pending = none → (t.dirty = true ∨ t.saved.time < t.live.time) →
    Move t { t with pending := some (t.live, t.dirty), dirty := false }
  | commit (t s regular) : t.pending = some (s, regular) →
    Move t { t with saved := s, epoch := if regular then t.epoch + 1 else t.epoch, pending := none }

inductive Run : Task → Task → Prop
  | refl (t) : Run t t
  | step {a b c} : Run a b → Move b c → Run a c

def Ordered (t : Task) : Prop := t.saved.time ≤ t.live.time ∧
  ∀ s b, t.pending = some (s, b) → t.saved.time ≤ s.time ∧ s.time ≤ t.live.time

theorem Move.ordered {t t'} (h : Move t t') (o : Ordered t) : Ordered t' ∧ t.saved.time ≤ t'.saved.time := by
  cases h with
  | takeover => exact ⟨⟨Nat.le_refl _, fun _ _ e => by cases e⟩, Nat.le_refl _⟩
  | process xs changed =>
    have hp : t.live.time ≤ (t.live.advance xs).time := Nat.le_max_left _ _
    exact ⟨⟨Nat.le_trans o.1 hp, fun s b e =>
      ⟨(o.2 s b e).1, Nat.le_trans (o.2 s b e).2 hp⟩⟩, Nat.le_refl _⟩
  | start =>
    refine ⟨⟨o.1, ?_⟩, Nat.le_refl _⟩
    intro s b e; cases e; exact ⟨o.1, Nat.le_refl _⟩
  | commit s b e => exact ⟨⟨(o.2 s b e).2, fun _ _ h => by cases h⟩, (o.2 s b e).1⟩

/-- From any committed snapshot, even if a takeover happens between start and commit or a slice runs while
committing, the saved time never goes back. Includes commits at the same epoch. -/
theorem committed_time {n s t} (h : Run (resume n s) t) : Ordered t ∧ s.time ≤ t.saved.time := by
  induction h with
  | refl => exact ⟨⟨Nat.le_refl _, fun _ _ e => by cases e⟩, Nat.le_refl _⟩
  | step _ m ih =>
    have h := m.ordered ih.1
    exact ⟨h.1, Nat.le_trans ih.2 h.2⟩

/-! ## A quiet chain

At each layer all records have been read. The first layer can use the time of a question less `idle`.
Subsequent layers can ask for any lower bound of the writers' committed times (`Step.askTimes`), because
there is no more input between the question and reaching the end. No record or new epoch is required.
-/

theorem quiet_offer {q : Quiet} {idle grace : Nat} (h : QuietReachable idle grace false q)
    (done : q.pos = q.log.length) : ∃ q', QuietReachable idle grace false q' ∧ q.clock - idle ≤ q'.now := by
  have asked := h.step (.ask _)
  have answered := asked.step (.answer _ q.clock rfl)
  exact ⟨_, answered.step (.advance _ q.clock q.log.length rfl (Nat.le_of_eq done.symm)), Nat.le_max_right _ _⟩

/-- Even a partition at position zero can report time. -/
def report (m : Nat) (i : Input) : Input := { i with time := max i.time m }

theorem reported {xs : List Input} (ne : xs ≠ []) (m : Nat) : m ≤ lowest (xs.map (report m)) := by
  induction xs with
  | nil => exact False.elim (ne rfl)
  | cons x xs ih =>
    cases xs with
    | nil => exact Nat.le_max_right _ _
    | cons y ys =>
      rw [List.map_cons, List.map_cons, lowest]
      exact Nat.le_min.mpr ⟨Nat.le_max_right _ _, ih (by simp)⟩

/-- One step of propagation, from a quiescent checkpoint. No other changes are made. -/
inductive Pass (m : Nat) : Snapshot → Snapshot → Prop
  | enough (s : Snapshot) : m ≤ s.time → Pass m s s
  | publish (s : Snapshot) : s.time < m → Pass m s (s.advance (s.inputs.map (report m)))

theorem idle_commit (m n : Nat) (s : Snapshot) (ne : s.inputs ≠ []) :
    ∃ r, Pass m s r ∧ Run (resume n s) (resume n r) ∧ m ≤ r.time := by
  by_cases hs : m ≤ s.time
  · exact ⟨s, .enough _ hs, .refl _, hs⟩
  let xs := s.inputs.map (report m)
  have hm : m ≤ (s.advance xs).time := Nat.le_trans (reported ne m) (Nat.le_max_right _ _)
  have move := (Run.refl (resume n s)).step (.process _ xs false)
  have advanced := Nat.lt_of_lt_of_le (Nat.lt_of_not_ge hs) hm
  have started := move.step (.start _ rfl (.inr advanced))
  exact ⟨_, .publish _ (Nat.lt_of_not_ge hs), started.step (.commit _ _ false rfl), hm⟩

abbrev Layer := List (Nat × Snapshot)

inductive Publish (m : Nat) : Layer → Layer → Prop
  | nil : Publish m [] []
  | cons {n s r xs ys} : Pass m s r → Run (resume n s) (resume n r) → Publish m xs ys →
    Publish m ((n, s) :: xs) ((n, r) :: ys)

/-- All the tasks of a layer can advance before the next layer is polled. `m` is the lower bound offered
by the previous layer. It must hold for every writer in this one before it can be offered to the next. -/
inductive Propagate (m : Nat) : List Layer → List Layer → Prop
  | nil : Propagate m [] []
  | layer {xs ys rest rest'} :
    Publish m xs ys →
    (∀ y ∈ ys, m ≤ y.2.time) → Propagate m rest rest' → Propagate m (xs :: rest) (ys :: rest')

theorem publish_layer (m : Nat) (xs : Layer) (ne : ∀ x ∈ xs, x.2.inputs ≠ []) :
    ∃ ys, Publish m xs ys ∧ ∀ y ∈ ys, m ≤ y.2.time := by
  induction xs with
  | nil => exact ⟨[], .nil, by simp⟩
  | cons x xs ih =>
    obtain ⟨ys, hp, hall⟩ := ih (fun y hy => ne y (List.mem_cons_of_mem _ hy))
    obtain ⟨r, p, step, hm⟩ := idle_commit m x.1 x.2 (ne x List.mem_cons_self)
    refine ⟨(x.1, r) :: ys, .cons p step hp, ?_⟩
    intro y hy
    rcases List.mem_cons.mp hy with rfl | hy
    · exact hm
    · exact hall y hy

theorem quiet_chain (m : Nat) (layers : List Layer) (ne : ∀ xs ∈ layers, ∀ x ∈ xs, x.2.inputs ≠ []) :
    ∃ after, Propagate m layers after ∧ ∀ ys ∈ after, ∀ y ∈ ys, m ≤ y.2.time := by
  induction layers with
  | nil => exact ⟨[], .nil, by simp⟩
  | cons xs rest ih =>
    obtain ⟨ys, hp, hall⟩ := publish_layer m xs (ne xs List.mem_cons_self)
    obtain ⟨rest', h, hr⟩ := ih (fun ts ht => ne ts (List.mem_cons_of_mem _ ht))
    refine ⟨ys :: rest', .layer hp hall h, ?_⟩
    intro ts ht
    rcases List.mem_cons.mp ht with rfl | ht
    · exact hall
    · exact hr ts ht

end KStreams.Time
