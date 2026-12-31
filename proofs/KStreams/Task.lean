import KStreams.Invariant

/-!
# What holds for a task

For every state that can be reached with any number of owners, in any order of their steps, and with
crashes at any point.
-/

namespace KStreams

variable {K V R O : Type}

section
variable {p : Processor K V R O} {input : Nat → R} {n : Nat} {s s' : Sys K V O}

/-- The committed output is the output of a run without any problems, with the same checkpoints. -/
theorem output_correct (h : Reachable p input n s) :
    s.output = outputOf p input s.history ∧ s.offset = s.history.sum :=
  ⟨h.inv.output, h.inv.offset⟩

/-- **Exactly once.** If output does not depend on where the checkpoints are, the committed output is
that of the first `offset` records: each one is in there once, in order. -/
theorem exactly_once (h : Reachable p input n s) (hf : ∀ t c, p.flush t c = []) :
    s.output = outputFrom p input 0 s.offset := by
  rw [h.inv.output, outputOf_eq p input hf, h.inv.offset]

/-- Processing more records while a commit is in flight must not change its output. Even if the answer is
lost and the commit arrives late, it can only publish what was in the checkpoint (C-4). -/
theorem checkpoint_output_is_fixed (r : Running K V O) (c : Checkpoint K V O)
    (h : r.checkpoint = some c) (more : Nat) :
    ((List.range more).foldl (fun r _ => r.process p input) r).checkpoint = some c := by
  induction more with
  | zero => exact h
  | succ n ih =>
    rw [List.range_succ, List.foldl_append]
    exact ih

/-- Cancelling an unfinished send aborts the attempt, not just the current record (F-4).
No offset or output moves and the abandoned owner can no longer commit. -/
theorem cancel_before_checkpoint (h : Reachable p input n s) (i : Nat) :
    ∃ t, Reachable p input n t ∧ t.owners i = none ∧ t.offset = s.offset ∧ t.output = s.output := by
  refine ⟨_, .step h (Nat.le_refl _) (.crash s i), ?_, rfl, rfl⟩
  simp [update]

/-- **No state gets lost.** Whatever happened, a new owner finds exactly the state that belongs to the
committed offset. In particular, recovery never fails. -/
theorem takeover (h : Reachable p input n s) :
    ∃ db, s.disk.recover s.epoch = some db ∧ db.base = state p input s.offset := by
  refine ⟨⟨s.history.length, s.history.length, state p input s.history.sum, fun _ => none⟩, ?_, ?_⟩
  · rw [h.inv.epoch]; exact good_recover p input h.inv.good
  · rw [h.inv.offset]

/-- The owner that can still write works with the right state. -/
theorem owner_state (h : Reachable p input n s) {o : Owner K V O} {r : Running K V O}
    (ho : s.owners s.writer = some o) (hr : o.phase = .running r) :
    r.state = state p input (r.last + r.count) := by
  have := h.inv.owner o ho
  rw [hr] at this
  exact this.state

/-- **Readers** see the state of a committed checkpoint: the last one, or the one before it. -/
theorem reader (h : Reachable p input n s) :
    ∃ newer older, s.history = newer ++ older ∧ newer.length ≤ 1 ∧
      s.disk.read = some (state p input older.sum) := by
  obtain ⟨recent, old, hh, ha, hb, hc⟩ := h.inv.good
  obtain ⟨m1, m2, m3⟩ := h.inv.marked
  rw [hh, List.length_append] at m2 m3
  rw [ha] at m1
  obtain ⟨newer, kept, h1, h2, h3⟩ :=
    replay_prefix p input hc (s.disk.committed - old.length) (by omega)
  refine ⟨newer, kept ++ old, by rw [hh, h1, List.append_assoc], ?_, ?_⟩
  · have := congrArg List.length h1
    rw [List.length_append] at this
    omega
  · rw [Db.read, ha, hb]; exact h3

/-- **Eviction.** An entry may be dropped from memory if it did not change since the changes were last
applied, and no apply that includes it is on its way. Reading it again gives the same value. -/
theorem evicted_entries_come_back (h : Reachable p input n s) {o : Owner K V O}
    {r : Running K V O} (ho : s.owners s.writer = some o) (hr : o.phase = .running r) {k : K}
    (hd : r.dirty k = none) (hu : r.unapplied k = none)
    (hc : ∀ c all, r.checkpoint = some c → c.all = some all → all k = none) :
    o.view.base k = r.state k := by
  have I := h.inv.owner o ho
  rw [hr] at I
  have I : RunInv p input s.history o.view r := I
  have hlast : o.view.base k = state p input r.last k := by
    have hp := I.progress
    unfold Progress at hp
    split at hp
    · rw [← hp.2.2]; simp [Table.apply, hu]
    · rename_i c hcc
      obtain ⟨-, -, ha, -⟩ := hp
      split at ha
      · rename_i all hall
        rw [← ha.1]; simp [Table.apply, hc c all hcc hall]
      · rw [← ha]; simp [Table.apply, hu]
  rw [hlast, I.state, state_add, ← I.dirty]
  simp [Table.apply, hd]

/-! ### There is always a way forward -/

/-- Any number of steps with the same input. -/
inductive Steps (p : Processor K V R O) (input : Nat → R) (n : Nat) : Sys K V O → Sys K V O → Prop
  | refl (s : Sys K V O) : Steps p input n s s
  | tail {s s' s'' : Sys K V O} :
    Steps p input n s s' → Step p input n s' s'' → Steps p input n s s''

theorem Steps.trans {s s' s'' : Sys K V O} (h : Steps p input n s s')
    (h' : Steps p input n s' s'') : Steps p input n s s'' := by
  induction h' with
  | refl => exact h
  | tail _ hs ih => exact ih.tail hs

@[simp] theorem update_update {α : Type} (f : Nat → α) (i : Nat) (x y : α) :
    update (update f i x) i y = update f i y := by
  funext j; simp only [update]; split <;> rfl

theorem Steps.process_many {s₀ : Sys K V O} (h : Steps p input n s₀ s) (m : Nat) (i : Nat)
    (o : Owner K V O) (r : Running K V O) (hi : s.owners i = some o) (hr : o.phase = .running r) (hm : r.last + r.count + m ≤ n) :
    ∃ r' : Running K V O, Steps p input n s₀
        { s with owners := update s.owners i (some { o with phase := .running r' }) } ∧
      r'.last = r.last ∧ r'.count = r.count + m ∧ r'.checkpoint = r.checkpoint ∧
      r'.epoch = r.epoch := by
  induction m with
  | zero =>
    refine ⟨r, ?_, rfl, rfl, rfl, rfl⟩
    have : update s.owners i (some { o with phase := .running r }) = s.owners := by
      funext j
      by_cases h : j = i
      · subst h; rw [update_same, hi, ← hr]
      · rw [update_other _ _ h]
    rw [this]; exact h
  | succ m ih =>
    obtain ⟨r', h', hl, hcount, hcp, he⟩ := ih (by omega)
    have hs := h'.tail (.process _ i _ r' (update_same _ _ _) rfl (by omega))
    simp only [update_update] at hs
    exact ⟨_, hs, hl, by simp only [Running.process]; omega, hcp, he⟩

/-- **No dead ends.** Whatever happened, a new owner can process and commit any part of the input that
is available. -/
theorem way_forward (h : Reachable p input n s) (m : Nat) (hm : s.offset + m ≤ n) :
    ∃ s', Steps p input n s s' ∧ s'.offset = s.offset + m := by
  have h1 := (Steps.refl s).tail (.openDb s : Step p input n s _)
  have h2 := h1.tail (.initProducer _ (s.writer + 1) _ (update_same _ _ _) rfl)
  have h3 := h2.tail (.readOffset _ (s.writer + 1) _ (update_same _ _ _) rfl)
  have hrec := good_recover p input h.inv.good
  rw [← h.inv.epoch] at hrec
  have h4 := h3.tail (.recover _ (s.writer + 1) _ s.epoch s.offset _ (update_same _ _ _) rfl hrec)
  obtain ⟨r, h5, hl, hcount, hcp, he⟩ := h4.process_many m (s.writer + 1) _ _
    (update_same _ _ _) rfl (by simpa using hm)
  have h6 := h5.tail (.start _ (s.writer + 1) _ r true (update_same _ _ _) rfl hcp)
  have h7 := h6.tail (.stage _ _ _ _ (update_same _ _ _) rfl rfl rfl)
  have h8 := h7.tail (.commit _ (s.writer + 1) _ _ _ (update_same _ _ _) rfl rfl rfl rfl)
  refine ⟨_, h8, ?_⟩
  show r.last + r.count = _
  rw [hl, hcount]; simp
end

/-! ### The order in which an owner takes over matters

An owner opens the database first, then takes the producer, then reads the offset. If it is allowed to
open the database last, state gets lost. -/

section
variable (p : Processor K V R O) (input : Nat → R)

/-- Also has owners that took the producer and read the offset, but did not open the database yet:
producer, checkpoint, offset. -/
inductive HastyReachable (n : Nat) : Sys K V O → List (Nat × Nat × Nat) → Prop
  | initial : HastyReachable n Sys.initial []
  | step {s s' : Sys K V O} {w : List (Nat × Nat × Nat)} :
    HastyReachable n s w → Step p input n s s' → HastyReachable n s' w
  | initProducer {s : Sys K V O} {w : List (Nat × Nat × Nat)} :
    HastyReachable n s w →
    HastyReachable n { s with producer := s.producer + 1 } ((s.producer + 1, s.epoch, s.offset) :: w)
  | openDb {s : Sys K V O} {producer epoch offset : Nat} {w : List (Nat × Nat × Nat)} :
    HastyReachable n s ((producer, epoch, offset) :: w) →
    HastyReachable n
      { s with
        writer := s.writer + 1
        owners := update s.owners (s.writer + 1) (some ⟨producer, s.disk, .hasOffset epoch offset⟩) }
      w

/-- Counts records. -/
def counter : Processor Unit Nat Unit Nat where
  step t _ := (fun _ => some (some ((t ()).getD 0 + 1)), [(t ()).getD 0])
  flush _ _ := []

/-- One record is committed, and its state is gone for good. -/
theorem other_order_loses_state :
    ∃ s w, HastyReachable counter (fun _ => ()) 1 s w ∧ s.offset = 1 ∧
      s.disk.recover s.epoch = none := by
  -- The first owner takes the producer, reads the offset, and hangs.
  have h := (HastyReachable.initial (p := counter) (input := fun _ => ()) (n := 1)).initProducer
  -- The second one takes over, processes the record and commits.
  have h := h.step (.openDb _)
  have h := h.step (.initProducer _ 1 _ rfl rfl)
  have h := h.step (.readOffset _ 1 _ rfl rfl)
  have h := h.step (.recover _ 1 _ _ _ _ rfl rfl rfl)
  have h := h.step (.process _ 1 _ _ rfl rfl (by decide))
  have h := h.step (.start _ 1 _ _ false rfl rfl rfl)
  have h := h.step (.stage _ _ _ _ rfl rfl rfl rfl)
  have h := h.step (.commit _ 1 _ _ _ rfl rfl rfl rfl rfl)
  -- The first one continues with its old offset, and drops the redo record.
  have h := h.openDb
  have h := h.step (.recover _ 2 _ _ _ _ rfl rfl rfl)
  have h := h.step (.flush _ _ rfl)
  exact ⟨_, _, h, rfl, rfl⟩
end

/-! ### For the network of tasks -/

section
variable {p : Processor K V R O} {input : Nat → R} {n : Nat} {s s' : Sys K V O}

/-- Committed output only grows. -/
theorem output_grows (h : Step p input n s s') : ∃ more, s'.output = s.output ++ more := by
  cases h with
  | commit i o r c => exact ⟨c.output, rfl⟩
  | _ => exact ⟨[], (List.append_nil _).symm⟩

def Phase.Within (n : Nat) : Phase K V O → Prop
  | .opened => True
  | .hasProducer => True
  | .hasOffset _ offset => offset ≤ n
  | .running r => r.last + r.count ≤ n ∧ ∀ c, r.checkpoint = some c → c.start + c.size ≤ n

theorem Phase.Within.mono {n n' : Nat} (hn : n ≤ n') {ph : Phase K V O} (h : ph.Within n) :
    ph.Within n' := by
  cases ph with
  | opened => trivial
  | hasProducer => trivial
  | hasOffset _ _ => exact Nat.le_trans h hn
  | running r => exact ⟨Nat.le_trans h.1 hn, fun c hc => Nat.le_trans (h.2 c hc) hn⟩

theorem reachable_within (h : Reachable p input n s) :
    s.offset ≤ n ∧ ∀ i o, s.owners i = some o → o.phase.Within n := by
  induction h with
  | initial n => exact ⟨Nat.zero_le _, by intro i o h; cases h⟩
  | @step n n' s s' _ hn hs ih =>
    have ih : s.offset ≤ n' ∧ ∀ i o, s.owners i = some o → o.phase.Within n' :=
      ⟨Nat.le_trans ih.1 hn, fun i o h => (ih.2 i o h).mono hn⟩
    -- Only the changed owner is of interest.
    have replace : ∀ {i : Nat} {o' : Owner K V O}, o'.phase.Within n' →
        ∀ j u, update s.owners i (some o') j = some u → u.phase.Within n' := by
      intro i o' ho' j u hu
      by_cases hj : j = i
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu; exact ho'
      · rw [update_other _ _ hj] at hu
        exact ih.2 j u hu
    cases hs with
    | openDb => exact ⟨ih.1, replace trivial⟩
    | initProducer => exact ⟨ih.1, replace trivial⟩
    | readOffset => exact ⟨ih.1, replace ih.1⟩
    | recover i o epoch offset db hi hph =>
      have := ih.2 i o hi
      rw [hph] at this
      exact ⟨ih.1, replace ⟨this, by intro c hc; cases hc⟩⟩
    | process i o r hi hph ha =>
      have := ih.2 i o hi
      rw [hph] at this
      exact ⟨ih.1, replace ⟨ha, this.2⟩⟩
    | start i o r b hi hph =>
      have := ih.2 i o hi
      rw [hph] at this
      refine ⟨ih.1, replace ⟨this.1, ?_⟩⟩
      intro c hc
      cases hc; exact this.1
    | stage o r c hi hph hc =>
      have := ih.2 _ o hi
      rw [hph] at this
      refine ⟨ih.1, replace ⟨this.1, ?_⟩⟩
      intro c' hc'
      cases hc'; exact this.2 c hc
    | commit i o r c hi hph hc =>
      have := ih.2 _ o hi
      rw [hph] at this
      refine ⟨this.2 c hc, replace ⟨this.1, ?_⟩⟩
      intro c' hc'
      cases hc'; exact this.2 c hc
    | finish i o r c hi hph hc =>
      have := ih.2 _ o hi
      rw [hph] at this
      exact ⟨ih.1, replace ⟨this.1, by intro c' hc'; cases hc'⟩⟩
    | publish i o r hi =>
      exact ⟨ih.1, replace (ih.2 _ o hi)⟩
    | flush => exact ih
    | crash i =>
      refine ⟨ih.1, fun j u hu => ih.2 j u ?_⟩
      by_cases hj : j = i
      · subst hj; simp at hu
      · have hu : update s.owners i none j = some u := hu
        rwa [update_other _ _ hj] at hu
end

end KStreams
