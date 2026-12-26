import KStreams.Sink

/-!
A table that many tasks write to, with one commit for all of them (O-6 to O-9 in `docs/spec`).

An Iceberg table has a version, and a commit only works for the version that it was made for. It replaces the whole list of
how far each task is. And to replace a row, a task has to know where the old one is, so it keeps an index of its rows,
which has to fit to the table, whoever has written to it last.
-/

namespace KStreams.SharedSink

open Sink (Sys between)

/-! ## One commit for many tasks

Each instance has a committer. It looks at the table, collects what its tasks want to write, and commits all of it together. -/

section group
variable {A : Type}

structure World (A : Type) where
  /-- The rows and the number of each task. They are in one table, and `rows` are those of the task. -/
  tasks : Nat → Sys A
  version : Nat
  /-- What committers have seen at some time: the version, and the numbers of all tasks. -/
  seen : List (Nat × (Nat → Nat))

def World.init : World A := ⟨fun _ => Sink.init, 0, []⟩

/-- One commit. `last t` is the last checkpoint of task `t` that is in it, if there is one. The numbers of all others are
written again as they were seen. -/
def commit (tasks : Nat → Sys A) (numbers : Nat → Nat) (last : Nat → Option Nat) (t : Nat) : Sys A :=
  match last t with
  | none => { tasks t with number := numbers t }
  | some b => { tasks t with rows := (tasks t).rows ++ between (tasks t).committed (numbers t) b, number := b }

/-- `careless` catalogs do not look at the version. -/
inductive Step (careless : Bool) : World A → World A → Prop where
  /-- Something that concerns a single task and not the table: a checkpoint, or items that are deleted. -/
  | checkpoint {w} (t : Nat) (new : List A) :
      Step careless w { w with tasks := fun u => if u = t then { w.tasks t with committed := (w.tasks t).committed ++ [new] } else w.tasks u }
  | delete {w} (t n : Nat) (ho : (w.tasks t).deleted ≤ n) (h : n ≤ (w.tasks t).number) :
      Step careless w { w with tasks := fun u => if u = t then { w.tasks t with deleted := n } else w.tasks u }
  | look {w} : Step careless w { w with seen := (w.version, fun t => (w.tasks t).number) :: w.seen }
  /-- With what somebody has seen at any time before. The writers have compared their numbers with that. -/
  | commit {w} (v : Nat) (numbers : Nat → Nat) (last : Nat → Option Nat) (h : (v, numbers) ∈ w.seen)
      (hv : careless = false → v = w.version)
      (hw : ∀ t b, last t = some b →
        (w.tasks t).deleted ≤ numbers t ∧ numbers t ≤ b ∧ b ≤ (w.tasks t).committed.length) :
      Step careless w { w with tasks := commit w.tasks numbers last, version := w.version + 1 }
  /-- Another program changes the table, and leaves the numbers as they are. -/
  | other {w} : Step careless w { w with version := w.version + 1 }

inductive Reachable (careless : Bool) : World A → Prop where
  | init : Reachable careless World.init
  | step {w w'} (h : Reachable careless w) (hs : Step careless w w') : Reachable careless w'

structure GroupInv (w : World A) : Prop where
  alone : ∀ t, Sink.Reachable false (w.tasks t)
  seen : ∀ v numbers, (v, numbers) ∈ w.seen → v ≤ w.version ∧ (v = w.version → ∀ t, numbers t = (w.tasks t).number)

theorem groupInv {w : World A} (h : Reachable false w) : GroupInv w := by
  induction h with
  | init => exact ⟨fun _ => .init, fun _ _ h => by cases h⟩
  | @step w w' _ hs ih =>
    cases hs with
    | checkpoint t new =>
      refine ⟨fun u => ?_, fun v n h => ⟨(ih.seen v n h).1, fun hv u => ?_⟩⟩
      · show Sink.Reachable false (if u = t then _ else _)
        split
        · exact (ih.alone t).step (.commit new)
        · exact ih.alone u
      · show n u = (if u = t then _ else _ : Sys A).number
        have := (ih.seen v n h).2 hv u
        split
        · rename_i e; subst e; exact this
        · exact this
    | delete t k ho hk =>
      refine ⟨fun u => ?_, fun v n h => ⟨(ih.seen v n h).1, fun hv u => ?_⟩⟩
      · show Sink.Reachable false (if u = t then _ else _)
        split
        · exact (ih.alone t).step (.delete k ho hk)
        · exact ih.alone u
      · show n u = (if u = t then _ else _ : Sys A).number
        have := (ih.seen v n h).2 hv u
        split
        · rename_i e; subst e; exact this
        · exact this
    | look =>
      refine ⟨ih.alone, fun v n h => ?_⟩
      rcases List.mem_cons.mp h with h | h
      · cases h; exact ⟨Nat.le_refl _, fun _ _ => rfl⟩
      · exact ih.seen v n h
    | commit v numbers last h hv hw =>
      have hn := (ih.seen v numbers h).2 (hv rfl)
      refine ⟨fun t => ?_, fun v' n h' => ?_⟩
      · show Sink.Reachable false (commit w.tasks numbers last t)
        unfold commit
        split
        · rw [hn t]; exact ih.alone t
        · rename_i b hb
          have ⟨h1, h2, h3⟩ := hw t b hb
          exact (ih.alone t).step (.write (numbers t) b h1 h2 h3 (fun _ => (hn t).symm))
      · have := (ih.seen v' n h').1
        refine ⟨Nat.le_succ_of_le this, fun e => ?_⟩
        have e : v' = w.version + 1 := e
        omega
    | other =>
      refine ⟨ih.alone, fun v n h => ?_⟩
      have := (ih.seen v n h).1
      refine ⟨Nat.le_succ_of_le this, fun e => ?_⟩
      have e : v = w.version + 1 := e
      omega

/-- **A common commit is as good as one for each task.** So everything that is proven for a sink holds for each task that
writes to the table. -/
theorem each_task_alone {w : World A} (h : Reachable false w) (t : Nat) : Sink.Reachable false (w.tasks t) :=
  (groupInv h).alone t

/-- **Exactly once**, for each task: the table has the rows of its first checkpoints, and the number says how many. -/
theorem exactly_once {w : World A} (h : Reachable false w) (t : Nat) :
    (w.tasks t).rows = ((w.tasks t).committed.take (w.tasks t).number).flatten :=
  Sink.exactly_once (each_task_alone h t)

/-- Two instances commit for different tasks. If the catalog does not look at the version, the second one resets the number of
the first, and its rows are written again. -/
theorem careless_writes_twice :
    ∃ w : World Unit, Reachable true w ∧ (w.tasks 0).committed.flatten.length = 1 ∧ (w.tasks 0).rows.length = 2 := by
  let only : Nat → Option Nat := fun t => if t = 0 then some 1 else none
  have w1 := (Reachable.init (A := Unit) (careless := true)).step (.checkpoint 0 [()])
  have w2 := w1.step .look
  have w3 := w2.step (.commit 0 _ only (List.mem_cons_self ..) (fun c => by cases c) (by
    intro t b hb
    by_cases e : t = 0
    · subst e; cases hb; exact ⟨Nat.le_refl _, Nat.zero_le _, Nat.le_refl _⟩
    · simp [only, e] at hb))
  have w4 := w3.step (.commit 0 _ only (List.mem_cons_self ..) (fun c => by cases c) (by
    intro t b hb
    by_cases e : t = 0
    · subst e; cases hb; exact ⟨Nat.le_refl _, Nat.zero_le _, Nat.le_refl _⟩
    · simp [only, e] at hb))
  exact ⟨_, w4, rfl, rfl⟩

end group

/-! ## The index fits to the table

This is about a single task. Its index is in the database of the task, where only the newest owner can write. An owner first
saves what an attempt would change in the index, and then tries to commit. An old owner may still commit an attempt that it
has saved before it was locked out, at any time. So the table says which attempt was the last one that worked. -/

section index

structure Attempt where
  id : Nat
  /-- The number that the table has to have. -/
  «from» : Nat
  to : Nat
  /-- The attempt after which the index was as it was used for this one. -/
  base : Nat
  deriving DecidableEq

structure Index where
  /-- In the table: the number of the task, and its last attempt. -/
  number : Nat
  last : Nat
  /-- All pairs of them that there have been. -/
  past : List (Nat × Nat)
  /-- Attempts that may still reach the catalog, even if nobody waits for them any more. -/
  flying : List Attempt
  /-- In the database: the attempt after which the index is, and the attempts that are saved. -/
  applied : Nat
  saved : List Attempt
  /-- What the owner has read from the table. -/
  read : Option (Nat × Nat)
  /-- The same, after the index was brought there. -/
  ready : Option (Nat × Nat)
  next : Nat

def Index.init : Index := ⟨0, 0, [(0, 0)], [], 0, [], none, none, 1⟩

/-- A `hasty` owner forgets all attempts that are not in the table when it looks. -/
inductive IStep (hasty : Bool) : Index → Index → Prop where
  | takeover {s} : IStep hasty s { s with read := none, ready := none }
  | read {s} : IStep hasty s { s with read := some (s.number, s.last), ready := none }
  /-- The last attempt is saved: the index gets its changes. -/
  | apply {s} (p : Nat) (a : Attempt) (hr : s.read = some (p, a.id)) (ha : a ∈ s.saved) :
      IStep hasty s { s with applied := a.id, saved := s.saved.filter (·.id ≠ a.id) }
  /-- The index is built from the rows that the table had when it was read. The table may have moved on since then. -/
  | rebuild {s} (p i : Nat) (hr : s.read = some (p, i)) :
      IStep hasty s { s with applied := i, saved := s.saved.filter (·.id ≠ i), ready := none }
  /-- Attempts that expect an older number cannot work any more. -/
  | forget {s} (p i : Nat) (hr : s.read = some (p, i)) (ha : hasty = false → s.applied = i) :
      IStep hasty s { s with saved := s.saved.filter (fun a => p ≤ a.from ∧ hasty = false) }
  | ready {s} (p : Nat) (hr : s.read = some (p, s.applied)) : IStep hasty s { s with ready := some (p, s.applied) }
  | save {s} (p i to : Nat) (hr : s.ready = some (p, i)) (hp : p < to) :
      IStep hasty s { s with
        flying := ⟨s.next, p, to, i⟩ :: s.flying, saved := ⟨s.next, p, to, i⟩ :: s.saved, next := s.next + 1 }
  /-- An attempt of any owner works, if the table has the number that it expects. -/
  | commit {s} (a : Attempt) (ha : a ∈ s.flying) (hn : a.from = s.number) :
      IStep hasty s { s with number := a.to, last := a.id, past := (a.to, a.id) :: s.past }

inductive IReachable (hasty : Bool) : Index → Prop where
  | init : IReachable hasty Index.init
  | step {s s'} (h : IReachable hasty s) (hs : IStep hasty s s') : IReachable hasty s'

structure IInv (s : Index) : Prop where
  now : (s.number, s.last) ∈ s.past
  past : ∀ p i, (p, i) ∈ s.past → p ≤ s.number ∧ i < s.next ∧ (p = s.number ↔ i = s.last)
  once : ∀ p q i, (p, i) ∈ s.past → (q, i) ∈ s.past → p = q
  read : ∀ x, s.read = some x → x ∈ s.past
  /-- As long as the owner has not looked again, the index stays where it has brought it. -/
  ready : ∀ x, s.ready = some x → s.read = some x ∧ x.2 = s.applied
  flying : ∀ a ∈ s.flying, a.from < a.to ∧ a.id < s.next ∧ (a.from, a.base) ∈ s.past
  ids : ∀ a ∈ s.flying, ∀ b ∈ s.flying, a.id = b.id → a = b
  /-- An attempt that has worked expects an older number. -/
  done : ∀ a ∈ s.flying, ∀ p, (p, a.id) ∈ s.past → a.from < s.number
  saved : ∀ a ∈ s.saved, a ∈ s.flying
  /-- One that can still work is saved, and the index is where it was. -/
  open_ : ∀ a ∈ s.flying, a.from = s.number → a ∈ s.saved ∧ s.applied = s.last
  /-- If an attempt that has worked is still saved, it is the last one, and the only one that the index does not have. -/
  waiting : ∀ a ∈ s.saved, ∀ p, (p, a.id) ∈ s.past → a.id = s.last ∧ a.base = s.applied
  found : s.applied = s.last ∨ ∃ a ∈ s.saved, a.id = s.last
  base : ∀ a ∈ s.flying, a.base < a.id
  /-- After the owner has looked, at most one attempt can still work, and it is saved. -/
  late : ∀ p i, s.read = some (p, i) →
    i = s.last ∨ (∃ b ∈ s.saved, b.id = s.last ∧ b.base = i) ∧ ∀ a ∈ s.flying, a.from ≠ s.number

theorem iinv {s : Index} (h : IReachable false s) : IInv s := by
  induction h with
  | init =>
    refine ⟨List.mem_cons_self .., ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, .inl rfl, ?_, ?_⟩ <;>
      simp [Index.init]
  | @step s s' _ hs ih =>
    cases hs with
    | takeover =>
      exact { ih with read := (fun _ h => by cases h), ready := (fun _ h => by cases h), late := (fun _ _ h => by cases h) }
    | read =>
      refine { ih with read := (fun x h => ?_), ready := (fun _ h => by cases h), late := (fun p i h => ?_) }
      · cases h; exact ih.now
      · cases h; exact .inl rfl
    | apply p a hr ha =>
      have hp := ih.read _ hr
      have ⟨hl, hb⟩ := ih.waiting a ha p hp
      have hlt := ih.base a (ih.saved a ha)
      have none_open : ∀ b ∈ s.flying, b.from = s.number → False := fun b hb' hn => by
        have := (ih.open_ b hb' hn).2; omega
      refine { ih with ready := ?_, saved := ?_, open_ := ?_, waiting := ?_, found := .inl hl, late := ?_ }
      · intro x hx
        have ⟨h1, h2⟩ := ih.ready x hx
        rw [hr] at h1; cases h1
        exact ⟨hr, rfl⟩
      · intro b hb'; exact ih.saved b (List.mem_filter.mp hb').1
      · intro b hb' hn; exact (none_open b hb' hn).elim
      · intro b hb' q hq
        have ⟨h1, h2⟩ := List.mem_filter.mp hb'
        have := (ih.waiting b h1 q hq).1
        simp only [decide_eq_true_eq] at h2
        exact (h2 (this.trans hl.symm)).elim
      · intro q i h
        rw [hr] at h; cases h; exact .inl hl
    | rebuild p i hr =>
      have hl := ih.late p i hr
      refine { ih with ready := (fun _ h => by cases h), saved := ?_, open_ := ?_, waiting := ?_, found := ?_, late := ?_ }
      · intro b hb; exact ih.saved b (List.mem_filter.mp hb).1
      · intro b hb hn
        rcases hl with hl | ⟨_, hl⟩
        · refine ⟨List.mem_filter.mpr ⟨(ih.open_ b hb hn).1, ?_⟩, hl⟩
          simp only [decide_eq_true_eq]
          intro e
          have hn : b.from = s.number := hn
          have := ih.done b hb s.number (e.trans hl ▸ ih.now); omega
        · exact (hl b hb hn).elim
      · intro b hb q hq
        have ⟨h1, h2⟩ := List.mem_filter.mp hb
        have h3 := (ih.waiting b h1 q hq).1
        simp only [decide_eq_true_eq] at h2
        rcases hl with hl | ⟨⟨a, x, y, z⟩, _⟩
        · exact (h2 (h3.trans hl.symm)).elim
        · have := ih.ids b (ih.saved b h1) a (ih.saved a x) (h3.trans y.symm)
          subst this; exact ⟨h3, z⟩
      · rcases hl with hl | ⟨⟨a, x, y, z⟩, _⟩
        · exact .inl hl
        · refine .inr ⟨a, List.mem_filter.mpr ⟨x, ?_⟩, y⟩
          have := ih.base a (ih.saved a x)
          simp only [decide_eq_true_eq]; omega
      · intro q j h
        rw [hr] at h; cases h
        rcases hl with hl | ⟨⟨a, x, y, z⟩, w⟩
        · exact .inl hl
        · refine .inr ⟨⟨a, List.mem_filter.mpr ⟨x, ?_⟩, y, z⟩, w⟩
          have := ih.base a (ih.saved a x)
          simp only [decide_eq_true_eq]; omega
    | forget p i hr ha =>
      have ha := ha rfl
      have hp := ih.read _ hr
      have keep : ∀ a ∈ s.saved, p ≤ a.from → a ∈ s.saved.filter (fun a => p ≤ a.from ∧ false = false) :=
        fun a h1 h2 => List.mem_filter.mpr ⟨h1, by simpa using h2⟩
      have stays : ∀ a ∈ s.saved, a.id = s.last → p ≤ a.from := fun a h1 h2 => by
        have hw := (ih.waiting a h1 s.number (h2 ▸ ih.now)).2
        have hf := (ih.flying a (ih.saved a h1)).2.2
        rw [hw, ha] at hf
        exact Nat.le_of_eq (ih.once _ _ _ hp hf)
      refine { ih with saved := ?_, open_ := ?_, waiting := ?_, found := ?_, late := ?_ }
      · intro b hb; exact ih.saved b (List.mem_filter.mp hb).1
      · intro b hb hn
        have ⟨h1, h2⟩ := ih.open_ b hb hn
        exact ⟨keep b h1 (hn ▸ (ih.past p i hp).1), h2⟩
      · intro b hb; exact ih.waiting b (List.mem_filter.mp hb).1
      · rcases ih.found with h | ⟨a, h1, h2⟩
        · exact .inl h
        · exact .inr ⟨a, keep a h1 (stays a h1 h2), h2⟩
      · intro q j h
        rcases ih.late q j h with h | ⟨⟨a, x, y, z⟩, w⟩
        · exact .inl h
        · exact .inr ⟨⟨a, keep a x (stays a x y), y, z⟩, w⟩
    | ready p hr =>
      refine { ih with ready := fun x h => ?_ }
      cases h; exact ⟨hr, rfl⟩
    | save p i to hr hp =>
      have ⟨h1, h2⟩ := ih.ready _ hr
      have hpast := ih.read _ h1
      have old : ∀ q j, (q, j) ∈ s.past → j ≠ s.next := fun q j h => Nat.ne_of_lt (ih.past q j h).2.1
      refine { ih with past := ?_, flying := ?_, ids := ?_, done := ?_, saved := ?_, open_ := ?_, waiting := ?_, found := ?_, base := ?_, late := ?_ }
      · intro q j h
        have ⟨a, b, c⟩ := ih.past q j h
        exact ⟨a, Nat.lt_succ_of_lt b, c⟩
      · intro a ha
        rcases List.mem_cons.mp ha with e | ha
        · subst e; exact ⟨hp, Nat.lt_succ_self _, hpast⟩
        · have ⟨x, y, z⟩ := ih.flying a ha
          exact ⟨x, Nat.lt_succ_of_lt y, z⟩
      · intro a ha b hb e
        rcases List.mem_cons.mp ha with ea | ha <;> rcases List.mem_cons.mp hb with eb | hb
        · rw [ea, eb]
        · subst ea; have := (ih.flying b hb).2.1; have e : s.next = b.id := e; omega
        · subst eb; have := (ih.flying a ha).2.1; have e : a.id = s.next := e; omega
        · exact ih.ids a ha b hb e
      · intro a ha q hq
        rcases List.mem_cons.mp ha with e | ha
        · subst e; exact (old q _ hq rfl).elim
        · exact ih.done a ha q hq
      · intro a ha
        rcases List.mem_cons.mp ha with e | ha
        · exact e ▸ List.mem_cons_self ..
        · exact List.mem_cons_of_mem _ (ih.saved a ha)
      · intro a ha hn
        rcases List.mem_cons.mp ha with e | ha
        · subst e
          have hn : p = s.number := hn
          exact ⟨List.mem_cons_self .., h2.symm.trans ((ih.past p i hpast).2.2.mp hn)⟩
        · have ⟨x, y⟩ := ih.open_ a ha hn
          exact ⟨List.mem_cons_of_mem _ x, y⟩
      · intro a ha q hq
        rcases List.mem_cons.mp ha with e | ha
        · subst e; exact (old q _ hq rfl).elim
        · exact ih.waiting a ha q hq
      · rcases ih.found with h | ⟨a, x, y⟩
        · exact .inl h
        · exact .inr ⟨a, List.mem_cons_of_mem _ x, y⟩
      · intro a ha
        rcases List.mem_cons.mp ha with e | ha
        · subst e; exact (ih.past p i hpast).2.1
        · exact ih.base a ha
      · intro q j h
        have h : s.read = some (q, j) := h
        rw [h1] at h; cases h
        rcases ih.late p i h1 with h | ⟨⟨a, x, y, z⟩, w⟩
        · exact .inl h
        · refine .inr ⟨⟨a, List.mem_cons_of_mem _ x, y, z⟩, fun b hb => ?_⟩
          rcases List.mem_cons.mp hb with e | hb
          · subst e
            intro hn
            have hn : p = s.number := hn
            have := (ih.past p i hpast).2.2.mp hn
            have := ih.base a (ih.saved a x)
            omega
          · exact w b hb
    | commit a ha hn =>
      have ⟨hlt, hid, hb⟩ := ih.flying a ha
      have ⟨hsaved, happ⟩ := ih.open_ a ha hn
      have hbase : a.base = s.last := (ih.past _ _ hb).2.2.mp hn
      have fresh : ∀ q, (q, a.id) ∉ s.past := fun q hq => by have := ih.done a ha q hq; omega
      refine { ih with now := List.mem_cons_self .., past := ?_, once := ?_, read := ?_, flying := ?_, done := ?_, open_ := ?_, waiting := ?_, found := .inr ⟨a, hsaved, rfl⟩, late := ?_ }
      · intro q j h
        rcases List.mem_cons.mp h with e | h
        · cases e; exact ⟨Nat.le_refl _, hid, by simp⟩
        · have ⟨x, y, _⟩ := ih.past q j h
          have lt : q < a.to := by omega
          refine ⟨Nat.le_of_lt lt, y, fun e => ?_, fun e => ?_⟩
          · have e : q = a.to := e; omega
          · have e : j = a.id := e; subst e; exact (fresh q h).elim
      · intro p q i h1 h2
        rcases List.mem_cons.mp h1 with e1 | h1 <;> rcases List.mem_cons.mp h2 with e2 | h2
        · cases e1; cases e2; rfl
        · cases e1; exact (fresh q h2).elim
        · cases e2; exact (fresh p h1).elim
        · exact ih.once p q i h1 h2
      · intro x hx; exact List.mem_cons_of_mem _ (ih.read x hx)
      · intro b hb'
        have ⟨x, y, z⟩ := ih.flying b hb'
        exact ⟨x, y, List.mem_cons_of_mem _ z⟩
      · intro b hb' q hq
        show b.from < a.to
        rcases List.mem_cons.mp hq with e | hq
        · have : b.id = a.id := (Prod.mk.inj e).2
          have := ih.ids b hb' a ha this
          subst this; exact hlt
        · have := ih.done b hb' q hq; omega
      · intro b hb' e
        have e : b.from = a.to := e
        have := (ih.past _ _ (ih.flying b hb').2.2).1
        omega
      · intro b hb' q hq
        show b.id = a.id ∧ b.base = s.applied
        rcases List.mem_cons.mp hq with e | hq
        · have e : b.id = a.id := (Prod.mk.inj e).2
          have := ih.ids b (ih.saved b hb') a ha e
          subst this; exact ⟨rfl, hbase.trans happ.symm⟩
        · have ⟨x, y⟩ := ih.waiting b hb' q hq
          have := ih.base b (ih.saved b hb')
          omega
      · intro q j h
        rcases ih.late q j h with h | ⟨_, w⟩
        · refine .inr ⟨⟨a, hsaved, rfl, hbase.trans h.symm⟩, fun b hb' e => ?_⟩
          have e : b.from = a.to := e
          have := (ih.past _ _ (ih.flying b hb').2.2).1
          omega
        · exact (w a ha hn).elim

/-- **What commits has used the right index**: the one after the last attempt that is in the table. So it deletes the rows that
the table really has, also if it comes from an old owner that wakes up. -/
theorem right_index {s : Index} (h : IReachable false s) (a : Attempt) (ha : a ∈ s.flying) (hn : a.from = s.number) :
    a.base = s.last :=
  ((iinv h).past _ _ ((iinv h).flying a ha).2.2).2.2.mp hn

/-- **The index can always follow.** It is where the table is, or one saved attempt behind. So nobody has to read the table to
build it again, whatever crashes. -/
theorem index_follows {s : Index} (h : IReachable false s) :
    s.applied = s.last ∨ ∃ a ∈ s.saved, a.id = s.last ∧ a.base = s.applied := by
  have i := iinv h
  rcases i.found with h | ⟨a, h1, h2⟩
  · exact .inl h
  · exact .inr ⟨a, h1, h2, (i.waiting a h1 s.number (h2 ▸ i.now)).2⟩

/-- An owner that forgets an attempt because it is not in the table yet can lose it: the old owner commits it afterwards. -/
theorem hasty_loses_the_index :
    ∃ s, IReachable true s ∧ s.applied ≠ s.last ∧ ∀ a ∈ s.saved, a.id ≠ s.last := by
  have s1 := (IReachable.init (hasty := true)).step .read
  have s2 := s1.step (.ready 0 rfl)
  have s3 := s2.step (.save 0 0 1 rfl (Nat.lt_succ_self 0))
  have s4 := s3.step .takeover
  have s5 := s4.step .read
  have s6 := s5.step (.forget 0 0 rfl (fun c => by cases c))
  have s7 := s6.step (.commit ⟨1, 0, 1, 0⟩ (List.mem_cons_self ..) rfl)
  exact ⟨_, s7, by decide, by simp⟩

end index

/-! ## One row per key

Places are never used twice. Tasks do not have keys in common, and the partition is part of the key here. -/

section rows
variable {K V : Type} [DecidableEq K]

structure Table (K V : Type) where
  /-- The rows that are not deleted, by their place: file and position. -/
  rows : Nat → Option (K × V)
  index : K → Option Nat
  /-- What the stream has said last about each key. -/
  newest : K → Option V

/-- Deletes the row that the index points to. -/
def without (t : Table K V) (k : K) : Nat → Option (K × V) := fun p => if t.index k = some p then none else t.rows p

inductive RStep : Table K V → Table K V → Prop where
  | put {t} (k : K) (v : V) (new : Nat) (h : t.rows new = none) :
      RStep t ⟨fun p => if p = new then some (k, v) else without t k p,
        fun j => if j = k then some new else t.index j, fun j => if j = k then some v else t.newest j⟩
  | delete {t} (k : K) :
      RStep t ⟨without t k, fun j => if j = k then none else t.index j, fun j => if j = k then none else t.newest j⟩
  /-- A row is copied to another file, when small files are merged. -/
  | move {t} (k : K) (v : V) (old new : Nat) (ho : t.rows old = some (k, v)) (h : t.rows new = none) :
      RStep t ⟨fun p => if p = new then some (k, v) else without t k p,
        fun j => if j = k then some new else t.index j, t.newest⟩

inductive RReachable : Table K V → Prop where
  | init : RReachable ⟨fun _ => none, fun _ => none, fun _ => none⟩
  | step {t t'} (h : RReachable t) (hs : RStep t t') : RReachable t'

structure RInv (t : Table K V) : Prop where
  /-- The index knows the place of each row. -/
  known : ∀ p k v, t.rows p = some (k, v) → t.index k = some p
  right : ∀ k p, t.index k = some p → ∃ v, t.rows p = some (k, v) ∧ t.newest k = some v
  none : ∀ k, t.index k = none → t.newest k = none

private theorem put_inv {t : Table K V} (i : RInv t) (k : K) (v : V) (new : Nat) (h : t.rows new = none) (newest : K → Option V)
    (h1 : newest k = some v) (h2 : ∀ j, j ≠ k → newest j = t.newest j) :
    RInv ⟨fun p => if p = new then some (k, v) else without t k p,
        fun j => if j = k then some new else t.index j, newest⟩ := by
  refine ⟨fun p j w hp => ?_, fun j p hj => ?_, fun j hj => ?_⟩
  · simp only at hp ⊢
    split at hp
    · rename_i e; cases hp; simp [e]
    · unfold without at hp
      split at hp
      · cases hp
      · rename_i hk
        have := i.known p j w hp
        split
        · rename_i e; subst e; exact (hk this).elim
        · exact this
  · simp only at hj ⊢
    split at hj
    · rename_i e; cases hj; subst e; exact ⟨v, by simp, h1⟩
    · rename_i e
      have ⟨w, x, y⟩ := i.right j p hj
      refine ⟨w, ?_, (h2 j e).trans y⟩
      have : p ≠ new := fun e => by subst e; rw [h] at x; cases x
      rw [ite_eq_right this, without, ite_eq_right]
      · exact x
      · intro hk
        have ⟨w', x', _⟩ := i.right k p hk
        rw [x] at x'; cases x'; exact e rfl
  · simp only at hj ⊢
    split at hj
    · cases hj
    · rename_i e; exact (h2 j e).trans (i.none j hj)

theorem rinv {t : Table K V} (h : RReachable t) : RInv t := by
  induction h with
  | init => exact ⟨fun _ _ _ h => by simp at h, fun _ _ h => by simp at h, fun _ _ => rfl⟩
  | @step t t' _ hs i =>
    cases hs with
    | put k v new h => exact put_inv i k v new h _ (by simp) (fun j e => by simp [e])
    | move k v old new ho h =>
      have ⟨w, x, y⟩ := i.right k old (i.known old k v ho)
      rw [ho] at x; cases x
      exact put_inv i k v new h _ y (fun _ _ => rfl)
    | delete k =>
      refine ⟨fun p j w hp => ?_, fun j p hj => ?_, fun j hj => ?_⟩
      · simp only [without] at hp ⊢
        split at hp
        · cases hp
        · rename_i hk
          have := i.known p j w hp
          split
          · rename_i e; subst e; exact (hk this).elim
          · exact this
      · simp only at hj ⊢
        split at hj
        · cases hj
        · rename_i e
          have ⟨w, x, y⟩ := i.right j p hj
          refine ⟨w, ?_, by simp [e, y]⟩
          rw [without, ite_eq_right]
          · exact x
          · intro hk
            have ⟨w', x', _⟩ := i.right k p hk
            rw [x] at x'; cases x'; exact e rfl
      · simp only at hj ⊢
        split
        · rfl
        · rename_i e; rw [ite_eq_right e] at hj; exact i.none j hj

/-- **One row per key**, also after files were merged. -/
theorem one_row_per_key {t : Table K V} (h : RReachable t) (p q : Nat) (k : K) (v w : V) (hp : t.rows p = some (k, v))
    (hq : t.rows q = some (k, w)) : p = q :=
  Option.some.inj (((rinv h).known p k v hp).symm.trans ((rinv h).known q k w hq))

/-- **The table has the newest value of each key**, and no others. -/
theorem newest_values {t : Table K V} (h : RReachable t) (k : K) (v : V) :
    (∃ p, t.rows p = some (k, v)) ↔ t.newest k = some v := by
  have i := rinv h
  constructor
  · intro ⟨p, hp⟩
    have ⟨w, x, y⟩ := i.right k p (i.known p k v hp)
    rw [hp] at x; cases x; exact y
  · intro hn
    cases hk : t.index k with
    | none => rw [i.none k hk] at hn; cases hn
    | some p =>
      have ⟨w, x, y⟩ := i.right k p hk
      rw [hn] at y; cases y; exact ⟨p, x⟩

/-- An index that is lost can be built from the rows: there is only one that fits. -/
theorem index_from_rows {t : Table K V} (h : RReachable t) (k : K) (p : Nat) :
    t.index k = some p ↔ ∃ v, t.rows p = some (k, v) :=
  ⟨fun hk => let ⟨v, x, _⟩ := (rinv h).right k p hk; ⟨v, x⟩, fun ⟨v, hv⟩ => (rinv h).known p k v hv⟩

end rows

/-! ## Changes by other programs

Each commit writes the ID of its own snapshot into the table, and the snapshot after which nobody else has changed it, the
*base*. If the current snapshot is another one, somebody else has made it, and it becomes the base. An index remembers the base
that it was built for, and is only used as long as the table has the same. -/

section others

structure Versions where
  current : Nat
  /-- In the table: our last snapshot, and the base. -/
  ours : Nat
  base : Nat
  next : Nat
  /-- How often others have changed the table. Nobody can see that. -/
  others : Nat
  /-- All bases that there have been, and how often others had changed the table. -/
  past : List (Nat × Nat)

def Versions.found (v : Versions) : Nat := if v.current = v.ours then v.base else v.current

def Versions.init : Versions := ⟨0, 0, 0, 1, 0, [(0, 0)]⟩

inductive VStep : Versions → Versions → Prop where
  | ours {v} : VStep v { v with current := v.next, ours := v.next, base := v.found, next := v.next + 1 }
  | other {v} : VStep v
      { v with current := v.next, next := v.next + 1, others := v.others + 1, past := (v.next, v.others + 1) :: v.past }

inductive VReachable : Versions → Prop where
  | init : VReachable Versions.init
  | step {v v'} (h : VReachable v) (hs : VStep v v') : VReachable v'

structure VInv (v : Versions) : Prop where
  now : (v.found, v.others) ∈ v.past
  past : ∀ b n, (b, n) ∈ v.past → b < v.next
  once : ∀ b n m, (b, n) ∈ v.past → (b, m) ∈ v.past → n = m
  ours : v.ours < v.next

theorem vinv {v : Versions} (h : VReachable v) : VInv v := by
  induction h with
  | init => 
    refine ⟨List.mem_cons_self .., by simp [Versions.init], fun b n m h1 h2 => ?_, Nat.lt_succ_self 0⟩
    simp [Versions.init] at h1 h2; omega
  | @step v v' _ hs i =>
    cases hs with
    | ours =>
      refine ⟨?_, fun b n h => Nat.lt_succ_of_lt (i.past b n h), i.once, Nat.lt_succ_self _⟩
      show ((if v.next = v.next then v.found else v.next), v.others) ∈ v.past
      rw [ite_eq_left rfl]; exact i.now
    | other =>
      refine ⟨?_, fun b n h => ?_, fun b n m h1 h2 => ?_, Nat.lt_succ_of_lt i.ours⟩
      · show ((if v.next = v.ours then v.base else v.next), v.others + 1) ∈ _
        rw [ite_eq_right (Nat.ne_of_gt i.ours)]; exact List.mem_cons_self ..
      · rcases List.mem_cons.mp h with e | h
        · cases e; exact Nat.lt_succ_self _
        · exact Nat.lt_succ_of_lt (i.past b n h)
      · rcases List.mem_cons.mp h1 with e1 | h1 <;> rcases List.mem_cons.mp h2 with e2 | h2
        · cases e1; cases e2; rfl
        · cases e1; exact (Nat.lt_irrefl _ (i.past _ _ h2)).elim
        · cases e2; exact (Nat.lt_irrefl _ (i.past _ _ h1)).elim
        · exact i.once b n m h1 h2

/-- **Changes by others are noticed.** If the table has the same base as at any time before, nobody else has changed it since
then, however often we have. -/
theorem same_base {v : Versions} (h : VReachable v) (b n : Nat) (hb : (b, n) ∈ v.past) (now : v.found = b) : n = v.others :=
  (vinv h).once b n v.others hb (now ▸ (vinv h).now)

end others

end KStreams.SharedSink
