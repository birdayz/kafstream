/-!
What an owner may use of the database (C-13 and O-39 in `docs/spec`).

Each checkpoint has state changes, and output for other systems. Both are saved in the database of the task before
Kafka commits the checkpoint. Whoever has the task next applies the changes and sends what is still waiting, from the
database as it was when it was opened. Here both are one value for each checkpoint.

An owner can open the database, and then take long until it reaches Kafka. Meanwhile, others can take over and commit.
Then Kafka tells it a number that does not belong to what it has seen in the database.
-/

namespace KStreams.Outbox

variable {V : Type}

structure Sys (V : Type) where
  /-- The output that is saved for each checkpoint. -/
  db : Nat → Option V
  /-- The last one that has opened the database. Only this one can write. -/
  writer : Nat
  /-- The last one that has taken over the producer. Only this one can commit. -/
  producer : Nat
  /-- The number of the last committed checkpoint, and what was committed with each of them. -/
  last : Nat
  committed : Nat → Option V
  /-- What an owner knows of the database. -/
  view : Nat → Nat → Option V
  /-- The last committed checkpoint, as it knows it. `none` before it has taken over the producer. -/
  known : Nat → Option Nat
  /-- What it has saved for the next one, until that is committed. -/
  staged : Nat → Option V
  /-- It has made sure that the database is still its own. -/
  checked : Nat → Bool

def set {A : Type} (f : Nat → A) (i : Nat) (a : A) : Nat → A := fun j => if j = i then a else f j

@[simp] theorem set_same {A : Type} (f : Nat → A) (i : Nat) (a : A) : set f i a i = a := by simp [set]

theorem set_other {A : Type} (f : Nat → A) {i j : Nat} (a : A) (h : j ≠ i) : set f i a j = f j := by simp [set, h]

def init : Sys V :=
  ⟨fun _ => none, 0, 0, 0, fun _ => none, fun _ _ => none, fun _ => none, fun _ => none, fun _ => false⟩

inductive Step : Sys V → Sys V → Prop where
  /-- First the database, ... -/
  | openDb {s} : Step s { s with writer := s.writer + 1, view := set s.view (s.writer + 1) s.db }
  /-- ... then the producer, and with it the last committed checkpoint. This can take as long as it wants. -/
  | claim {s} (i : Nat) (hi : 0 < i) (ho : i ≤ s.writer) (h : s.known i = none) :
      Step s { s with producer := i, known := set s.known i (some s.last) }
  /-- A write that shows that nobody else has opened the database. -/
  | check {s} (i : Nat) (hw : s.writer = i) (n : Nat) (h : s.known i = some n) :
      Step s { s with checked := set s.checked i true }
  /-- Saves the output of the next checkpoint. An earlier attempt with the same number is replaced. -/
  | stage {s} (i : Nat) (hw : s.writer = i) (n : Nat) (h : s.known i = some n) (hs : s.staged i = none) (v : V) :
      Step s { s with
        db := set s.db (n + 1) (some v)
        view := set s.view i (set (s.view i) (n + 1) (some v))
        staged := set s.staged i (some v) }
  /-- Kafka does not know the number of the owner, only that of the producer. -/
  | commit {s} (i : Nat) (hp : s.producer = i) (n : Nat) (h : s.known i = some n) (v : V) (hs : s.staged i = some v) :
      Step s { s with
        last := n + 1
        committed := set s.committed (n + 1) (some v)
        known := set s.known i (some (n + 1))
        staged := set s.staged i none }

inductive Reachable : Sys V → Prop where
  | init : Reachable init
  | step {s s'} (h : Reachable s) (hs : Step s s') : Reachable s'

structure Inv (s : Sys V) : Prop where
  /-- What is committed is in the database. -/
  saved : ∀ k, k ≤ s.last → s.db k = s.committed k
  /-- The one that can write knows the database, and the last checkpoint if it has asked. -/
  own : 0 < s.writer → s.view s.writer = s.db
  now : ∀ n, s.known s.writer = some n → n = s.last
  /-- Nobody after the last one. -/
  later : ∀ i, s.writer < i → s.known i = none ∧ s.staged i = none
  nobody : s.known 0 = none
  order : ∀ i, s.staged i ≠ none → s.known i ≠ none
  /-- Whoever can still commit has not been replaced by one that has asked Kafka. -/
  ready : ∀ v, s.staged s.producer = some v →
    s.known s.producer = some s.last ∧ s.db (s.last + 1) = some v ∧ s.view s.producer (s.last + 1) = some v ∧
    ∀ i, s.producer < i → s.known i = none
  /-- An old number stays right. -/
  past : ∀ i n, s.known i = some n → n ≤ s.last
  /-- After the check, everything that is committed is as in the view. -/
  right : ∀ i, s.checked i = true → ∃ n, s.known i = some n ∧ ∀ k, k ≤ n → s.view i k = s.committed k

theorem inv_init : Inv (init : Sys V) := by
  constructor <;> simp [init]

theorem inv_step {s s' : Sys V} (i : Inv s) (h : Step s s') : Inv s' := by
  cases h with
  | openDb =>
    have hn := (i.later (s.writer + 1) (Nat.lt_succ_self _))
    refine ⟨i.saved, ?_, ?_, ?_, i.nobody, i.order, ?_, i.past, ?_⟩
    · intro _; simp
    · intro n h; simp [hn.1] at h
    · intro j hj; exact i.later j (Nat.lt_of_succ_lt hj)
    · intro v hv
      have r := i.ready v hv
      refine ⟨r.1, r.2.1, ?_, r.2.2.2⟩
      have : s.producer ≠ s.writer + 1 := by
        intro e; have := r.1; rw [e, hn.1] at this; cases this
      show set s.view _ _ _ _ = _
      rw [set_other _ _ this]; exact r.2.2.1
    · intro j hj
      obtain ⟨n, hk, hv⟩ := i.right j hj
      refine ⟨n, hk, ?_⟩
      have : j ≠ s.writer + 1 := by intro e; rw [e, hn.1] at hk; cases hk
      intro k hkn
      show set s.view _ _ _ _ = _
      rw [set_other _ _ this]; exact hv k hkn
  | claim j hj ho hk =>
    have ns : s.staged j = none := by
      cases hs : s.staged j with
      | none => rfl
      | some v => exact absurd hk (i.order j (by simp [hs]))
    refine ⟨i.saved, i.own, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    · intro n h
      by_cases e : s.writer = j
      · simp [e] at h; exact h.symm
      · simp [set_other _ _ e] at h; exact i.now n h
    · intro m hm
      have e : m ≠ j := by intro e; subst e; exact Nat.lt_irrefl _ (Nat.lt_of_lt_of_le hm ho)
      show set s.known _ _ _ = _ ∧ _
      rw [set_other _ _ e]; exact i.later m hm
    · show set s.known _ _ _ = _
      rw [set_other _ _ (Nat.ne_of_lt hj)]; exact i.nobody
    · intro m hm
      show set s.known _ _ _ ≠ _
      by_cases e : m = j
      · simp [e]
      · rw [set_other _ _ e]; exact i.order m hm
    · intro v hv
      have hv : s.staged j = some v := hv
      rw [ns] at hv; cases hv
    · intro m n h
      by_cases e : m = j
      · simp [e] at h; exact Nat.le_of_eq h.symm
      · simp [set_other _ _ e] at h; exact i.past m n h
    · intro m hm
      obtain ⟨n, hkn, hv⟩ := i.right m hm
      have e : m ≠ j := by intro e; rw [e, hk] at hkn; cases hkn
      refine ⟨n, ?_, hv⟩
      show set s.known _ _ _ = _
      rw [set_other _ _ e]; exact hkn
  | check j hw n hk =>
    refine ⟨i.saved, i.own, i.now, i.later, i.nobody, i.order, i.ready, i.past, ?_⟩
    intro m hm
    by_cases e : m = j
    · subst e
      refine ⟨n, hk, ?_⟩
      have hl : n = s.last := i.now n (by rw [hw]; exact hk)
      have pos : 0 < s.writer := by
        rcases Nat.eq_zero_or_pos s.writer with z | p
        · rw [z] at hw; rw [← hw, i.nobody] at hk; cases hk
        · exact p
      intro k hkn
      have := i.own pos
      rw [hw] at this
      show s.view m k = _
      rw [this]; exact i.saved k (hl ▸ hkn)
    · simp [set_other _ _ e] at hm; exact i.right m hm
  | stage j hw n hk hs v =>
    have hl : n = s.last := i.now n (by rw [hw]; exact hk)
    have pos : 0 < s.writer := by
      rcases Nat.eq_zero_or_pos s.writer with z | p
      · rw [z] at hw; rw [← hw, i.nobody] at hk; cases hk
      · exact p
    subst hl
    refine ⟨?_, ?_, i.now, ?_, i.nobody, ?_, ?_, i.past, ?_⟩
    · intro k hkn
      show set s.db _ _ _ = _
      rw [set_other _ _ (Nat.ne_of_lt (Nat.lt_succ_of_le hkn))]; exact i.saved k hkn
    · intro _
      have := i.own pos
      rw [hw] at this
      show set s.view _ _ s.writer = _
      rw [hw, set_same, this]
    · intro m hm
      have e : m ≠ j := by intro e; rw [e, ← hw] at hm; exact Nat.lt_irrefl _ hm
      refine ⟨(i.later m hm).1, ?_⟩
      show set s.staged _ _ _ = _
      rw [set_other _ _ e]; exact (i.later m hm).2
    · intro m hm
      by_cases e : m = j
      · rw [e]; show s.known j ≠ none; simp [hk]
      · have hm : set s.staged _ _ _ ≠ none := hm
        rw [set_other _ _ e] at hm; exact i.order m hm
    · intro w hv
      by_cases e : s.producer = j
      · have hv : set s.staged j (some v) s.producer = some w := hv
        rw [e, set_same] at hv
        refine ⟨by show s.known s.producer = _; rw [e]; exact hk, ?_, ?_, ?_⟩
        · show set s.db _ _ _ = _; rw [set_same]; exact hv
        · show set s.view _ _ s.producer _ = _; rw [e, set_same, set_same]; exact hv
        · intro m hm
          have hm : s.producer < m := hm
          exact (i.later m (by rw [hw, ← e]; exact hm)).1
      · have hv : set s.staged _ _ _ = some w := hv
        rw [set_other _ _ e] at hv
        have r := i.ready w hv
        rcases Nat.lt_trichotomy s.producer j with l | l | l
        · have := r.2.2.2 j l; rw [hk] at this; cases this
        · exact absurd l e
        · have := (i.later s.producer (by rw [hw]; exact l)).1; rw [r.1] at this; cases this
    · intro m hm
      obtain ⟨n', hkn, hv⟩ := i.right m hm
      refine ⟨n', hkn, ?_⟩
      intro k hk'
      show set s.view _ _ m k = _
      by_cases e : m = j
      · have : k ≤ s.last := Nat.le_trans hk' (i.past m n' hkn)
        rw [e, set_same, set_other _ _ (Nat.ne_of_lt (Nat.lt_succ_of_le this)), ← e]; exact hv k hk'
      · rw [set_other _ _ e]; exact hv k hk'
  | commit j hp n hk v hs =>
    have r := i.ready v (by rw [hp]; exact hs)
    have hl : n = s.last := by have := r.1; rw [hp, hk] at this; exact Option.some.inj this
    subst hl
    have kept : ∀ k, k ≤ s.last → set s.committed (s.last + 1) (some v) k = s.committed k :=
      fun k h => set_other _ _ (Nat.ne_of_lt (Nat.lt_succ_of_le h))
    refine ⟨?_, i.own, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    · intro k hkn
      show s.db k = set s.committed _ _ k
      by_cases e : k = s.last + 1
      · rw [e, set_same]; exact r.2.1
      · have : k ≤ s.last := Nat.le_of_lt_succ (Nat.lt_of_le_of_ne hkn e)
        rw [kept k this]; exact i.saved k this
    · intro m h
      by_cases e : s.writer = j
      · simp [e] at h; exact h.symm
      · simp [set_other _ _ e] at h
        rcases Nat.lt_trichotomy j s.writer with l | l | l
        · have := r.2.2.2 s.writer (by rw [hp]; exact l); rw [h] at this; cases this
        · exact absurd l.symm e
        · have := (i.later j l).1; rw [hk] at this; cases this
    · intro m hm
      have e : m ≠ j := by intro e; have := (i.later m hm).1; rw [e, hk] at this; cases this
      show set s.known _ _ _ = _ ∧ set s.staged _ _ _ = _
      rw [set_other _ _ e, set_other _ _ e]; exact i.later m hm
    · have e : (0 : Nat) ≠ j := by intro e; have := i.nobody; rw [e, hk] at this; cases this
      show set s.known _ _ _ = _
      rw [set_other _ _ e]; exact i.nobody
    · intro m hm
      show set s.known _ _ _ ≠ _
      by_cases e : m = j
      · simp [e]
      · have hm : set s.staged _ _ _ ≠ none := hm
        rw [set_other _ _ e] at hm
        rw [set_other _ _ e]; exact i.order m hm
    · intro w hw
      have hw : set s.staged j none s.producer = some w := hw
      rw [hp, set_same] at hw; cases hw
    · intro m n h
      by_cases e : m = j
      · simp [e] at h; exact Nat.le_of_eq h.symm
      · simp [set_other _ _ e] at h; exact Nat.le_succ_of_le (i.past m n h)
    · intro m hm
      obtain ⟨n', hkn, hv⟩ := i.right m hm
      by_cases e : m = j
      · subst e
        refine ⟨s.last + 1, by show set s.known _ _ _ = _; rw [set_same], ?_⟩
        have : n' = s.last := by rw [hk] at hkn; exact (Option.some.inj hkn).symm
        intro k hk'
        show s.view m k = set s.committed _ _ k
        by_cases e : k = s.last + 1
        · rw [e, set_same, ← hp]; exact r.2.2.1
        · have h' : k ≤ s.last := Nat.le_of_lt_succ (Nat.lt_of_le_of_ne hk' e)
          rw [kept k h']; exact hv k (this ▸ h')
      · refine ⟨n', by show set s.known _ _ _ = _; rw [set_other _ _ e]; exact hkn, ?_⟩
        intro k hk'
        show s.view m k = set s.committed _ _ k
        rw [kept k (Nat.le_trans hk' (i.past m n' hkn))]; exact hv k hk'

theorem inv {s : Sys V} (h : Reachable s) : Inv s := by
  induction h with
  | init => exact inv_init
  | step _ hs ih => exact inv_step ih hs

/-- **What an owner sends is what was committed**, for every checkpoint that it knows of, if it has made sure that the
database was still its own *after* it asked Kafka. This stays so when others take over later. -/
theorem sends_what_is_committed {s : Sys V} (h : Reachable s) (i n k : Nat) (hc : s.checked i = true)
    (hn : s.known i = some n) (hk : k ≤ n) : s.view i k = s.committed k := by
  obtain ⟨m, hm, hv⟩ := (inv h).right i hc
  rw [hn] at hm; cases hm
  exact hv k hk

/-- Without the check, an owner can send the output of an attempt that has failed: the first one saves output and is
gone. The second one opens the database, and the third one does as well, saves something else and commits it. Now
the second one gets to know that this number is committed. The simulation has found this. -/
theorem unchecked_sends_what_has_failed :
    ∃ s : Sys Bool, Reachable s ∧ s.known 2 = some 1 ∧ s.view 2 1 = some false ∧ s.committed 1 = some true := by
  have h0 : Reachable (init : Sys Bool) := .init
  have h1 := h0.step .openDb
  have h2 := h1.step (.claim 1 (by decide) (by decide) rfl)
  have h3 := h2.step (.stage 1 rfl 0 rfl rfl false)
  have h4 := h3.step .openDb
  have h5 := h4.step .openDb
  have h6 := h5.step (.claim 3 (by decide) (by decide) rfl)
  have h7 := h6.step (.stage 3 rfl 0 rfl rfl true)
  have h8 := h7.step (.commit 3 rfl 0 rfl true rfl)
  have h9 := h8.step (.claim 2 (by decide) (by decide) rfl)
  exact ⟨_, h9, rfl, rfl, rfl⟩

end KStreams.Outbox
