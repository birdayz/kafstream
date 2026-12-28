/-!
# Early results (O-41 to O-47)

One partition of an output topic, to which only the owner of one task writes. There can be several owners at the same time,
but the broker only accepts the newest one. A task writes while its transaction is open. A commit or an abort ends it.
-/

namespace KStreams.Early

/-! ## The markers -/

inductive Entry (R : Type)
  | record (r : R)
  | commit
  | abort

/-- What a reader knows that looks at the markers: what counts for good, and what may still be taken back. -/
structure Known (R : Type) where
  sure : List R
  early : List R

def look {R : Type} (k : Known R) : Entry R → Known R
  | .record r => { k with early := k.early ++ [r] }
  | .commit => ⟨k.sure ++ k.early, []⟩
  | .abort => { k with early := [] }

def read {R : Type} (log : List (Entry R)) : Known R := log.foldl look ⟨[], []⟩

structure Partition (R : Type) where
  log : List (Entry R)
  /-- The owner whose writes the broker accepts. Older ones have a lower number. -/
  owner : Nat
  /-- What the owners have committed, and what the newest one has written since then. -/
  committed : List R
  current : List R

inductive Step (R : Type)
  | write (owner : Nat) (r : R)
  | commit (owner : Nat)
  /-- A new owner begins. The broker aborts what the one before has left open. -/
  | takeover

def step {R : Type} (p : Partition R) : Step R → Partition R
  | .write o r => if o = p.owner then { p with log := p.log ++ [.record r], current := p.current ++ [r] } else p
  | .commit o =>
    if o = p.owner then { p with log := p.log ++ [.commit], committed := p.committed ++ p.current, current := [] } else p
  | .takeover => { p with log := p.log ++ [.abort], owner := p.owner + 1, current := [] }

/-- At any moment, and whoever still tries to write: a reader that looks at the markers knows exactly what is committed, and
what the newest owner has written since then. Nothing of an old one is left. -/
theorem markers_tell_everything {R : Type} (steps : List (Step R)) :
    let p := steps.foldl step ⟨[], 0, [], []⟩
    read p.log = ⟨p.committed, p.current⟩ := by
  suffices h : ∀ p : Partition R, read p.log = ⟨p.committed, p.current⟩ →
      let q := steps.foldl step p
      read q.log = ⟨q.committed, q.current⟩ from h _ rfl
  induction steps with
  | nil => exact fun p h => h
  | cons s ss ih =>
    intro p h
    refine ih _ ?_
    have hr : ∀ e : Entry R, read (p.log ++ [e]) = look (read p.log) e := by
      intro e; simp [read, List.foldl_append]
    cases s with
    | write o r =>
      simp only [step]
      split
      · simp only [hr, h, look]
      · exact h
    | commit o =>
      simp only [step]
      split
      · simp only [hr, h, look]
      · exact h
    | takeover => simp only [step, hr, h, look]

/-! ## The last value of each key

A reader that does not look at the markers takes the last record of each key. After a crash, the next owner **repairs** the
topic: it writes the saved value of each key that has a record that was taken back, and aborts that too. So such a reader is right after every
commit, whatever the task does with its input, and in whatever order. -/

structure Table (K V : Type) where
  /-- What is committed, and what the newest owner has now. No value is a value too. -/
  saved : K → V
  value : K → V
  /-- Has changed since it was written. -/
  unsent : K → Prop
  /-- Written in the open transaction. -/
  sent : K → Prop
  /-- The last record was taken back, and is not repaired yet. -/
  broken : K → Prop
  /-- The last record of each key in the topic, whoever has written it. -/
  last : K → V
  /-- Dropped from the state because of its age, while its value stays in the topic: what is committed, and now. -/
  savedGone : K → Prop
  gone : K → Prop

variable {K V : Type} [DecidableEq K]

inductive Next : Table K V → Table K V → Prop
  /-- Any key can get any value, unless it is too old for that. -/
  | change (t : Table K V) (k : K) (v : V) : ¬t.gone k →
      Next t { t with value := fun x => if x = k then v else t.value x, unsent := fun x => x = k ∨ t.unsent x }
  /-- What a new owner does first, in a transaction that it aborts. So readers of committed records do not see it. -/
  | repair (t : Table K V) (k : K) : (∀ x, t.value x = t.saved x) → ¬t.gone k →
      Next t { t with
        last := fun x => if x = k then t.saved k else t.last x
        broken := fun x => x ≠ k ∧ t.broken x }
  /-- At any time, for a key that has changed. -/
  | write (t : Table K V) (k : K) : ¬t.gone k →
      Next t { t with
        last := fun x => if x = k then t.value k else t.last x
        unsent := fun x => x ≠ k ∧ t.unsent x
        broken := fun x => x ≠ k ∧ t.broken x
        sent := fun x => x = k ∨ t.sent x }
  /-- Only when everything is repaired, and its last value is written. -/
  | forget (t : Table K V) (k : K) : (∀ x, ¬t.broken x) → ¬t.unsent k →
      Next t { t with gone := fun x => x = k ∨ t.gone x }
  | commit (t : Table K V) : (∀ k, ¬t.unsent k ∧ ¬t.broken k) →
      Next t { t with saved := t.value, sent := fun _ => False, savedGone := t.gone }
  | takeover (t : Table K V) :
      Next t { t with
        value := t.saved, unsent := fun _ => False, sent := fun _ => False, broken := fun k => t.broken k ∨ t.sent k
        gone := t.savedGone }

inductive Reachable (nothing : V) : Table K V → Prop
  | start : Reachable nothing ⟨fun _ => nothing, fun _ => nothing, fun _ => False, fun _ => False, fun _ => False, fun _ => nothing,
      fun _ => False, fun _ => False⟩
  | next {s t : Table K V} : Reachable nothing s → Next s t → Reachable nothing t

theorem good (nothing : V) (t : Table K V) (h : Reachable nothing t) :
    ∀ k, ¬t.broken k → (¬t.unsent k → t.last k = t.value k) ∧ (¬t.sent k → t.last k = t.saved k) := by
  induction h with
  | start => exact fun _ _ => ⟨fun _ => rfl, fun _ => rfl⟩
  | @next s t _ step ih =>
    intro x hb
    cases step with
    | change k v _ =>
      refine ⟨fun hu => ?_, (ih x hb).2⟩
      simp only [not_or] at hu
      simpa [hu.1] using (ih x hb).1 hu.2
    | write k _ =>
      by_cases hx : x = k
      · subst hx; simp
      · simp only [ne_eq, hx, not_false_eq_true, true_and, false_or, ite_false] at hb ⊢
        exact ih x hb
    | repair k same _ =>
      by_cases hx : x = k
      · subst hx; simp [same]
      · simp only [ne_eq, hx, not_false_eq_true, true_and, ite_false] at hb ⊢
        exact ih x hb
    | forget k _ _ => exact ih x hb
    | commit all => exact ⟨(ih x hb).1, fun _ => (ih x hb).1 (all x).1⟩
    | takeover =>
      simp only [not_or] at hb
      exact ⟨fun _ => (ih x hb.1).2 hb.2, fun _ => (ih x hb.1).2 hb.2⟩

/-- Whenever a transaction has just been committed, a reader that knows nothing of transactions has exactly the committed
value of each key, whatever has crashed before. -/
theorem last_value_is_right (nothing : V) (t : Table K V) (h : Reachable nothing t)
    (all : ∀ k, ¬t.unsent k ∧ ¬t.broken k) :
    ∀ k, t.last k = t.value k :=
  fun k => (good nothing t h k (all k).2).1 (all k).1

/-- What a new owner does not find in the state because of its age does not need a repair: whoever had it before has done that.
So it can be told apart from a key that was never committed, and nothing is written for it. -/
theorem gone_is_right (nothing : V) (t : Table K V) (h : Reachable nothing t) :
    ∀ k, (t.gone k → ¬t.broken k) ∧ (t.savedGone k → t.gone k ∧ ¬t.sent k) := by
  induction h with
  | start => exact fun _ => ⟨False.elim, False.elim⟩
  | @next s t _ step ih =>
    intro x
    have hx := ih x
    cases step with
    | change k v _ => exact hx
    | repair k _ _ => exact ⟨fun hg hb => hx.1 hg hb.2, hx.2⟩
    | write k there =>
      refine ⟨fun hg hb => hx.1 hg hb.2, fun hs => ⟨(hx.2 hs).1, ?_⟩⟩
      rintro (rfl | h)
      · exact there (hx.2 hs).1
      · exact (hx.2 hs).2 h
    | forget k whole _ => exact ⟨fun _ => whole x, fun hs => ⟨Or.inr (hx.2 hs).1, (hx.2 hs).2⟩⟩
    | commit all => exact ⟨fun _ => (all x).2, fun hg => ⟨hg, id⟩⟩
    | takeover =>
      refine ⟨fun hs => ?_, fun hs => ⟨hs, id⟩⟩
      rintro (hb | h)
      · exact hx.1 (hx.2 hs).1 hb
      · exact (hx.2 hs).2 h

/-- The value is in the topic, and a deletion instead of it would be wrong. -/
theorem gone_has_its_value (nothing : V) (t : Table K V) (h : Reachable nothing t) (k : K) (hg : t.savedGone k) :
    t.last k = t.saved k :=
  have ⟨hn, hs⟩ := (gone_is_right nothing t h k).2 hg
  (good nothing t h k ((gone_is_right nothing t h k).1 hn)).2 hs

/-- What such a reader sees of a topic. -/
def lastSeen {R : Type} (log : List (Entry R)) : Option R :=
  (log.filterMap fun | .record r => some r | _ => none).getLast?

/-- Why it has to be repaired: the first try writes a key that the second one does not, such as a session that has other
bounds after a crash. It would stay in the topic for a reader that does not look at the markers. -/
theorem without_repair_it_stays_wrong :
    let p : Partition Int := [Step.write 0 5, .takeover, .commit 1].foldl step ⟨[], 0, [], []⟩
    lastSeen p.log = some 5 ∧ p.committed = [] ∧ (read p.log).sure = [] ∧ (read p.log).early = [] := by
  decide

/-! ## Why the broker has to refuse old owners

The first draft wrote early results without a transaction. Then nobody stops an old owner. -/

/-- The last value in the topic, if the broker accepts everybody. -/
def lastOf (writes : List (Nat × Int)) : Option Int := writes.getLast?.map Prod.snd

/-- Owner 0 hangs before it sends 5. Owner 1 takes over, sends 5 and then 6, and is done. Owner 0 wakes up. -/
theorem without_fencing_it_stays_wrong :
    lastOf [(1, 5), (1, 6), (0, 5)] = some 5 ∧
    (read ([Step.takeover, .write 1 5, .write 1 6, .commit 1, .write 0 5].foldl step ⟨[], 0, [], []⟩ : Partition Int).log).sure
      = [5, 6] := by
  decide

end KStreams.Early
