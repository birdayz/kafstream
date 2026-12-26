/-!
Another number of partitions while the application runs (14 in `docs/spec`).

Topics that the application writes itself are replaced by new ones with another number of partitions. Each writing
task switches to the new topics at a checkpoint. The old reading tasks finish the old topics. Then the new reading
tasks take over the state of their keys, and go on with the new topics.

That a single task is exactly-once is proven in `Task.lean`. So here, each step is something that is committed. What
a task only knows in memory is `look`, and it can be lost at any time.

The state of a key is the list of all records that were processed for it. Whatever an application computes is a
function of this list.
-/

namespace KStreams.Repartition

open Classical

/-- `w` is a writing task together with the topic it writes to, because there is an order only within these. -/
structure Rec (W K V : Type) where
  w : W
  k : K
  v : V

/-- The plan, an object that is replaced only if it is still the same. -/
inductive Plan where
  | preparing
  | switching
  | cancelled

/-- What an old task has found out about the end of its partitions. -/
inductive Look (I : Type) where
  | nothing
  | allSwitched
  | ends (n : I → Nat)

/-- `I` are the topics of the sub-topology, `P` the old partitions, `Q` the new ones. -/
structure Sys (W I K V P Q : Type) where
  plan : Plan
  /-- All that the writers have committed. -/
  sent : List (Rec W K V)
  old : P → I → List (Rec W K V)
  new : Q → I → List (Rec W K V)
  switched : W → Prop
  oldDone : P → I → Nat
  oldSeen : P → K → List (Rec W K V)
  look : P → Look I
  drained : P → Prop
  started : Q → Prop
  newDone : Q → I → Nat
  newSeen : Q → K → List (Rec W K V)
  /-- The old topics and state are still there. -/
  kept : Prop

variable {W I K V P Q A : Type}

noncomputable def upd {α β : Type} (f : α → β) (a : α) (b : β) : α → β := fun x => if x = a then b else f x

/-- Appends a record to a partition of a topic. -/
noncomputable def push (f : A → I → List (Rec W K V)) (a : A) (i : I) (r : Rec W K V) :
    A → I → List (Rec W K V) :=
  fun a' i' => if a' = a ∧ i' = i then f a' i' ++ [r] else f a' i'

noncomputable def add (f : A → I → Nat) (a : A) (i : I) (m : Nat) : A → I → Nat :=
  fun a' i' => if a' = a ∧ i' = i then f a' i' + m else f a' i'

noncomputable def ofKey (k : K) (l : List (Rec W K V)) : List (Rec W K V) := l.filter fun r => decide (r.k = k)

/-- Processes records: each changes the state of its key. -/
noncomputable def see (f : A → K → List (Rec W K V)) (a : A) (l : List (Rec W K V)) : A → K → List (Rec W K V) :=
  fun a' k => if a' = a then f a' k ++ ofKey k l else f a' k

/-- The records of one key from one writer. -/
noncomputable def sel (k : K) (w : W) (l : List (Rec W K V)) : List (Rec W K V) :=
  l.filter fun r => decide (r.k = k ∧ r.w = w)

def init : Sys W I K V P Q where
  plan := .preparing
  sent := []
  old := fun _ _ => []
  new := fun _ _ => []
  switched := fun _ => False
  oldDone := fun _ _ => 0
  oldSeen := fun _ _ => []
  look := fun _ => .nothing
  drained := fun _ => False
  started := fun _ => False
  newDone := fun _ _ => 0
  newSeen := fun _ _ => []
  kept := True

/-- `hasty` asks for the ends before it looks at the writers. -/
inductive Step (topic : W → I) (part : K → P) (part' : K → Q) (hasty : Bool) :
    Sys W I K V P Q → Sys W I K V P Q → Prop where
  | begin {s} (hp : s.plan = .preparing) : Step topic part part' hasty s { s with plan := .switching }
  | cancel {s} (hp : s.plan = .preparing) : Step topic part part' hasty s { s with plan := .cancelled }
  | writeOld {s} (r : Rec W K V) (hw : ¬ s.switched r.w) : Step topic part part' hasty s
      { s with sent := s.sent ++ [r], old := push s.old (part r.k) (topic r.w) r }
  | switch {s} (w : W) (hp : s.plan = .switching) : Step topic part part' hasty s
      { s with switched := upd s.switched w True }
  | writeNew {s} (r : Rec W K V) (hw : s.switched r.w) : Step topic part part' hasty s
      { s with sent := s.sent ++ [r], new := push s.new (part' r.k) (topic r.w) r }
  | processOld {s} (p : P) (i : I) (m : Nat) (hd : ¬ s.drained p) (hk : s.kept)
      (hm : s.oldDone p i + m ≤ (s.old p i).length) : Step topic part part' hasty s
      { s with
        oldDone := add s.oldDone p i m
        oldSeen := see s.oldSeen p (((s.old p i).drop (s.oldDone p i)).take m) }
  | look {s} (p : P) (hp : s.plan = .switching) (hw : ∀ w, s.switched w) : Step topic part part' hasty s
      { s with look := upd s.look p .allSwitched }
  | ask {s} (p : P) (hl : s.look p = .allSwitched) : Step topic part part' hasty s
      { s with look := upd s.look p (.ends fun i => (s.old p i).length) }
  | askEarly {s} (p : P) (hh : hasty = true) : Step topic part part' hasty s
      { s with look := upd s.look p (.ends fun i => (s.old p i).length) }
  | drain {s} (p : P) (n : I → Nat) (hl : s.look p = .ends n) (hn : ∀ i, s.oldDone p i = n i)
      (hh : hasty = true → ∀ w, s.switched w) : Step topic part part' hasty s
      { s with drained := upd s.drained p True }
  /-- An owner is gone, and with it what it had found out. -/
  | forget {s} (p : P) : Step topic part part' hasty s { s with look := upd s.look p .nothing }
  /-- A new task needs only those old ones that had some of its keys. -/
  | start {s} (q : Q) (hk : s.kept) (hs : ¬ s.started q) (hd : ∀ k, part' k = q → s.drained (part k)) :
      Step topic part part' hasty s
      { s with
        started := upd s.started q True
        newSeen := upd s.newSeen q fun k => if part' k = q then s.oldSeen (part k) k else [] }
  | processNew {s} (q : Q) (i : I) (m : Nat) (hs : s.started q)
      (hm : s.newDone q i + m ≤ (s.new q i).length) : Step topic part part' hasty s
      { s with
        newDone := add s.newDone q i m
        newSeen := see s.newSeen q (((s.new q i).drop (s.newDone q i)).take m) }
  | clean {s} (hs : ∀ q, s.started q) : Step topic part part' hasty s { s with kept := False }

inductive Steps (topic : W → I) (part : K → P) (part' : K → Q) (hasty : Bool) :
    Sys W I K V P Q → Sys W I K V P Q → Prop where
  | refl (s) : Steps topic part part' hasty s s
  | tail {s s' s''} (h : Steps topic part part' hasty s s') (hs : Step topic part part' hasty s' s'') :
      Steps topic part part' hasty s s''

def Reachable (topic : W → I) (part : K → P) (part' : K → Q) (hasty : Bool) (s : Sys W I K V P Q) : Prop :=
  Steps topic part part' hasty init s

/-! ### Lists -/

theorem sel_append (k : K) (w : W) (a b : List (Rec W K V)) : sel k w (a ++ b) = sel k w a ++ sel k w b :=
  List.filter_append ..

theorem sel_ofKey (k : K) (w : W) (l : List (Rec W K V)) : sel k w (ofKey k l) = sel k w l := by
  unfold sel ofKey
  rw [List.filter_filter]
  congr 1
  funext r
  by_cases h : r.k = k <;> simp [h]

theorem sel_none {k : K} {w : W} {l : List (Rec W K V)} (h : ∀ r ∈ l, r.w ≠ w) : sel k w l = [] := by
  unfold sel
  rw [List.filter_eq_nil_iff]
  intro r hr hc
  exact h r hr (of_decide_eq_true hc).2

theorem sel_one (r : Rec W K V) : sel r.k r.w [r] = [r] := by simp [sel]

theorem sel_other {k : K} {w : W} {r : Rec W K V} (h : ¬ (r.k = k ∧ r.w = w)) : sel k w [r] = [] := by
  simp [sel, h]

theorem push_here (f : A → I → List (Rec W K V)) (a : A) (i : I) (r : Rec W K V) :
    push f a i r a i = f a i ++ [r] := by simp [push]

theorem mem_push {f : A → I → List (Rec W K V)} {a a' : A} {i i' : I} {r x : Rec W K V}
    (h : x ∈ push f a i r a' i') : x ∈ f a' i' ∨ (x = r ∧ a' = a ∧ i' = i) := by
  unfold push at h
  split at h
  · next hc =>
    rcases List.mem_append.mp h with h | h
    · exact .inl h
    · exact .inr ⟨List.mem_singleton.mp h, hc⟩
  · exact .inl h

theorem sel_push {f : A → I → List (Rec W K V)} {a a' : A} {i i' : I} {r : Rec W K V} {k : K} {w : W}
    (h : ¬ (r.k = k ∧ r.w = w)) : sel k w (push f a i r a' i') = sel k w (f a' i') := by
  unfold push
  split
  · rw [sel_append, sel_other h, List.append_nil]
  · rfl

theorem length_push (f : A → I → List (Rec W K V)) (a a' : A) (i i' : I) (r : Rec W K V) :
    (f a' i').length ≤ (push f a i r a' i').length := by
  unfold push
  split
  · simp
  · exact Nat.le_refl _

theorem take_push {f : A → I → List (Rec W K V)} {a a' : A} {i i' : I} {r : Rec W K V} {n : Nat}
    (h : n ≤ (f a' i').length) : (push f a i r a' i').take n = (f a' i').take n := by
  unfold push
  split
  · exact List.take_append_of_le_length h
  · rfl

theorem upd_true {α : Type} {f : α → Prop} {a x : α} : upd f a True x ↔ x = a ∨ f x := by
  unfold upd
  by_cases h : x = a <;> simp [h]

/-- After processing some more records of one topic, the state has the records up to the new position. -/
theorem see_more {topic : W → I} {f : A → K → List (Rec W K V)} {log : A → I → List (Rec W K V)} {done : A → I → Nat}
    {a : A} {i : I} {m : Nat} {k : K} {w : W} {before : List (Rec W K V)} {a' : A}
    (ht : ∀ r ∈ log a i, topic r.w = i)
    (h : sel k w (f a' k) = before ++ sel k w ((log a' (topic w)).take (done a' (topic w)))) :
    sel k w (see f a (((log a i).drop (done a i)).take m) a' k) =
      before ++ sel k w ((log a' (topic w)).take (add done a i m a' (topic w))) := by
  unfold see add
  by_cases ha : a' = a
  · subst ha
    rw [ite_eq_left rfl, sel_append, h, sel_ofKey, List.append_assoc]
    by_cases hi : topic w = i
    · subst hi
      rw [ite_eq_left ⟨rfl, rfl⟩, List.take_add, sel_append]
    · have none : ∀ r ∈ ((log a' i).drop (done a' i)).take m, r.w ≠ w := fun r hr hw =>
        hi (hw ▸ ht r (List.mem_of_mem_drop (List.mem_of_mem_take hr)))
      rw [ite_eq_right (fun c : a' = a' ∧ topic w = i => hi c.2), sel_none none, List.append_nil]
  · rw [ite_eq_right ha, ite_eq_right (fun c => ha c.1), h]

theorem add_le {f : A → I → Nat} {log : A → I → List (Rec W K V)} {a : A} {i : I} {m : Nat}
    (hm : f a i + m ≤ (log a i).length) (h : ∀ a i, f a i ≤ (log a i).length) (a' : A) (i' : I) :
    add f a i m a' i' ≤ (log a' i').length := by
  unfold add
  split
  · next hc => obtain ⟨rfl, rfl⟩ := hc; exact hm
  · exact h a' i'

/-! ### The invariant -/

structure Inv (topic : W → I) (part : K → P) (part' : K → Q) (s : Sys W I K V P Q) : Prop where
  topicOld : ∀ p i, ∀ r ∈ s.old p i, topic r.w = i
  topicNew : ∀ q i, ∀ r ∈ s.new q i, topic r.w = i
  /-- Whatever a writer has sent for a key is in the old topic, and then in the new one. -/
  logs : ∀ k w, sel k w (s.old (part k) (topic w)) ++ sel k w (s.new (part' k) (topic w)) = sel k w s.sent
  fresh : ∀ w, ¬ s.switched w → ∀ q i, ∀ r ∈ s.new q i, r.w ≠ w
  plan : s.plan ≠ .switching → ∀ w, ¬ s.switched w
  oldLe : ∀ p i, s.oldDone p i ≤ (s.old p i).length
  newLe : ∀ q i, s.newDone q i ≤ (s.new q i).length
  oldSeen : ∀ k w, sel k w (s.oldSeen (part k) k) =
    [] ++ sel k w ((s.old (part k) (topic w)).take (s.oldDone (part k) (topic w)))
  look : ∀ p, s.look p ≠ .nothing → s.plan = .switching ∧ ∀ w, s.switched w
  ends : ∀ p n, s.look p = .ends n → ∀ i, n i = (s.old p i).length
  drained : ∀ p, s.drained p →
    s.plan = .switching ∧ (∀ w, s.switched w) ∧ ∀ i, s.oldDone p i = (s.old p i).length
  waiting : ∀ q, ¬ s.started q → ∀ i, s.newDone q i = 0
  started : ∀ k, s.started (part' k) → s.drained (part k)
  newSeen : ∀ k w, s.started (part' k) → sel k w (s.newSeen (part' k) k) =
    sel k w (s.old (part k) (topic w)) ++
      sel k w ((s.new (part' k) (topic w)).take (s.newDone (part' k) (topic w)))
  kept : ¬ s.kept → ∀ q, s.started q

variable {topic : W → I} {part : K → P} {part' : K → Q}

theorem inv_init : Inv topic part part' (init : Sys W I K V P Q) where
  topicOld := by intro _ _ r h; cases h
  topicNew := by intro _ _ r h; cases h
  logs := by intros; rfl
  fresh := by intro _ _ _ _ r h; cases h
  plan := fun _ _ h => h
  oldLe := fun _ _ => Nat.le_refl _
  newLe := fun _ _ => Nat.le_refl _
  oldSeen := by intros; rfl
  look := fun _ h => absurd rfl h
  ends := by intro _ _ h; cases h
  drained := fun _ h => h.elim
  waiting := fun _ _ _ => rfl
  started := fun _ h => h.elim
  newSeen := fun _ _ h => h.elim
  kept := fun h => absurd trivial h

theorem inv_step {s s' : Sys W I K V P Q} (h : Inv topic part part' s) (hs : Step topic part part' false s s') :
    Inv topic part part' s' := by
  cases hs with
  | begin hp =>
    exact { h with
      plan := fun c => absurd rfl c
      look := fun p hl => ⟨rfl, (h.look p hl).2⟩
      drained := fun p hd => ⟨rfl, (h.drained p hd).2⟩ }
  | cancel hp =>
    have no : s.plan ≠ .switching := by rw [hp]; intro c; cases c
    exact { h with
      plan := fun _ => h.plan no
      look := fun p hl => absurd (h.look p hl).1 no
      drained := fun p hd => absurd (h.drained p hd).1 no }
  | writeOld r hw =>
    exact { h with
      topicOld := by
        intro p i x hx
        rcases mem_push hx with hx | ⟨rfl, -, rfl⟩
        · exact h.topicOld p i x hx
        · rfl
      logs := by
        intro k w
        show sel k w (push s.old (part r.k) (topic r.w) r (part k) (topic w)) ++ _ = sel k w (s.sent ++ [r])
        rw [sel_append, ← h.logs k w]
        by_cases hc : r.k = k ∧ r.w = w
        · obtain ⟨rfl, rfl⟩ := hc
          rw [push_here, sel_append, sel_none (h.fresh _ hw _ _), List.append_nil, List.append_nil]
        · rw [sel_push hc, sel_other hc, List.append_nil]
      oldLe := fun p i => Nat.le_trans (h.oldLe p i) (length_push ..)
      oldSeen := by
        intro k w
        show _ = [] ++ sel k w ((push s.old _ _ r _ _).take _)
        rw [take_push (h.oldLe _ _)]
        exact h.oldSeen k w
      ends := fun p n hl => absurd ((h.look p (by rw [hl]; intro c; cases c)).2 r.w) hw
      drained := fun p hd => absurd ((h.drained p hd).2.1 r.w) hw
      newSeen := fun k w hs => absurd ((h.drained _ (h.started k hs)).2.1 r.w) hw }
  | switch w hp =>
    exact { h with
      fresh := fun x hx => h.fresh x (fun c => hx (upd_true.mpr (.inr c)))
      plan := fun c => absurd hp c
      look := fun p hl => ⟨hp, fun x => upd_true.mpr (.inr ((h.look p hl).2 x))⟩
      drained := fun p hd =>
        ⟨hp, fun x => upd_true.mpr (.inr ((h.drained p hd).2.1 x)), (h.drained p hd).2.2⟩ }
  | writeNew r hw =>
    exact { h with
      topicNew := by
        intro q i x hx
        rcases mem_push hx with hx | ⟨rfl, -, rfl⟩
        · exact h.topicNew q i x hx
        · rfl
      logs := by
        intro k w
        show _ ++ sel k w (push s.new (part' r.k) (topic r.w) r (part' k) (topic w)) = sel k w (s.sent ++ [r])
        rw [sel_append, ← h.logs k w]
        by_cases hc : r.k = k ∧ r.w = w
        · obtain ⟨rfl, rfl⟩ := hc
          rw [push_here, sel_append, List.append_assoc]
        · rw [sel_push hc, sel_other hc, List.append_nil]
      fresh := by
        intro w hn q i x hx
        rcases mem_push hx with hx | ⟨rfl, -, -⟩
        · exact h.fresh w hn q i x hx
        · intro c; exact hn (c ▸ hw)
      newLe := fun q i => Nat.le_trans (h.newLe q i) (length_push ..)
      newSeen := by
        intro k w hs
        show _ = _ ++ sel k w ((push s.new _ _ r _ _).take _)
        rw [take_push (h.newLe _ _)]
        exact h.newSeen k w hs }
  | processOld p i m hd hk hm =>
    exact { h with
      oldLe := add_le hm h.oldLe
      oldSeen := fun k w => see_more (h.topicOld p i) (h.oldSeen k w)
      drained := by
        intro x hx
        obtain ⟨a, b, c⟩ := h.drained x hx
        refine ⟨a, b, fun j => ?_⟩
        show add s.oldDone p i m x j = _
        unfold add
        have hc : ¬ (x = p ∧ j = i) := by rintro ⟨rfl, -⟩; exact hd hx
        rw [ite_eq_right hc]
        exact c j }
  | look p hp hw =>
    exact { h with
      look := fun _ _ => ⟨hp, hw⟩
      ends := by
        intro x n hl
        by_cases hx : x = p
        · simp [upd, hx] at hl
        · simp only [upd, hx, ite_false] at hl; exact h.ends x n hl }
  | ask p hl =>
    have hw := h.look p (by rw [hl]; intro c; cases c)
    exact { h with
      look := fun _ _ => hw
      ends := by
        intro x n hx
        by_cases hc : x = p
        · subst hc
          simp only [upd, ite_true, Look.ends.injEq] at hx
          intro i; rw [← hx]
        · simp only [upd, hc, ite_false] at hx; exact h.ends x n hx }
  | askEarly p hh => cases hh
  | drain p n hl hn hh =>
    have hw := h.look p (by rw [hl]; intro c; cases c)
    exact { h with
      drained := by
        intro x hx
        rcases upd_true.mp hx with rfl | hx
        · exact ⟨hw.1, hw.2, fun i => (hn i).trans (h.ends _ n hl i)⟩
        · exact h.drained x hx
      started := fun k hs => upd_true.mpr (.inr (h.started k hs)) }
  | forget p =>
    exact { h with
      look := by
        intro x hx
        by_cases hc : x = p
        · simp [upd, hc] at hx
        · simp only [upd, hc, ite_false] at hx; exact h.look x hx
      ends := by
        intro x n hx
        by_cases hc : x = p
        · simp [upd, hc] at hx
        · simp only [upd, hc, ite_false] at hx; exact h.ends x n hx }
  | start q hk hq hd =>
    exact { h with
      waiting := fun x hx => h.waiting x (fun c => hx (upd_true.mpr (.inr c)))
      started := by
        intro k hs
        rcases upd_true.mp hs with hs | hs
        · exact hd k hs
        · exact h.started k hs
      newSeen := by
        intro k w hs
        show sel k w (upd s.newSeen q _ (part' k) k) = _
        by_cases hc : part' k = q
        · have hx := (h.drained _ (hd k hc)).2.2 (topic w)
          have h0 := h.waiting q hq (topic w)
          simp only [upd, hc, ite_true]
          rw [h.oldSeen k w, hx, List.take_length, h0, List.take_zero]
          simp [sel]
        · simp only [upd, hc, ite_false]
          rcases upd_true.mp hs with hs | hs
          · exact absurd hs hc
          · exact h.newSeen k w hs
      kept := fun c => absurd hk c }
  | processNew q i m hq hm =>
    exact { h with
      newLe := add_le hm h.newLe
      waiting := by
        intro x hx j
        show add s.newDone q i m x j = 0
        unfold add
        have hc : ¬ (x = q ∧ j = i) := by rintro ⟨rfl, -⟩; exact hx hq
        rw [ite_eq_right hc]
        exact h.waiting x hx j
      newSeen := fun k w hs => see_more (h.topicNew q i) (h.newSeen k w hs) }
  | clean hs => exact { h with kept := fun _ => hs }

theorem inv_steps {s s' : Sys W I K V P Q} (hs : Steps topic part part' false s s') (h : Inv topic part part' s) :
    Inv topic part part' s' := by
  induction hs with
  | refl => exact h
  | tail _ hs ih => exact inv_step ih hs

/-! ### What it guarantees -/

/-- The state of a key: that of its new task as soon as this has started, before that the one of its old task. -/
noncomputable def processed (part : K → P) (part' : K → Q) (s : Sys W I K V P Q) (k : K) : List (Rec W K V) :=
  if s.started (part' k) then s.newSeen (part' k) k else s.oldSeen (part k) k

/-- **Exactly once, at any moment.** What is processed of a writer's records for a key are the first ones that it has
sent, in their order. None is missing in between, and none is there twice. -/
theorem exactly_once {s : Sys W I K V P Q} (h : Reachable topic part part' false s) (k : K) (w : W) :
    sel k w (processed part part' s k) <+: sel k w s.sent := by
  have h := inv_steps h inv_init
  unfold processed
  rw [← h.logs k w]
  split
  · next hs =>
    rw [h.newSeen k w hs]
    exact (List.prefix_append_right_inj _).mpr ((List.take_prefix _ _).filter _)
  · rw [h.oldSeen k w, List.nil_append]
    exact ((List.take_prefix _ _).filter _).trans (List.prefix_append _ _)

/-- **A key never has two tasks.** When its new one has started, the old one has processed all there is, and never does
anything again. -/
theorem one_task_per_key {s : Sys W I K V P Q} (h : Reachable topic part part' false s) (k : K)
    (hs : s.started (part' k)) : s.drained (part k) ∧ ∀ i, s.oldDone (part k) i = (s.old (part k) i).length := by
  have h := inv_steps h inv_init
  exact ⟨h.started k hs, (h.drained _ (h.started k hs)).2.2⟩

/-- **After a cancellation, nothing has happened.** -/
theorem cancelled_changes_nothing {s : Sys W I K V P Q} (h : Reachable topic part part' false s)
    (hp : s.plan = .cancelled) :
    (∀ w, ¬ s.switched w) ∧ (∀ q i, s.new q i = []) ∧ ∀ p, ¬ s.drained p := by
  have h := inv_steps h inv_init
  have no : s.plan ≠ .switching := by rw [hp]; intro c; cases c
  refine ⟨h.plan no, fun q i => ?_, fun p hd => no (h.drained p hd).1⟩
  apply List.eq_nil_iff_forall_not_mem.mpr
  intro r hr
  exact h.fresh r.w (h.plan no r.w) q i r hr rfl

/-! ### It can always be completed -/

theorem Steps.trans {s s' s'' : Sys W I K V P Q} (h : Steps topic part part' false s s')
    (h' : Steps topic part part' false s' s'') : Steps topic part part' false s s'' := by
  induction h' with
  | refl => exact h
  | tail _ hs ih => exact ih.tail hs

theorem switch_all (l : List W) {s : Sys W I K V P Q} (hp : s.plan = .switching) :
    ∃ s', Steps topic part part' false s s' ∧ s'.sent = s.sent ∧ s'.plan = .switching ∧ s'.kept = s.kept ∧
      ∀ w ∈ l, s'.switched w := by
  induction l with
  | nil => exact ⟨s, .refl s, rfl, hp, rfl, by intro _ h; cases h⟩
  | cons w l ih =>
    obtain ⟨t, ht, a, b, c, d⟩ := ih
    refine ⟨_, ht.tail (.switch w b), a, b, c, ?_⟩
    intro x hx
    rcases List.mem_cons.mp hx with rfl | hx
    · exact upd_true.mpr (.inl rfl)
    · exact upd_true.mpr (.inr (d x hx))

theorem read_old (p : P) (l : List I) {s : Sys W I K V P Q} (h : Inv topic part part' s) (hd : ¬ s.drained p)
    (hk : s.kept) : ∃ s', Steps topic part part' false s s' ∧ s'.sent = s.sent ∧ s'.plan = s.plan ∧
      s'.kept = s.kept ∧ s'.switched = s.switched ∧ s'.drained = s.drained ∧
      ∀ i ∈ l, s'.oldDone p i = (s'.old p i).length := by
  induction l with
  | nil => exact ⟨s, .refl s, rfl, rfl, rfl, rfl, rfl, by intro _ h; cases h⟩
  | cons i l ih =>
    obtain ⟨t, ht, a, b, c, d, e, f⟩ := ih
    have le := (inv_steps ht h).oldLe p i
    refine ⟨_, ht.tail (.processOld p i ((t.old p i).length - t.oldDone p i) (e ▸ hd) (c ▸ hk) (by omega)),
      a, b, c, d, e, ?_⟩
    intro x hx
    show add t.oldDone p i _ p x = (t.old p x).length
    unfold add
    by_cases hc : x = i
    · subst hc; rw [ite_eq_left ⟨rfl, rfl⟩]; omega
    · rw [ite_eq_right (fun e => hc e.2)]
      exact f x ((List.mem_cons.mp hx).resolve_left hc)

theorem drain_all {topics : List I} (hi : ∀ i, i ∈ topics) (l : List P) {s : Sys W I K V P Q}
    (h : Inv topic part part' s) (hp : s.plan = .switching) (hk : s.kept) (hw : ∀ w, s.switched w) :
    ∃ s', Steps topic part part' false s s' ∧ s'.sent = s.sent ∧ s'.plan = .switching ∧ s'.kept ∧
      (∀ w, s'.switched w) ∧ ∀ p ∈ l, s'.drained p := by
  induction l with
  | nil => exact ⟨s, .refl s, rfl, hp, hk, hw, by intro _ h; cases h⟩
  | cons p l ih =>
    obtain ⟨t, ht, a, b, c, d, e⟩ := ih
    by_cases hd : t.drained p
    · refine ⟨t, ht, a, b, c, d, fun x hx => ?_⟩
      rcases List.mem_cons.mp hx with rfl | hx
      · exact hd
      · exact e x hx
    · obtain ⟨u, hu, a', b', c', d', e', f'⟩ := read_old p topics (inv_steps ht h) hd c
      have s1 : Step topic part part' false u _ := .look p (b'.trans b) (d' ▸ d)
      have s2 := Step.ask (topic := topic) (part := part) (part' := part') (hasty := false)
        (s := { u with look := upd u.look p .allSwitched }) p (by simp [upd])
      have s3 := Step.drain (topic := topic) (part := part) (part' := part') (hasty := false)
        (s := { u with look := upd (upd u.look p .allSwitched) p (.ends fun i => (u.old p i).length) }) p
        (fun i => (u.old p i).length) (by simp [upd]) (fun i => f' i (hi i)) (by intro c; cases c)
      refine ⟨_, (ht.trans hu).tail s1 |>.tail s2 |>.tail s3, a'.trans a, b'.trans b, c' ▸ c, d' ▸ d, ?_⟩
      intro x hx
      rcases List.mem_cons.mp hx with rfl | hx
      · exact upd_true.mpr (.inl rfl)
      · exact upd_true.mpr (.inr (e' ▸ e x hx))

theorem start_all (l : List Q) {s : Sys W I K V P Q} (hk : s.kept) (hd : ∀ p, s.drained p) :
    ∃ s', Steps topic part part' false s s' ∧ s'.sent = s.sent ∧ s'.kept ∧ (∀ p, s'.drained p) ∧
      ∀ q ∈ l, s'.started q := by
  induction l with
  | nil => exact ⟨s, .refl s, rfl, hk, hd, by intro _ h; cases h⟩
  | cons q l ih =>
    obtain ⟨t, ht, a, b, c, d⟩ := ih
    by_cases hq : t.started q
    · refine ⟨t, ht, a, b, c, fun x hx => ?_⟩
      rcases List.mem_cons.mp hx with rfl | hx
      · exact hq
      · exact d x hx
    · refine ⟨_, ht.tail (.start q b hq fun k _ => c (part k)), a, b, c, ?_⟩
      intro x hx
      rcases List.mem_cons.mp hx with rfl | hx
      · exact upd_true.mpr (.inl rfl)
      · exact upd_true.mpr (.inr (d x hx))

theorem read_new (l : List (Q × I)) {s : Sys W I K V P Q} (h : Inv topic part part' s) (hs : ∀ q, s.started q) :
    ∃ s', Steps topic part part' false s s' ∧ s'.sent = s.sent ∧ s'.started = s.started ∧
      ∀ x ∈ l, s'.newDone x.1 x.2 = (s'.new x.1 x.2).length := by
  induction l with
  | nil => exact ⟨s, .refl s, rfl, rfl, by intro _ h; cases h⟩
  | cons y l ih =>
    obtain ⟨t, ht, a, b, c⟩ := ih
    have le := (inv_steps ht h).newLe y.1 y.2
    refine ⟨_, ht.tail (.processNew y.1 y.2 ((t.new y.1 y.2).length - t.newDone y.1 y.2) (b ▸ hs y.1) (by omega)),
      a, b, ?_⟩
    intro x hx
    show add t.newDone y.1 y.2 _ x.1 x.2 = (t.new x.1 x.2).length
    unfold add
    by_cases hc : x.1 = y.1 ∧ x.2 = y.2
    · rw [ite_eq_left hc, hc.1, hc.2]; omega
    · rw [ite_eq_right hc]
      refine c x ((List.mem_cons.mp hx).resolve_left ?_)
      rintro rfl; exact hc ⟨rfl, rfl⟩

/-- **No dead ends.** Once the switch has begun, whatever has happened, it can be completed without any new records:
every new task has started, and has processed everything that was ever sent for its keys. This is also so if the old
topics and state are deleted already. -/
theorem way_forward {ws : List W} {is : List I} {ps : List P} {qs : List Q} (hw : ∀ w, w ∈ ws) (hi : ∀ i, i ∈ is)
    (hp : ∀ p, p ∈ ps) (hq : ∀ q, q ∈ qs) {s : Sys W I K V P Q} (h : Reachable topic part part' false s)
    (hs : s.plan = .switching) :
    ∃ s', Steps topic part part' false s s' ∧ s'.sent = s.sent ∧ (∀ q, s'.started q) ∧
      ∀ k w, sel k w (processed part part' s' k) = sel k w s.sent := by
  have h := inv_steps h inv_init
  have started : ∃ t, Steps topic part part' false s t ∧ t.sent = s.sent ∧ ∀ q, t.started q := by
    by_cases hk : s.kept
    · obtain ⟨t, ht, a, b, c, d⟩ := switch_all (topic := topic) (part := part) (part' := part') ws hs
      obtain ⟨u, hu, a', b', c', d', e'⟩ := drain_all hi ps (inv_steps ht h) b (c ▸ hk) (fun w => d w (hw w))
      obtain ⟨v, hv, a'', b'', c'', d''⟩ := start_all (topic := topic) (part := part) (part' := part') qs c'
        (fun p => e' p (hp p))
      exact ⟨v, (ht.trans hu).trans hv, a''.trans (a'.trans a), fun q => d'' q (hq q)⟩
    · exact ⟨s, .refl s, rfl, h.kept hk⟩
  obtain ⟨t, ht, a, b⟩ := started
  obtain ⟨u, hu, a', b', c'⟩ := read_new (qs.flatMap fun q => is.map fun i => (q, i)) (inv_steps ht h) b
  have hinv := inv_steps (ht.trans hu) h
  have all : ∀ q, u.started q := fun q => b' ▸ b q
  refine ⟨u, ht.trans hu, a'.trans a, all, fun k w => ?_⟩
  have full := c' (part' k, topic w) (List.mem_flatMap.mpr ⟨_, hq _, List.mem_map.mpr ⟨_, hi _, rfl⟩⟩)
  rw [processed, ite_eq_left (all _), hinv.newSeen k w (all _), full, List.take_length, hinv.logs k w, a', a]

/-! ### Why it is done like this -/

/-- An old task that asks for the end of its partition **before** it looks at the writers can miss a record for good. -/
theorem other_order_loses_records : ∃ s : Sys Unit Unit Unit Unit Unit Unit,
    Reachable id id id true s ∧ s.started () ∧ s.newDone () () = (s.new () ()).length ∧
      processed id id s () = [] ∧ s.sent ≠ [] := by
  have s0 := Steps.refl (topic := id) (part := id) (part' := id) (hasty := true)
    (init : Sys Unit Unit Unit Unit Unit Unit)
  have s1 := s0.tail (.begin rfl)
  have s2 := s1.tail (.askEarly () rfl)
  have s3 := s2.tail (.writeOld ⟨(), (), ()⟩ (fun h => h))
  have s4 := s3.tail (.switch () rfl)
  have s5 := s4.tail (.drain () (fun _ => 0) (by simp [upd, init]) (fun _ => rfl)
    (fun _ _ => upd_true.mpr (.inl rfl)))
  have s6 := s5.tail (.start () trivial (fun h => h) (fun _ _ => upd_true.mpr (.inl rfl)))
  refine ⟨_, s6, upd_true.mpr (.inl rfl), rfl, ?_, by simp [init]⟩
  simp [processed, upd, init]

/-! ### Copying the state in advance -/

section Copy

variable {S : Type}

/-- Changes of a checkpoint: `none` if a key has not changed, `some none` if it was deleted. -/
abbrev Changes (K S : Type) := K → Option (Option S)

def change (st : K → Option S) (c : Changes K S) : K → Option S := fun k => (c k).getD (st k)

/-- What belongs to a new task. -/
noncomputable def mine {α : Type} (part' : K → Q) (q : Q) (f : K → Option α) : K → Option α :=
  fun k => if part' k = q then f k else none

/-- **The state can be copied while the old task goes on.** A copy from any checkpoint, and then the changes since that,
are the same as a copy at the end. -/
theorem copy_in_advance (part' : K → Q) (q : Q) (cs : List (Changes K S)) (st : K → Option S) :
    mine part' q (cs.foldl change st) = (cs.map (mine part' q)).foldl change (mine part' q st) := by
  induction cs generalizing st with
  | nil => rfl
  | cons c cs ih =>
    rw [List.map_cons, List.foldl_cons, List.foldl_cons, ih]
    congr 1
    funext k
    by_cases hk : part' k = q <;> simp [mine, change, hk]

end Copy

end KStreams.Repartition
