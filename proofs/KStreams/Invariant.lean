import KStreams.Protocol

/-!
# Why the protocol works

One invariant about all owners, and a proof that no step breaks it. In short:

* The durable database can always be brought to the last committed checkpoint.
* The last writer knows the right state, and nobody else is able to commit anymore as soon as it has
  taken over the producer.
* Whoever is able to commit has its redo record in the durable database.
-/

namespace KStreams

variable {K V R O : Type}

/-- The owner waits for Kafka to commit the checkpoint `c`. -/
def Owner.Staged (o : Owner K V O) (c : Checkpoint K V O) : Prop :=
  ∃ r, o.phase = .running r ∧ r.checkpoint = some c ∧ c.status = .staged

section
variable (p : Processor K V R O) (input : Nat → R)

/-- The checkpoint is the right one to come after `h`. -/
structure Next (h : List Nat) (c : Checkpoint K V O) : Prop where
  epoch : c.epoch = h.length + 1
  start : c.start = h.sum
  output : c.output = segment p input h.sum c.size
  changes : c.changes = changesFrom p input h.sum c.size

/-- How the last checkpoint of an owner relates to what is committed. -/
def Progress (h : List Nat) (db : Db K V) (r : Running K V O) : Prop :=
  match r.checkpoint with
  | none =>
    r.epoch = h.length ∧ r.last = h.sum ∧ db.base.apply r.unapplied = state p input r.last
  | some c =>
    r.epoch = c.epoch ∧ r.last = c.start + c.size ∧
    (match c.all with
      | some all => db.base.apply all = state p input r.last ∧ r.unapplied = Changes.none
      | none => db.base.apply r.unapplied = state p input r.last) ∧
    (match c.status with
      | .started => Next p input h c
      | .staged =>
        Next p input h c ∧ db.redo c.epoch = some c.changes ∧ db.committed = h.length
      | .committed => c.epoch = h.length ∧ c.start + c.size = h.sum)

structure RunInv (h : List Nat) (db : Db K V) (r : Running K V O) : Prop where
  good : Good p input h db
  marked : Marked h.length db
  state : r.state = state p input (r.last + r.count)
  dirty : r.dirty = changesFrom p input r.last r.count
  output : r.output = outputFrom p input r.last r.count
  progress : Progress p input h db r

/-- What holds for the last writer. -/
def OwnerInv (h : List Nat) (disk view : Db K V) : Phase K V O → Prop
  | .opened => view = disk
  | .hasProducer => view = disk
  | .hasOffset epoch offset => view = disk ∧ epoch = h.length ∧ offset = h.sum
  | .running r => RunInv p input h view r

structure Inv (s : Sys K V O) : Prop where
  epoch : s.epoch = s.history.length
  offset : s.offset = s.history.sum
  output : s.output = outputOf p input s.history
  good : Good p input s.history s.disk
  marked : Marked s.history.length s.disk
  bound : ∀ i o, s.owners i = some o → i ≤ s.writer ∧ o.producer ≤ s.producer
  unique : ∀ i j o o', s.owners i = some o → s.owners j = some o' →
    o.phase ≠ .opened → o'.phase ≠ .opened → o.producer = o'.producer → i = j
  /-- Whoever is able to commit may do so. -/
  staged : ∀ i o c, s.owners i = some o → o.Staged c → o.producer = s.producer →
    Next p input s.history c ∧ s.disk.redo c.epoch = some c.changes ∧
      s.disk.committed = s.history.length
  /-- When the last writer has the producer, nobody else is able to commit. -/
  alone : ∀ o, s.owners s.writer = some o → o.phase ≠ .opened →
    ∀ j o' c, s.owners j = some o' → j ≠ s.writer → o'.Staged c → o'.producer ≠ s.producer
  owner : ∀ o, s.owners s.writer = some o → OwnerInv p input s.history s.disk o.view o.phase

variable {p input}

theorem inv_initial : Inv p input (Sys.initial : Sys K V O) where
  epoch := rfl
  offset := rfl
  output := rfl
  good := good_empty p input
  marked := ⟨Nat.le_refl _, Nat.le_refl _, Nat.zero_le _⟩
  bound := by intro i o h; cases h
  unique := by intro i j o o' h; cases h
  staged := by intro i o c h; cases h
  alone := by intro o h; cases h
  owner := by intro o h; cases h

/-- For steps that only change one owner: what has to be shown about that owner. -/
theorem Inv.replace {s : Sys K V O} (I : Inv p input s) {i : Nat} {o o' : Owner K V O}
    (hi : s.owners i = some o) (hp : o'.producer = o.producer)
    (hopen : o.phase ≠ .opened)
    (hstaged : ∀ c, o'.Staged c → o.Staged c)
    (howner : i = s.writer → OwnerInv p input s.history s.disk o'.view o'.phase) :
    Inv p input { s with owners := update s.owners i (some o') } where
  epoch := I.epoch
  offset := I.offset
  output := I.output
  good := I.good
  marked := I.marked
  bound := by
    intro j u hu
    by_cases hj : j = i
    · subst hj
      simp only [update_same, Option.some.injEq] at hu
      subst hu; rw [hp]; exact I.bound _ _ hi
    · simp only [update_other _ _ hj] at hu
      exact I.bound _ _ hu
  unique := by
    intro j k u v hu hv ou ov hpr
    by_cases hj : j = i <;> by_cases hk : k = i
    · rw [hj, hk]
    · subst hj
      simp only [update_same, Option.some.injEq] at hu
      simp only [update_other _ _ hk] at hv
      subst hu
      exact I.unique _ _ _ _ hi hv hopen ov (hp ▸ hpr)
    · subst hk
      simp only [update_same, Option.some.injEq] at hv
      simp only [update_other _ _ hj] at hu
      subst hv
      exact I.unique _ _ _ _ hu hi ou hopen (hpr.trans hp)
    · simp only [update_other _ _ hj] at hu
      simp only [update_other _ _ hk] at hv
      exact I.unique _ _ _ _ hu hv ou ov hpr
  staged := by
    intro j u c hu hc hpr
    by_cases hj : j = i
    · subst hj
      simp only [update_same, Option.some.injEq] at hu
      subst hu
      exact I.staged _ _ _ hi (hstaged _ hc) (hp ▸ hpr)
    · simp only [update_other _ _ hj] at hu
      exact I.staged _ _ _ hu hc hpr
  alone := by
    intro w hw hwo j u c hu hjw hc
    have old : ∃ w, s.owners s.writer = some w ∧ w.phase ≠ .opened := by
      by_cases hwi : s.writer = i
      · exact ⟨o, hwi ▸ hi, hopen⟩
      · simp only [update_other _ _ hwi] at hw
        exact ⟨w, hw, hwo⟩
    obtain ⟨w', hw', hwo'⟩ := old
    by_cases hj : j = i
    · subst hj
      simp only [update_same, Option.some.injEq] at hu
      subst hu
      rw [hp]
      exact I.alone _ hw' hwo' _ _ _ hi hjw (hstaged _ hc)
    · simp only [update_other _ _ hj] at hu
      exact I.alone _ hw' hwo' _ _ _ hu hjw hc
  owner := by
    intro w hw
    by_cases hwi : s.writer = i
    · simp only [hwi, update_same, Option.some.injEq] at hw
      subst hw
      exact howner hwi.symm
    · simp only [update_other _ _ hwi] at hw
      exact I.owner _ hw

theorem not_staged {o : Owner K V O} {ph : Phase K V O} (h : o.phase = ph)
    (hn : ∀ r c, ph = .running r → r.checkpoint = some c → c.status ≠ .staged) (c) :
    ¬ o.Staged c := by
  rintro ⟨r, hr, hc, hs⟩
  exact hn r c (h ▸ hr) hc hs

/-! ### What the last writer computes -/

theorem RunInv.process {h : List Nat} {db : Db K V} {r : Running K V O}
    (I : RunInv p input h db r) : RunInv p input h db (r.process p input) where
  good := I.good
  marked := I.marked
  state := by
    show r.state.apply (p.step r.state (input (r.last + r.count))).1 = _
    rw [I.state]; rfl
  dirty := by
    show r.dirty.andThen (p.step r.state (input (r.last + r.count))).1 = _
    rw [I.state, I.dirty]; rfl
  output := by
    show r.output ++ (p.step r.state (input (r.last + r.count))).2 = _
    rw [I.state, I.output]; rfl
  progress := I.progress

theorem RunInv.start {h : List Nat} {db : Db K V} {r : Running K V O} (b : Bool)
    (I : RunInv p input h db r) (hc : r.checkpoint = none) :
    RunInv p input h db (r.start p b) := by
  have hp := I.progress
  simp only [Progress, hc] at hp
  obtain ⟨he, hl, ha⟩ := hp
  have hall : db.base.apply (r.unapplied.andThen r.dirty) =
      KStreams.state p input (r.last + r.count) := by
    rw [Table.apply_andThen, ha, I.dirty, ← state_add]
  refine ⟨I.good, I.marked, I.state, rfl, rfl, ?_⟩
  refine ⟨rfl, rfl, ?_, ?_⟩
  · cases b
    · exact hall
    · exact ⟨hall, rfl⟩
  · refine ⟨by simp [he], hl, ?_, ?_⟩
    · show r.output ++ p.flush r.state r.dirty = _
      rw [I.output, I.state, I.dirty, hl]; rfl
    · show r.dirty = _
      rw [I.dirty, hl]

theorem RunInv.stage {h : List Nat} {db : Db K V} {r : Running K V O} {c : Checkpoint K V O}
    (I : RunInv p input h db r) (hc : r.checkpoint = some c) (hs : c.status = .started) :
    RunInv p input h (db.stage c.epoch c.changes)
      { r with checkpoint := some { c with status := .staged } } := by
  have hp := I.progress
  simp only [Progress, hc, hs] at hp
  obtain ⟨he, hl, ha, hn⟩ := hp
  refine ⟨?_, ?_, I.state, I.dirty, I.output, ?_⟩
  · rw [hn.epoch]; exact good_stage p input I.good _
  · refine ⟨?_, ?_, ?_⟩ <;> simp only [Db.stage, hn.epoch, Nat.add_sub_cancel]
    · exact good_applied p input I.good
    · exact Nat.le_refl _
    · exact Nat.le_succ _
  · refine ⟨he, hl, ha, ⟨hn.epoch, hn.start, hn.output, hn.changes⟩, ?_, ?_⟩
    · simp [Db.stage]
    · simp [Db.stage, hn.epoch]

theorem RunInv.commit {h : List Nat} {db : Db K V} {r : Running K V O} {c : Checkpoint K V O}
    (I : RunInv p input h db r) (hc : r.checkpoint = some c) (hs : c.status = .staged) :
    RunInv p input (c.size :: h) db
      { r with checkpoint := some { c with status := .committed } } := by
  have hp := I.progress
  simp only [Progress, hc, hs] at hp
  obtain ⟨he, hl, ha, hn, hr, hm⟩ := hp
  refine ⟨?_, ?_, I.state, I.dirty, I.output, ?_⟩
  · apply good_commit p input I.good
    rw [← hn.epoch, hr, hn.changes]
  · have := I.marked
    simp only [Marked, List.length_cons] at this ⊢
    omega
  · refine ⟨he, hl, ha, ?_, ?_⟩
    · simp [hn.epoch]
    · simp [hn.start, Nat.add_comm]

theorem RunInv.finish {h : List Nat} {db : Db K V} {r : Running K V O} {c : Checkpoint K V O}
    (I : RunInv p input h db r) (hc : r.checkpoint = some c) (hs : c.status = .committed) :
    RunInv p input h (c.finish db) { r with checkpoint := none } := by
  have hp := I.progress
  simp only [Progress, hc, hs] at hp
  obtain ⟨he, hl, ha, hn, ho⟩ := hp
  cases hall : c.all with
  | none =>
    simp only [hall] at ha
    simp only [Checkpoint.finish, hall]
    exact ⟨I.good, I.marked, I.state, I.dirty, I.output, he.trans hn, hl.trans ho, ha⟩
  | some all =>
    simp only [hall] at ha
    simp only [Checkpoint.finish, hall]
    have hb : (db.applyAll c.epoch all).base = KStreams.state p input h.sum := by
      rw [← ho, ← hl]; exact ha.1
    refine ⟨good_clean p input h hn hb, ?_, I.state, I.dirty, I.output, he.trans hn, hl.trans ho, ?_⟩
    · simp [Marked, Db.applyAll, hn]
    · show Table.apply _ r.unapplied = _
      rw [ha.2, Table.apply_none, hb, hl, ho]

theorem RunInv.publish {h : List Nat} {db : Db K V} {r : Running K V O}
    (I : RunInv p input h db r) (hc : r.checkpoint = none) :
    RunInv p input h { db with committed := r.epoch } r := by
  have hp := I.progress
  simp only [Progress, hc] at hp
  refine ⟨I.good, ?_, I.state, I.dirty, I.output, ?_⟩
  · have := good_applied p input I.good
    simp only [Marked, hp.1]; omega
  · simp only [Progress, hc]; exact hp

theorem runInv_recovered (h : List Nat) :
    RunInv p input h ⟨h.length, h.length, state p input h.sum, fun _ => none⟩
      (⟨h.sum, 0, h.length, state p input h.sum, Changes.none, Changes.none, [], none⟩ :
        Running K V O) :=
  ⟨good_clean p input h rfl rfl, by simp [Marked], rfl, rfl, rfl, rfl, rfl, rfl⟩

/-! ### No step breaks the invariant -/

theorem Inv.step {n : Nat} {s s' : Sys K V O} (I : Inv p input s) (h : Step p input n s s') :
    Inv p input s' := by
  cases h with
  | openDb =>
    have fresh : ∀ j o, s.owners j = some o → j ≠ s.writer + 1 := by
      intro j o hj he
      have := (I.bound _ _ hj).1; omega
    refine ⟨I.epoch, I.offset, I.output, I.good, I.marked, ?_, ?_, ?_, ?_, ?_⟩
    · intro j o hj
      by_cases he : j = s.writer + 1
      · subst he
        simp only [update_same, Option.some.injEq] at hj
        subst hj; exact ⟨Nat.le_refl _, Nat.zero_le _⟩
      · simp only [update_other _ _ he] at hj
        have := I.bound _ _ hj
        exact ⟨by simp only; omega, this.2⟩
    · intro j k o o' hj hk ho ho' hp
      by_cases he : j = s.writer + 1
      · subst he
        simp only [update_same, Option.some.injEq] at hj
        subst hj; exact absurd rfl ho
      · by_cases hf : k = s.writer + 1
        · subst hf
          simp only [update_same, Option.some.injEq] at hk
          subst hk; exact absurd rfl ho'
        · simp only [update_other _ _ he] at hj
          simp only [update_other _ _ hf] at hk
          exact I.unique _ _ _ _ hj hk ho ho' hp
    · intro j o c hj hc hp
      by_cases he : j = s.writer + 1
      · subst he
        simp only [update_same, Option.some.injEq] at hj
        subst hj
        exact absurd hc (not_staged rfl (by intro r c h; cases h) c)
      · simp only [update_other _ _ he] at hj
        exact I.staged _ _ _ hj hc hp
    · intro o ho hop
      simp only [update_same, Option.some.injEq] at ho
      subst ho; exact absurd rfl hop
    · intro o ho
      simp only [update_same, Option.some.injEq] at ho
      subst ho; rfl
  | initProducer i o hi hph =>
    refine ⟨I.epoch, I.offset, I.output, I.good, I.marked, ?_, ?_, ?_, ?_, ?_⟩
    · intro j u hu
      by_cases hj : j = i
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu; exact ⟨(I.bound _ _ hi).1, Nat.le_refl _⟩
      · simp only [update_other _ _ hj] at hu
        have := I.bound _ _ hu
        exact ⟨this.1, by simp only; omega⟩
    · intro j k u v hu hv ou ov hpr
      by_cases hj : j = i <;> by_cases hk : k = i
      · rw [hj, hk]
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        simp only [update_other _ _ hk] at hv
        subst hu
        have := (I.bound _ _ hv).2
        simp only at hpr; omega
      · subst hk
        simp only [update_same, Option.some.injEq] at hv
        simp only [update_other _ _ hj] at hu
        subst hv
        have := (I.bound _ _ hu).2
        simp only at hpr; omega
      · simp only [update_other _ _ hj] at hu
        simp only [update_other _ _ hk] at hv
        exact I.unique _ _ _ _ hu hv ou ov hpr
    · intro j u c hu hc hpr
      by_cases hj : j = i
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu
        exact absurd hc (not_staged rfl (by intro r c h; cases h) c)
      · simp only [update_other _ _ hj] at hu
        have := (I.bound _ _ hu).2
        simp only at hpr; omega
    · intro w hw hwo j u c hu hjw hc
      by_cases hj : j = i
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu
        exact absurd hc (not_staged rfl (by intro r c h; cases h) c)
      · simp only [update_other _ _ hj] at hu
        have := (I.bound _ _ hu).2
        simp only; omega
    · intro w hw
      by_cases hwi : s.writer = i
      · simp only [hwi, update_same, Option.some.injEq] at hw
        subst hw
        have := I.owner o (hwi ▸ hi)
        rw [hph] at this; exact this
      · simp only [update_other _ _ hwi] at hw
        exact I.owner _ hw
  | readOffset i o hi hph =>
    refine I.replace hi rfl (by simp [hph]) ?_ ?_
    · intro c hc
      exact absurd hc (not_staged rfl (by intro r c h; cases h) c)
    · intro hw
      have := I.owner o (hw ▸ hi)
      rw [hph] at this
      exact ⟨this, I.epoch, I.offset⟩
  | recover i o epoch offset db hi hph hrec =>
    refine I.replace hi rfl (by simp [hph]) ?_ ?_
    · intro c hc
      refine absurd hc (not_staged rfl ?_ c)
      intro r c h hc'
      cases h; cases hc'
    · intro hw
      have := I.owner o (hw ▸ hi)
      rw [hph] at this
      obtain ⟨hv, rfl, rfl⟩ := this
      rw [hv, good_recover p input I.good, Option.some.injEq] at hrec
      subst hrec
      exact runInv_recovered _
  | process i o r hi hph _ =>
    refine I.replace hi rfl (by simp [hph]) ?_ ?_
    · rintro c ⟨r', hr, hc, hs⟩
      cases hr
      exact ⟨r, hph, hc, hs⟩
    · intro hw
      have := I.owner o (hw ▸ hi)
      rw [hph] at this
      exact RunInv.process this
  | start i o r b hi hph hc =>
    refine I.replace hi rfl (by simp [hph]) ?_ ?_
    · rintro c ⟨r', hr, hc', hs⟩
      cases hr; cases hc'; cases hs
    · intro hw
      have := I.owner o (hw ▸ hi)
      rw [hph] at this
      exact RunInv.start b this hc
  | stage o r c hi hph hc hs =>
    have hr := I.owner o hi
    rw [hph] at hr
    have hr' := RunInv.stage hr hc hs
    have hopen : o.phase ≠ .opened := by simp [hph]
    have hp := hr'.progress
    simp only [Progress] at hp
    refine ⟨I.epoch, I.offset, I.output, hr'.good, hr'.marked, ?_, ?_, ?_, ?_, ?_⟩
    · intro j u hu
      by_cases hj : j = s.writer
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu
        have := I.bound _ _ hi
        exact this
      · simp only [update_other _ _ hj] at hu
        exact I.bound _ _ hu
    · intro j k u v hu hv ou ov hpr
      by_cases hj : j = s.writer <;> by_cases hk : k = s.writer
      · rw [hj, hk]
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        simp only [update_other _ _ hk] at hv
        subst hu
        exact I.unique _ _ _ _ hi hv hopen ov hpr
      · subst hk
        simp only [update_same, Option.some.injEq] at hv
        simp only [update_other _ _ hj] at hu
        subst hv
        exact I.unique _ _ _ _ hu hi ou hopen hpr
      · simp only [update_other _ _ hj] at hu
        simp only [update_other _ _ hk] at hv
        exact I.unique _ _ _ _ hu hv ou ov hpr
    · intro j u c' hu hc' hpr
      by_cases hj : j = s.writer
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu
        obtain ⟨r', hr1, hr2, -⟩ := hc'
        cases hr1; cases hr2
        exact hp.2.2.2
      · simp only [update_other _ _ hj] at hu
        exact absurd hpr (I.alone _ hi hopen _ _ _ hu hj hc')
    · intro w _ _ j u c' hu hjw hc'
      simp only [update_other _ _ hjw] at hu
      exact I.alone _ hi hopen _ _ _ hu hjw hc'
    · intro w hw
      simp only [update_same, Option.some.injEq] at hw
      subst hw; exact hr'
  | commit i o r c hi hph hc hs hprod =>
    have hopen : o.phase ≠ .opened := by simp [hph]
    have hst : o.Staged c := ⟨r, hph, hc, hs⟩
    obtain ⟨hn, hredo, hcom⟩ := I.staged _ _ _ hi hst hprod
    have none_left : ∀ c', ¬ Owner.Staged
        ({ o with phase := .running { r with checkpoint := some { c with status := .committed } } } :
          Owner K V O) c' := by
      rintro c' ⟨r', hr, hc', hs'⟩
      cases hr; cases hc'; cases hs'
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    · simp [hn.epoch]
    · simp [hn.start, Nat.add_comm]
    · show s.output ++ c.output = _
      rw [I.output, hn.output]; rfl
    · apply good_commit p input I.good
      rw [← hn.epoch, hredo, hn.changes]
    · have := I.marked
      simp only [Marked, List.length_cons] at this ⊢
      omega
    · intro j u hu
      by_cases hj : j = i
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu
        have := I.bound _ _ hi
        exact this
      · simp only [update_other _ _ hj] at hu
        exact I.bound _ _ hu
    · intro j k u v hu hv ou ov hpr
      by_cases hj : j = i <;> by_cases hk : k = i
      · rw [hj, hk]
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        simp only [update_other _ _ hk] at hv
        subst hu
        exact I.unique _ _ _ _ hi hv hopen ov hpr
      · subst hk
        simp only [update_same, Option.some.injEq] at hv
        simp only [update_other _ _ hj] at hu
        subst hv
        exact I.unique _ _ _ _ hu hi ou hopen hpr
      · simp only [update_other _ _ hj] at hu
        simp only [update_other _ _ hk] at hv
        exact I.unique _ _ _ _ hu hv ou ov hpr
    · intro j u c' hu hc' hpr
      by_cases hj : j = i
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu; exact absurd hc' (none_left c')
      · simp only [update_other _ _ hj] at hu
        have ou : u.phase ≠ .opened := by
          obtain ⟨r', hr', -⟩ := hc'; simp [hr']
        exact absurd (I.unique _ _ _ _ hu hi ou hopen (hpr.trans hprod.symm)) hj
    · intro w hw hwo j u c' hu hjw hc'
      by_cases hj : j = i
      · subst hj
        simp only [update_same, Option.some.injEq] at hu
        subst hu; exact absurd hc' (none_left c')
      · simp only [update_other _ _ hj] at hu
        intro hpr
        have ou : u.phase ≠ .opened := by
          obtain ⟨r', hr', -⟩ := hc'; simp [hr']
        exact hj (I.unique _ _ _ _ hu hi ou hopen (hpr.trans hprod.symm))
    · intro w hw
      by_cases hwi : s.writer = i
      · simp only [hwi, update_same, Option.some.injEq] at hw
        subst hw
        have := I.owner o (hwi ▸ hi)
        rw [hph] at this
        exact RunInv.commit this hc hs
      · simp only [update_other _ _ hwi] at hw
        have ho := I.owner _ hw
        by_cases hwo : w.phase = .opened
        · rw [hwo] at ho ⊢; exact ho
        · exact absurd hprod (I.alone _ hw hwo _ _ _ hi (Ne.symm hwi) hst)
  | finish i o r c hi hph hc hs =>
    refine I.replace hi rfl (by simp [hph]) ?_ ?_
    · rintro c' ⟨r', hr, hc', -⟩
      cases hr; cases hc'
    · intro hw
      have := I.owner o (hw ▸ hi)
      rw [hph] at this
      exact RunInv.finish this hc hs
  | publish i o r hi hph hc =>
    refine I.replace hi rfl (by simp [hph]) ?_ ?_
    · rintro c' ⟨r', hr, hc', hs'⟩
      exact ⟨r', hr, hc', hs'⟩
    · intro hw
      have := I.owner o (hw ▸ hi)
      rw [hph] at this
      show OwnerInv _ _ _ _ _ o.phase
      rw [hph]
      exact RunInv.publish this hc
  | flush o hi =>
    have ho := I.owner o hi
    have key : (o.view = s.disk ∨ o.phase ≠ .opened) ∧ Good p input s.history o.view ∧
        Marked s.history.length o.view := by
      cases hph : o.phase with
      | opened => rw [hph] at ho; exact ⟨.inl ho, ho ▸ I.good, ho ▸ I.marked⟩
      | hasProducer => rw [hph] at ho; exact ⟨.inl ho, ho ▸ I.good, ho ▸ I.marked⟩
      | hasOffset e f => rw [hph] at ho; exact ⟨.inl ho.1, ho.1 ▸ I.good, ho.1 ▸ I.marked⟩
      | running r => rw [hph] at ho; exact ⟨.inr (by simp), ho.good, ho.marked⟩
    refine ⟨I.epoch, I.offset, I.output, key.2.1, key.2.2, I.bound, I.unique, ?_, I.alone, ?_⟩
    · intro j u c hu hc hpr
      by_cases hj : j = s.writer
      · subst hj
        rw [hi, Option.some.injEq] at hu
        subst hu
        obtain ⟨r, hph, hc, hs⟩ := hc
        rw [hph] at ho
        have hp := ho.progress
        simp only [Progress, hc, hs] at hp
        exact hp.2.2.2
      · rcases key.1 with hv | hopen
        · show _ ∧ o.view.redo _ = _ ∧ o.view.committed = _
          rw [hv]; exact I.staged _ _ _ hu hc hpr
        · exact absurd hpr (I.alone _ hi hopen _ _ _ hu hj hc)
    · intro w hw
      have hw' : s.owners s.writer = some w := hw
      rw [hi, Option.some.injEq] at hw'
      subst hw'
      cases hph : o.phase with
      | opened => rfl
      | hasProducer => rfl
      | hasOffset e f => rw [hph] at ho; exact ⟨rfl, ho.2⟩
      | running r => rw [hph] at ho; exact ho
  | crash i =>
    have old : ∀ j u, update s.owners i none j = some u → s.owners j = some u := by
      intro j u hu
      by_cases hj : j = i
      · subst hj; simp at hu
      · rwa [update_other _ _ hj] at hu
    exact ⟨I.epoch, I.offset, I.output, I.good, I.marked, fun j u h => I.bound j u (old _ _ h),
      fun j k u v hu hv => I.unique j k u v (old _ _ hu) (old _ _ hv),
      fun j u c hu => I.staged j u c (old _ _ hu),
      fun w hw hwo j u c hu => I.alone w (old _ _ hw) hwo j u c (old _ _ hu),
      fun w hw => I.owner w (old _ _ hw)⟩

theorem Reachable.inv {n : Nat} {s : Sys K V O} (h : Reachable p input n s) : Inv p input s := by
  induction h with
  | initial => exact inv_initial
  | step _ _ hs ih => exact ih.step hs
end

end KStreams
