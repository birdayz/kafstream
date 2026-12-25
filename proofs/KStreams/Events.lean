import KStreams.Invariant

/-!
# Tasks that do not process one fixed sequence

`Protocol` is about a task with one source, whose records have a fixed order. This is the general case: what
comes next is chosen while the task runs, from everything that is `allowed` at that point. After a crash, the
choice may be another one. That is how a task with several sources works, and also one for which it is an event
that time has moved on.

The protocol and its steps are the same as in `Protocol`, and so are the proofs, with sequences instead of
offsets.
-/

namespace KStreams.Events

variable {K V R O : Type}

/-! ## What a task computes -/

section
variable (p : Processor K V R O)

/-- State, changes and output after processing one more. -/
def next (s : Table K V × Changes K V × List O) (m : R) : Table K V × Changes K V × List O :=
  (s.1.apply (p.step s.1 m).1, s.2.1.andThen (p.step s.1 m).1, s.2.2 ++ (p.step s.1 m).2)

def run (t : Table K V) (l : List R) : Table K V × Changes K V × List O :=
  l.foldl (next p) (t, Changes.none, [])

/-- The state after a sequence. -/
def after (l : List R) : Table K V := (run p (fun _ => none) l).1

/-- What `d` changes after `l`. -/
def changes (l d : List R) : Changes K V := (run p (after p l) d).2.1

def outputs (l d : List R) : List O := (run p (after p l) d).2.2

/-- Output of a checkpoint with `d`, after `l`. -/
def segment (l d : List R) : List O := outputs p l d ++ p.flush (after p (l ++ d)) (changes p l d)

/-- Everything in some checkpoints. The newest one is first in the list. -/
def total : List (List R) → List R
  | [] => []
  | d :: ds => total ds ++ d

def outputOf : List (List R) → List O
  | [] => []
  | d :: ds => outputOf ds ++ segment p (total ds) d

theorem fold_state (l : List R) (s : Table K V × Changes K V × List O) (c : Changes K V) (o : List O) :
    (l.foldl (next p) s).1 = (l.foldl (next p) (s.1, c, o)).1 := by
  induction l generalizing s c o with
  | nil => rfl
  | cons m l ih =>
    rw [List.foldl_cons, List.foldl_cons, ih (next p s m) _ _]
    rfl

theorem run_state (l d : List R) : (run p (after p l) d).1 = after p (l ++ d) := by
  unfold after run
  rw [List.foldl_append, fold_state p d (l.foldl (next p) _) Changes.none []]

theorem fold_changes (l : List R) (t : Table K V) (s : Table K V × Changes K V × List O)
    (h : s.1 = t.apply s.2.1) : (l.foldl (next p) s).1 = t.apply (l.foldl (next p) s).2.1 := by
  induction l generalizing s with
  | nil => exact h
  | cons m l ih =>
    rw [List.foldl_cons]
    refine ih _ ?_
    show s.1.apply _ = _
    show s.1.apply (p.step s.1 m).1 = t.apply (s.2.1.andThen (p.step s.1 m).1)
    rw [Table.apply_andThen, ← h]

theorem after_append (l d : List R) : after p (l ++ d) = (after p l).apply (changes p l d) := by
  rw [← run_state]
  exact fold_changes p d _ _ rfl

theorem after_snoc (l : List R) (m : R) :
    after p (l ++ [m]) = (after p l).apply (p.step (after p l) m).1 := by
  unfold after run; rw [List.foldl_append]; rfl

theorem changes_snoc (l d : List R) (m : R) :
    changes p l (d ++ [m]) = (changes p l d).andThen (p.step (after p (l ++ d)) m).1 := by
  rw [← run_state]; unfold changes run; rw [List.foldl_append]; rfl

theorem outputs_snoc (l d : List R) (m : R) :
    outputs p l (d ++ [m]) = outputs p l d ++ (p.step (after p (l ++ d)) m).2 := by
  rw [← run_state]; unfold outputs run; rw [List.foldl_append]; rfl
end

/-! ## The protocol -/

/-- A checkpoint on its way. -/
structure Checkpoint (K V R O : Type) where
  epoch : Nat
  /-- Everything before it. -/
  start : List R
  batch : List R
  changes : Changes K V
  output : List O
  /-- If this checkpoint also applies the changes to the actual keys: everything not applied yet. -/
  all : Option (Changes K V)
  status : Status

/-- An owner that processes records. -/
structure Running (K V R O : Type) where
  /-- Everything up to the last checkpoint, or to where the processing started. -/
  base : List R
  /-- What came since then. -/
  batch : List R
  /-- Number of the last checkpoint that was started. -/
  epoch : Nat
  state : Table K V
  /-- Changed since the last checkpoint. -/
  dirty : Changes K V
  /-- Changed by earlier checkpoints, but not in the actual keys of the database. -/
  unapplied : Changes K V
  output : List O
  checkpoint : Option (Checkpoint K V R O)

inductive Phase (K V R O : Type)
  /-- Has opened the database. -/
  | opened
  /-- Has also taken over the producer. -/
  | hasProducer
  /-- Has also read checkpoint and offsets from Kafka. -/
  | hasOffset (epoch : Nat) (seq : List R)
  | running (r : Running K V R O)

structure Owner (K V R O : Type) where
  producer : Nat
  /-- The database as this owner sees it, with its writes that are not durable yet. -/
  view : Db K V
  phase : Phase K V R O

/-- Everything about one task. -/
structure Sys (K V R O : Type) where
  /-- Committed in Kafka: what was processed, number of the checkpoint, output. Kafka has only one offset per
  source, but that is all an owner needs to go on. -/
  seq : List R
  epoch : Nat
  output : List O
  /-- The newest producer. Only this one can commit. -/
  producer : Nat
  /-- Number of times the database was opened. Only the last writer can make anything durable. -/
  writer : Nat
  /-- The durable database. -/
  disk : Db K V
  /-- Owners by the number that they got when they opened the database. -/
  owners : Nat → Option (Owner K V R O)
  /-- Records in each committed checkpoint, newest first. Only for the proof. -/
  history : List (List R)

def Sys.initial : Sys K V R O := ⟨[], 0, [], 0, 0, Db.empty, fun _ => none, []⟩



section
variable (p : Processor K V R O)

def Running.process (r : Running K V R O) (m : R) : Running K V R O :=
  let s := p.step r.state m
  { r with
    batch := r.batch ++ [m]
    state := r.state.apply s.1
    dirty := r.dirty.andThen s.1
    output := r.output ++ s.2 }

/-- `Task::start_checkpoint` -/
def Running.start (r : Running K V R O) (applyAll : Bool) : Running K V R O :=
  let unapplied := r.unapplied.andThen r.dirty
  { base := r.base ++ r.batch
    batch := []
    epoch := r.epoch + 1
    state := r.state
    dirty := Changes.none
    unapplied := if applyAll then Changes.none else unapplied
    output := []
    checkpoint := some
      { epoch := r.epoch + 1
        start := r.base
        batch := r.batch
        changes := r.dirty
        output := r.output ++ p.flush r.state r.dirty
        all := if applyAll then some unapplied else none
        status := .started } }

def Checkpoint.finish (c : Checkpoint K V R O) (db : Db K V) : Db K V :=
  match c.all with
  | some all => db.applyAll c.epoch all
  | none => db

/-- Everything that can happen. `allowed` tells what may be processed next, after everything before. -/
inductive Step (allowed : List R → R → Prop) : Sys K V R O → Sys K V R O → Prop
  /-- A new owner opens the database. -/
  | openDb (s : Sys K V R O) :
    Step allowed s
      { s with
        writer := s.writer + 1
        owners := update s.owners (s.writer + 1) (some ⟨0, s.disk, .opened⟩) }
  | initProducer (s : Sys K V R O) (i : Nat) (o : Owner K V R O) :
    s.owners i = some o → o.phase = .opened →
    Step allowed s
      { s with
        producer := s.producer + 1
        owners := update s.owners i (some ⟨s.producer + 1, o.view, .hasProducer⟩) }
  | readOffset (s : Sys K V R O) (i : Nat) (o : Owner K V R O) :
    s.owners i = some o → o.phase = .hasProducer →
    Step allowed s
      { s with owners := update s.owners i (some { o with phase := .hasOffset s.epoch s.seq }) }
  /-- If this fails, the owner gives up, which is a `crash`. -/
  | recover (s : Sys K V R O) (i : Nat) (o : Owner K V R O) (epoch : Nat) (seq : List R) (db : Db K V) :
    s.owners i = some o → o.phase = .hasOffset epoch seq → o.view.recover epoch = some db →
    Step allowed s
      { s with
        owners := update s.owners i (some
          ⟨o.producer, db, .running
            ⟨seq, [], epoch, db.base, Changes.none, Changes.none, [], none⟩⟩) }
  /-- Also while a checkpoint is on its way. -/
  | process (s : Sys K V R O) (i : Nat) (o : Owner K V R O) (r : Running K V R O) (m : R) :
    s.owners i = some o → o.phase = .running r → allowed (r.base ++ r.batch) m →
    Step allowed s
      { s with owners := update s.owners i (some { o with phase := .running (r.process p m) }) }
  | start (s : Sys K V R O) (i : Nat) (o : Owner K V R O) (r : Running K V R O) (applyAll : Bool) :
    s.owners i = some o → o.phase = .running r → r.checkpoint = none →
    Step allowed s
      { s with owners := update s.owners i (some { o with phase := .running (r.start p applyAll) }) }
  /-- Writes the redo record and waits until it is durable. -/
  | stage (s : Sys K V R O) (o : Owner K V R O) (r : Running K V R O) (c : Checkpoint K V R O) :
    s.owners s.writer = some o → o.phase = .running r → r.checkpoint = some c →
    c.status = .started →
    Step allowed s
      { s with
        disk := o.view.stage c.epoch c.changes
        owners := update s.owners s.writer (some
          { o with
            view := o.view.stage c.epoch c.changes
            phase := .running { r with checkpoint := some { c with status := .staged } } }) }
  /-- The Kafka transaction. The owner may crash before it gets the answer. -/
  | commit (s : Sys K V R O) (i : Nat) (o : Owner K V R O) (r : Running K V R O) (c : Checkpoint K V R O) :
    s.owners i = some o → o.phase = .running r → r.checkpoint = some c → c.status = .staged →
    o.producer = s.producer →
    Step allowed s
      { s with
        seq := c.start ++ c.batch
        epoch := c.epoch
        output := s.output ++ c.output
        history := c.batch :: s.history
        owners := update s.owners i (some
          { o with phase := .running { r with checkpoint := some { c with status := .committed } } }) }
  /-- Applies the changes, if it is time for that. This is not durable yet. -/
  | finish (s : Sys K V R O) (i : Nat) (o : Owner K V R O) (r : Running K V R O) (c : Checkpoint K V R O) :
    s.owners i = some o → o.phase = .running r → r.checkpoint = some c → c.status = .committed →
    Step allowed s
      { s with
        owners := update s.owners i (some
          { o with view := c.finish o.view, phase := .running { r with checkpoint := none } }) }
  /-- Lets readers see the last checkpoint when there is nothing to do. -/
  | publish (s : Sys K V R O) (i : Nat) (o : Owner K V R O) (r : Running K V R O) :
    s.owners i = some o → o.phase = .running r → r.checkpoint = none →
    Step allowed s
      { s with
        owners := update s.owners i (some { o with view := { o.view with committed := r.epoch } }) }
  /-- SlateDB may make writes durable at any time. -/
  | flush (s : Sys K V R O) (o : Owner K V R O) :
    s.owners s.writer = some o → Step allowed s { s with disk := o.view }
  /-- Also errors and clean ends. -/
  | crash (s : Sys K V R O) (i : Nat) :
    Step allowed s { s with owners := update s.owners i none }

/-- Any number of steps. -/
inductive Reachable (allowed : List R → R → Prop) : Sys K V R O → Prop
  | initial : Reachable allowed Sys.initial
  | step {s s' : Sys K V R O} : Reachable allowed s → Step p allowed s s' → Reachable allowed s'

/-! ## The invariant -/

/-- `redo` has the changes of the checkpoints `recent`, which came after `old`. -/
def Covers (redo : Nat → Option (Changes K V)) (old : List (List R)) : List (List R) → Prop
  | [] => True
  | d :: ds => Covers redo old ds ∧
    redo (ds.length + old.length + 1) = some (changes p (total (ds ++ old)) d)

/-- The database has everything that is needed to get to the last committed checkpoint. -/
def Good (history : List (List R)) (db : Db K V) : Prop :=
  ∃ recent old, history = recent ++ old ∧ db.applied = old.length ∧
    db.base = after p (total old) ∧ Covers p db.redo old recent

/-- What readers see is committed, and at most one checkpoint old. -/
def Marked (epoch : Nat) (db : Db K V) : Prop :=
  db.applied ≤ db.committed ∧ db.committed ≤ epoch ∧ epoch ≤ db.committed + 1

theorem covers_congr {redo redo' : Nat → Option (Changes K V)} {old recent : List (List R)}
    (h : ∀ e, e ≤ recent.length + old.length → redo' e = redo e)
    (hc : Covers p redo old recent) : Covers p redo' old recent := by
  induction recent with
  | nil => trivial
  | cons d ds ih =>
    refine ⟨ih (fun e he => h e ?_) hc.1, ?_⟩
    · simp only [List.length_cons]; omega
    · rw [h _ (by simp only [List.length_cons]; omega)]; exact hc.2

theorem covers_replay {redo : Nat → Option (Changes K V)} {old recent : List (List R)}
    (hc : Covers p redo old recent) :
    replay redo old.length (after p (total old)) recent.length =
      some (after p (total (recent ++ old))) := by
  induction recent with
  | nil => rfl
  | cons d ds ih =>
    rw [List.length_cons, replay, ih hc.1, Option.bind_some, hc.2, Option.map_some,
      ← after_append]
    rfl

theorem good_empty : Good p [] (Db.empty : Db K V) :=
  ⟨[], [], rfl, rfl, rfl, trivial⟩

theorem good_applied {h : List (List R)} {db : Db K V} (g : Good p h db) :
    db.applied ≤ h.length := by
  obtain ⟨recent, old, rfl, ha, -, -⟩ := g
  simp [ha]

/-- A database at the last checkpoint, without redo records. -/
theorem good_clean (h : List (List R)) {db : Db K V} (ha : db.applied = h.length)
    (hb : db.base = after p (total h)) : Good p h db :=
  ⟨[], h, rfl, ha, hb, trivial⟩

theorem good_recover {h : List (List R)} {db : Db K V} (g : Good p h db) :
    db.recover h.length = some ⟨h.length, h.length, after p (total h), fun _ => none⟩ := by
  obtain ⟨recent, old, rfl, ha, hb, hc⟩ := g
  have hle : db.applied ≤ (recent ++ old).length := by simp [ha]
  have hsub : (recent ++ old).length - db.applied = recent.length := by simp [ha]
  rw [Db.recover, ite_eq_left hle, hsub, ha, hb, covers_replay p hc]
  rfl

/-- The redo record of the next checkpoint does not disturb the others. -/
theorem good_stage {h : List (List R)} {db : Db K V} (g : Good p h db) (c : Changes K V) :
    Good p h (db.stage (h.length + 1) c) := by
  obtain ⟨recent, old, rfl, ha, hb, hc⟩ := g
  refine ⟨recent, old, rfl, ha, hb, covers_congr p (fun e he => ?_) hc⟩
  exact update_other _ _ (by simp only [List.length_append]; omega)

/-- With the redo record of a checkpoint, the database stays good when that is committed. -/
theorem good_commit {h : List (List R)} {db : Db K V} {d : List R} (g : Good p h db)
    (hr : db.redo (h.length + 1) = some (changes p (total h) d)) :
    Good p (d :: h) db := by
  obtain ⟨recent, old, rfl, ha, hb, hc⟩ := g
  refine ⟨d :: recent, old, rfl, ha, hb, hc, ?_⟩
  simpa only [List.length_append] using hr
end

/-- The owner waits for Kafka to commit the checkpoint `c`. -/
def Owner.Staged (o : Owner K V R O) (c : Checkpoint K V R O) : Prop :=
  ∃ r, o.phase = .running r ∧ r.checkpoint = some c ∧ c.status = .staged

section
variable (p : Processor K V R O)

/-- The checkpoint is the right one to come after `h`. -/
structure Next (h : List (List R)) (c : Checkpoint K V R O) : Prop where
  epoch : c.epoch = h.length + 1
  start : c.start = total h
  output : c.output = segment p (total h) c.batch
  changes : c.changes = changes p (total h) c.batch

/-- How the last checkpoint of an owner relates to what is committed. -/
def Progress (h : List (List R)) (db : Db K V) (r : Running K V R O) : Prop :=
  match r.checkpoint with
  | none =>
    r.epoch = h.length ∧ r.base = total h ∧ db.base.apply r.unapplied = after p r.base
  | some c =>
    r.epoch = c.epoch ∧ r.base = c.start ++ c.batch ∧
    (match c.all with
      | some all => db.base.apply all = after p r.base ∧ r.unapplied = Changes.none
      | none => db.base.apply r.unapplied = after p r.base) ∧
    (match c.status with
      | .started => Next p h c
      | .staged =>
        Next p h c ∧ db.redo c.epoch = some c.changes ∧ db.committed = h.length
      | .committed => c.epoch = h.length ∧ c.start ++ c.batch = total h)

structure RunInv (h : List (List R)) (db : Db K V) (r : Running K V R O) : Prop where
  good : Good p h db
  marked : Marked h.length db
  state : r.state = after p (r.base ++ r.batch)
  dirty : r.dirty = changes p r.base r.batch
  output : r.output = outputs p r.base r.batch
  progress : Progress p h db r

/-- What holds for the last writer. -/
def OwnerInv (h : List (List R)) (disk view : Db K V) : Phase K V R O → Prop
  | .opened => view = disk
  | .hasProducer => view = disk
  | .hasOffset epoch seq => view = disk ∧ epoch = h.length ∧ seq = total h
  | .running r => RunInv p h view r

structure Inv (s : Sys K V R O) : Prop where
  epoch : s.epoch = s.history.length
  seq : s.seq = total s.history
  output : s.output = outputOf p s.history
  good : Good p s.history s.disk
  marked : Marked s.history.length s.disk
  bound : ∀ i o, s.owners i = some o → i ≤ s.writer ∧ o.producer ≤ s.producer
  unique : ∀ i j o o', s.owners i = some o → s.owners j = some o' →
    o.phase ≠ .opened → o'.phase ≠ .opened → o.producer = o'.producer → i = j
  /-- Whoever is able to commit may do so. -/
  staged : ∀ i o c, s.owners i = some o → o.Staged c → o.producer = s.producer →
    Next p s.history c ∧ s.disk.redo c.epoch = some c.changes ∧
      s.disk.committed = s.history.length
  /-- When the last writer has the producer, nobody else is able to commit. -/
  alone : ∀ o, s.owners s.writer = some o → o.phase ≠ .opened →
    ∀ j o' c, s.owners j = some o' → j ≠ s.writer → o'.Staged c → o'.producer ≠ s.producer
  owner : ∀ o, s.owners s.writer = some o → OwnerInv p s.history s.disk o.view o.phase

variable {p}

theorem inv_initial : Inv p (Sys.initial : Sys K V R O) where
  epoch := rfl
  seq := rfl
  output := rfl
  good := good_empty p
  marked := ⟨Nat.le_refl _, Nat.le_refl _, Nat.zero_le _⟩
  bound := by intro i o h; cases h
  unique := by intro i j o o' h; cases h
  staged := by intro i o c h; cases h
  alone := by intro o h; cases h
  owner := by intro o h; cases h

/-- For steps that only change one owner: what has to be shown about that owner. -/
theorem Inv.replace {s : Sys K V R O} (I : Inv p s) {i : Nat} {o o' : Owner K V R O}
    (hi : s.owners i = some o) (hp : o'.producer = o.producer)
    (hopen : o.phase ≠ .opened)
    (hstaged : ∀ c, o'.Staged c → o.Staged c)
    (howner : i = s.writer → OwnerInv p s.history s.disk o'.view o'.phase) :
    Inv p { s with owners := update s.owners i (some o') } where
  epoch := I.epoch
  seq := I.seq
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

theorem not_staged {o : Owner K V R O} {ph : Phase K V R O} (h : o.phase = ph)
    (hn : ∀ r c, ph = .running r → r.checkpoint = some c → c.status ≠ .staged) (c) :
    ¬ o.Staged c := by
  rintro ⟨r, hr, hc, hs⟩
  exact hn r c (h ▸ hr) hc hs

/-! ### What the last writer computes -/

theorem RunInv.process {h : List (List R)} {db : Db K V} {r : Running K V R O} (m : R)
    (I : RunInv p h db r) : RunInv p h db (r.process p m) where
  good := I.good
  marked := I.marked
  state := by
    show r.state.apply (p.step r.state m).1 = after p (r.base ++ (r.batch ++ [m]))
    rw [I.state, ← List.append_assoc, after_snoc]
  dirty := by
    show r.dirty.andThen (p.step r.state m).1 = changes p r.base (r.batch ++ [m])
    rw [I.state, I.dirty, changes_snoc]
  output := by
    show r.output ++ (p.step r.state m).2 = outputs p r.base (r.batch ++ [m])
    rw [I.state, I.output, outputs_snoc]
  progress := I.progress

theorem RunInv.start {h : List (List R)} {db : Db K V} {r : Running K V R O} (b : Bool)
    (I : RunInv p h db r) (hc : r.checkpoint = none) :
    RunInv p h db (r.start p b) := by
  have hp := I.progress
  simp only [Progress, hc] at hp
  obtain ⟨he, hl, ha⟩ := hp
  have hall : db.base.apply (r.unapplied.andThen r.dirty) =
      after p (r.base ++ r.batch) := by
    rw [Table.apply_andThen, ha, I.dirty, ← after_append]
  refine ⟨I.good, I.marked, I.state.trans (by rw [show (r.start p b).base ++ (r.start p b).batch =
    (r.base ++ r.batch) ++ [] from rfl, List.append_nil]), rfl, rfl, ?_⟩
  refine ⟨rfl, rfl, ?_, ?_⟩
  · cases b
    · exact hall
    · exact ⟨hall, rfl⟩
  · refine ⟨by simp [he], hl, ?_, ?_⟩
    · show r.output ++ p.flush r.state r.dirty = _
      rw [I.output, I.state, I.dirty, hl]; rfl
    · show r.dirty = _
      rw [I.dirty, hl]

theorem RunInv.stage {h : List (List R)} {db : Db K V} {r : Running K V R O} {c : Checkpoint K V R O}
    (I : RunInv p h db r) (hc : r.checkpoint = some c) (hs : c.status = .started) :
    RunInv p h (db.stage c.epoch c.changes)
      { r with checkpoint := some { c with status := .staged } } := by
  have hp := I.progress
  simp only [Progress, hc, hs] at hp
  obtain ⟨he, hl, ha, hn⟩ := hp
  refine ⟨?_, ?_, I.state, I.dirty, I.output, ?_⟩
  · rw [hn.epoch]; exact good_stage p I.good _
  · refine ⟨?_, ?_, ?_⟩ <;> simp only [Db.stage, hn.epoch, Nat.add_sub_cancel]
    · exact good_applied p I.good
    · exact Nat.le_refl _
    · exact Nat.le_succ _
  · refine ⟨he, hl, ha, ⟨hn.epoch, hn.start, hn.output, hn.changes⟩, ?_, ?_⟩
    · simp [Db.stage]
    · simp [Db.stage, hn.epoch]

theorem RunInv.commit {h : List (List R)} {db : Db K V} {r : Running K V R O} {c : Checkpoint K V R O}
    (I : RunInv p h db r) (hc : r.checkpoint = some c) (hs : c.status = .staged) :
    RunInv p (c.batch :: h) db
      { r with checkpoint := some { c with status := .committed } } := by
  have hp := I.progress
  simp only [Progress, hc, hs] at hp
  obtain ⟨he, hl, ha, hn, hr, hm⟩ := hp
  refine ⟨?_, ?_, I.state, I.dirty, I.output, ?_⟩
  · apply good_commit p I.good
    rw [← hn.epoch, hr, hn.changes]
  · have := I.marked
    simp only [Marked, List.length_cons] at this ⊢
    omega
  · refine ⟨he, hl, ha, ?_, ?_⟩
    · simp [hn.epoch]
    · rw [hn.start]; rfl

theorem RunInv.finish {h : List (List R)} {db : Db K V} {r : Running K V R O} {c : Checkpoint K V R O}
    (I : RunInv p h db r) (hc : r.checkpoint = some c) (hs : c.status = .committed) :
    RunInv p h (c.finish db) { r with checkpoint := none } := by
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
    have hb : (db.applyAll c.epoch all).base = after p (total h) := by
      rw [← ho, ← hl]; exact ha.1
    refine ⟨good_clean p h hn hb, ?_, I.state, I.dirty, I.output, he.trans hn, hl.trans ho, ?_⟩
    · simp [Marked, Db.applyAll, hn]
    · show Table.apply _ r.unapplied = _
      rw [ha.2, Table.apply_none, hb, hl, ho]

theorem RunInv.publish {h : List (List R)} {db : Db K V} {r : Running K V R O}
    (I : RunInv p h db r) (hc : r.checkpoint = none) :
    RunInv p h { db with committed := r.epoch } r := by
  have hp := I.progress
  simp only [Progress, hc] at hp
  refine ⟨I.good, ?_, I.state, I.dirty, I.output, ?_⟩
  · have := good_applied p I.good
    simp only [Marked, hp.1]; omega
  · simp only [Progress, hc]; exact hp

theorem runInv_recovered (h : List (List R)) :
    RunInv p h ⟨h.length, h.length, after p (total h), fun _ => none⟩
      (⟨total h, [], h.length, after p (total h), Changes.none, Changes.none, [], none⟩ :
        Running K V R O) :=
  ⟨good_clean p h rfl rfl, by simp [Marked], by rw [List.append_nil], rfl, rfl, rfl, rfl, rfl⟩

/-! ### No step breaks the invariant -/

theorem Inv.step {allowed : List R → R → Prop} {s s' : Sys K V R O} (I : Inv p s) (h : Step p allowed s s') :
    Inv p s' := by
  cases h with
  | openDb =>
    have fresh : ∀ j o, s.owners j = some o → j ≠ s.writer + 1 := by
      intro j o hj he
      have := (I.bound _ _ hj).1; omega
    refine ⟨I.epoch, I.seq, I.output, I.good, I.marked, ?_, ?_, ?_, ?_, ?_⟩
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
    refine ⟨I.epoch, I.seq, I.output, I.good, I.marked, ?_, ?_, ?_, ?_, ?_⟩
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
      exact ⟨this, I.epoch, I.seq⟩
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
      rw [hv, good_recover p I.good, Option.some.injEq] at hrec
      subst hrec
      exact runInv_recovered _
  | process i o r m hi hph _ =>
    refine I.replace hi rfl (by simp [hph]) ?_ ?_
    · rintro c ⟨r', hr, hc, hs⟩
      cases hr
      exact ⟨r, hph, hc, hs⟩
    · intro hw
      have := I.owner o (hw ▸ hi)
      rw [hph] at this
      exact RunInv.process m this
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
    refine ⟨I.epoch, I.seq, I.output, hr'.good, hr'.marked, ?_, ?_, ?_, ?_, ?_⟩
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
          Owner K V R O) c' := by
      rintro c' ⟨r', hr, hc', hs'⟩
      cases hr; cases hc'; cases hs'
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    · simp [hn.epoch]
    · show c.start ++ c.batch = _
      rw [hn.start]; rfl
    · show s.output ++ c.output = _
      rw [I.output, hn.output]; rfl
    · apply good_commit p I.good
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
      show OwnerInv _ _ _ _ o.phase
      rw [hph]
      exact RunInv.publish this hc
  | flush o hi =>
    have ho := I.owner o hi
    have key : (o.view = s.disk ∨ o.phase ≠ .opened) ∧ Good p s.history o.view ∧
        Marked s.history.length o.view := by
      cases hph : o.phase with
      | opened => rw [hph] at ho; exact ⟨.inl ho, ho ▸ I.good, ho ▸ I.marked⟩
      | hasProducer => rw [hph] at ho; exact ⟨.inl ho, ho ▸ I.good, ho ▸ I.marked⟩
      | hasOffset e f => rw [hph] at ho; exact ⟨.inl ho.1, ho.1 ▸ I.good, ho.1 ▸ I.marked⟩
      | running r => rw [hph] at ho; exact ⟨.inr (by simp), ho.good, ho.marked⟩
    refine ⟨I.epoch, I.seq, I.output, key.2.1, key.2.2, I.bound, I.unique, ?_, I.alone, ?_⟩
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
    exact ⟨I.epoch, I.seq, I.output, I.good, I.marked, fun j u h => I.bound j u (old _ _ h),
      fun j k u v hu hv => I.unique j k u v (old _ _ hu) (old _ _ hv),
      fun j u c hu => I.staged j u c (old _ _ hu),
      fun w hw hwo j u c hu => I.alone w (old _ _ hw) hwo j u c (old _ _ hu),
      fun w hw => I.owner w (old _ _ hw)⟩

variable {allowed : List R → R → Prop} {s : Sys K V R O}

theorem Reachable.inv (h : Reachable p allowed s) : Inv p s := by
  induction h with
  | initial => exact inv_initial
  | step _ hs ih => exact ih.step hs

/-! ## What holds for a task -/

/-- Each one was allowed after those before it. -/
inductive Valid (allowed : List R → R → Prop) : List R → Prop
  | nil : Valid allowed []
  | snoc {l : List R} {m : R} : Valid allowed l → allowed l m → Valid allowed (l ++ [m])

def Phase.Valid (allowed : List R → R → Prop) : Phase K V R O → Prop
  | .opened => True
  | .hasProducer => True
  | .hasOffset _ seq => Events.Valid allowed seq
  | .running r => Events.Valid allowed (r.base ++ r.batch) ∧
    ∀ c, r.checkpoint = some c → Events.Valid allowed (c.start ++ c.batch)

/-- Only what was allowed gets processed, by any owner. -/
theorem Reachable.valid (h : Reachable p allowed s) :
    Valid allowed s.seq ∧ ∀ i o, s.owners i = some o → o.phase.Valid allowed := by
  induction h with
  | initial => exact ⟨.nil, fun i o h => by cases h⟩
  | @step s s' _ hs ih =>
    -- For steps that change one owner.
    have one : ∀ {i : Nat} {o' : Owner K V R O}, o'.phase.Valid allowed →
        ∀ j o, update s.owners i (some o') j = some o → o.phase.Valid allowed := by
      intro i o' ho' j o hj
      by_cases hji : j = i
      · subst hji; rw [update_same] at hj; cases hj; exact ho'
      · rw [update_other _ _ hji] at hj; exact ih.2 j o hj
    have run : ∀ {i : Nat} {o : Owner K V R O} {r : Running K V R O}, s.owners i = some o →
        o.phase = .running r → Valid allowed (r.base ++ r.batch) ∧
          ∀ c, r.checkpoint = some c → Valid allowed (c.start ++ c.batch) := by
      intro i o r hi hr
      have := ih.2 i o hi
      rw [hr] at this; exact this
    cases hs with
    | openDb => exact ⟨ih.1, one trivial⟩
    | initProducer i o _ _ => exact ⟨ih.1, one trivial⟩
    | readOffset i o _ _ => exact ⟨ih.1, one ih.1⟩
    | recover i o ep seq db hi hph _ =>
      have := ih.2 i o hi
      rw [hph] at this
      exact ⟨ih.1, one ⟨by rw [List.append_nil]; exact this, fun c hc => by cases hc⟩⟩
    | process i o r m hi hph hm =>
      have := run hi hph
      refine ⟨ih.1, one ⟨?_, this.2⟩⟩
      show Valid allowed (r.base ++ (r.batch ++ [m]))
      rw [← List.append_assoc]; exact this.1.snoc hm
    | start i o r b hi hph _ =>
      have := run hi hph
      refine ⟨ih.1, one ⟨?_, ?_⟩⟩
      · show Valid allowed ((r.base ++ r.batch) ++ [])
        rw [List.append_nil]; exact this.1
      · intro c hc; cases hc; exact this.1
    | stage o r c hi hph hc _ =>
      have := run hi hph
      exact ⟨ih.1, one ⟨this.1, fun c' hc' => by cases hc'; exact this.2 c hc⟩⟩
    | commit i o r c hi hph hc _ _ =>
      have := run hi hph
      exact ⟨this.2 c hc, one ⟨this.1, fun c' hc' => by cases hc'; exact this.2 c hc⟩⟩
    | finish i o r c hi hph _ _ =>
      exact ⟨ih.1, one ⟨(run hi hph).1, fun c' hc' => by cases hc'⟩⟩
    | publish i o r hi hph _ =>
      refine ⟨ih.1, one ?_⟩
      show o.phase.Valid allowed
      exact ih.2 i o hi
    | flush o _ => exact ih
    | crash i =>
      refine ⟨ih.1, fun j o hj => ?_⟩
      by_cases hji : j = i
      · subst hji; simp only [update_same] at hj; cases hj
      · simp only [update_other _ _ hji] at hj; exact ih.2 j o hj

/-- **Exactly once.** The committed output is that of one sequence, in which everything was allowed. -/
theorem exactly_once (h : Reachable p allowed s) (hf : ∀ t c, p.flush t c = []) :
    s.output = outputs p [] s.seq ∧ Valid allowed s.seq := by
  refine ⟨?_, h.valid.1⟩
  rw [h.inv.output, h.inv.seq]
  generalize s.history = hist
  induction hist with
  | nil => rfl
  | cons d ds ih =>
    have append : ∀ l d : List R, outputs p [] (l ++ d) = outputs p [] l ++ outputs p l d := by
      intro l d
      have : ∀ (d : List R) (a : List R), d.reverse = a →
          outputs p [] (l ++ d) = outputs p [] l ++ outputs p l d := by
        intro d a
        induction a generalizing d with
        | nil =>
          intro ha
          have : d = [] := by simpa using ha
          subst this; simp [outputs, run]
        | cons m a iha =>
          intro ha
          have hd : d = a.reverse ++ [m] := by rw [← List.reverse_reverse d, ha, List.reverse_cons]
          subst hd
          rw [← List.append_assoc, outputs_snoc, iha a.reverse (List.reverse_reverse a), outputs_snoc,
            List.append_assoc]
          rfl
      exact this d _ rfl
    rw [outputOf, ih, segment, hf, List.append_nil, total, append]

/-- **No state gets lost.** A new owner finds exactly the state of what is committed. -/
theorem takeover (h : Reachable p allowed s) :
    ∃ db, s.disk.recover s.epoch = some db ∧ db.base = after p s.seq := by
  refine ⟨⟨s.history.length, s.history.length, after p (total s.history), fun _ => none⟩, ?_, ?_⟩
  · rw [h.inv.epoch]; exact good_recover p h.inv.good
  · rw [h.inv.seq]

/-- Any number of steps. -/
inductive Steps (p : Processor K V R O) (allowed : List R → R → Prop) : Sys K V R O → Sys K V R O → Prop
  | refl (s : Sys K V R O) : Steps p allowed s s
  | tail {s s' s'' : Sys K V R O} : Steps p allowed s s' → Step p allowed s' s'' → Steps p allowed s s''

/-- **No dead ends.** Whatever happened, a new owner can process and commit anything that is allowed next. -/
theorem way_forward (h : Reachable p allowed s) {m : R} (hm : allowed s.seq m) :
    ∃ s', Steps p allowed s s' ∧ s'.seq = s.seq ++ [m] := by
  have h1 := (Steps.refl s).tail (.openDb s : Step p allowed s _)
  have h2 := h1.tail (.initProducer _ (s.writer + 1) _ (update_same _ _ _) rfl)
  have h3 := h2.tail (.readOffset _ (s.writer + 1) _ (update_same _ _ _) rfl)
  have hrec := good_recover p h.inv.good
  rw [← h.inv.epoch] at hrec
  have h4 := h3.tail (.recover _ (s.writer + 1) _ s.epoch s.seq _ (update_same _ _ _) rfl hrec)
  have h5 := h4.tail (.process _ (s.writer + 1) _ _ m (update_same _ _ _) rfl
    (by show allowed (s.seq ++ []) m; rw [List.append_nil]; exact hm))
  have h6 := h5.tail (.start _ (s.writer + 1) _ _ true (update_same _ _ _) rfl rfl)
  have h7 := h6.tail (.stage _ _ _ _ (update_same _ _ _) rfl rfl rfl)
  have h8 := h7.tail (.commit _ (s.writer + 1) _ _ _ (update_same _ _ _) rfl rfl rfl rfl)
  exact ⟨_, h8, rfl⟩
end

/-! ## Several sources

An event is a record together with the number of its source. The next record of a source is the one at the
position of the task there, which is the number of records from this source so far. -/

section
variable {M : Type} {p : Processor K V (Nat × M) O} {log : Nat → List M} {s : Sys K V (Nat × M) O}

/-- What a sequence has from one source. -/
def fromSource (i : Nat) (l : List (Nat × M)) : List M := l.filterMap fun x => if x.1 = i then some x.2 else none

/-- The task may take the next record of any source. -/
def nextOf (log : Nat → List M) (l : List (Nat × M)) (x : Nat × M) : Prop :=
  (log x.1)[(fromSource x.1 l).length]? = some x.2

theorem valid_sources {l : List (Nat × M)} (h : Valid (nextOf log) l) (i : Nat) :
    fromSource i l = (log i).take (fromSource i l).length := by
  induction h with
  | nil => rfl
  | @snoc l x _ hx ih =>
    have hsnoc : fromSource i (l ++ [x]) = fromSource i l ++ if x.1 = i then [x.2] else [] := by
      unfold fromSource; rw [List.filterMap_append]; congr 1
      by_cases h : x.1 = i <;> simp [h]
    rw [hsnoc]
    by_cases h : x.1 = i
    · subst h
      have hx : (log x.1)[(fromSource x.1 l).length]? = some x.2 := hx
      obtain ⟨hlt, hget⟩ := List.getElem?_eq_some_iff.mp hx
      rw [ite_eq_left rfl, List.length_append, List.length_singleton, List.take_succ_eq_append_getElem hlt,
        ← ih, hget]
    · rw [ite_eq_right h, List.append_nil]; exact ih

/-- **Exactly once with several sources.** There is one order of the records, and the committed output is that of
processing them in this order. From each source it has the first records up to the committed offset, each one
once and in their order. -/
theorem exactly_once_sources (h : Reachable p (nextOf log) s) (hf : ∀ t c, p.flush t c = []) :
    s.output = outputs p [] s.seq ∧
      ∀ i, fromSource i s.seq = (log i).take (fromSource i s.seq).length :=
  ⟨(exactly_once h hf).1, valid_sources h.valid.1⟩

/-- **No source has to wait.** The task can always go on with any source that has more records. -/
theorem any_source_can_go_on (h : Reachable p (nextOf log) s) {i : Nat}
    (hi : (fromSource i s.seq).length < (log i).length) :
    ∃ s', Steps p (nextOf log) s s' ∧ (fromSource i s'.seq).length = (fromSource i s.seq).length + 1 := by
  obtain ⟨s', hs, he⟩ := way_forward h (m := (i, (log i)[(fromSource i s.seq).length]))
    (List.getElem?_eq_getElem hi)
  refine ⟨s', hs, ?_⟩
  rw [he]; unfold fromSource; rw [List.filterMap_append, List.length_append]; simp
end

end KStreams.Events
