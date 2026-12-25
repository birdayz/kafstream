import KStreams.Basic

/-!
# The checkpoint protocol

A model of `task.rs` and `state.rs`. One task has any number of owners that exist at the same time:
instances that died, that hang and may continue at any moment, and that just take over. Each step of an
owner is atomic, and between two steps anything can happen.

Assumed about the parts that are not ours:

* **Kafka** commits output, offset and checkpoint number of a transaction together or not at all, and only
  for the newest producer of a transactional ID.
* **SlateDB** lets only the newest writer make anything durable. Writes become durable in the order in
  which they were made. What was not durable is gone after a crash.
-/

namespace KStreams

variable {K V R O : Type}

/-- The database of a task. -/
structure Db (K V : Type) where
  /-- Number of the last checkpoint whose changes are in `base`. -/
  applied : Nat
  /-- Number of the last checkpoint that readers may look at. -/
  committed : Nat
  /-- The actual keys. -/
  base : Table K V
  /-- Redo records by checkpoint. -/
  redo : Nat → Option (Changes K V)

def Db.empty : Db K V := ⟨0, 0, fun _ => none, fun _ => none⟩

/-- Applies the redo records of the `n` checkpoints after `a`. Fails if one is missing. -/
def replay (redo : Nat → Option (Changes K V)) (a : Nat) (t : Table K V) : Nat → Option (Table K V)
  | 0 => some t
  | n + 1 => (replay redo a t n).bind fun t' => (redo (n + a + 1)).map t'.apply

/-- `TaskDb::recover`: brings the database to checkpoint `e`. -/
def Db.recover (db : Db K V) (e : Nat) : Option (Db K V) :=
  if db.applied ≤ e then
    (replay db.redo db.applied db.base (e - db.applied)).map fun t => ⟨e, e, t, fun _ => none⟩
  else none

/-- What `state::Reader` sees. -/
def Db.read (db : Db K V) : Option (Table K V) :=
  replay db.redo db.applied db.base (db.committed - db.applied)

inductive Status
  | started
  /-- The redo record is durable. -/
  | staged
  /-- Kafka has committed. -/
  | committed

/-- A checkpoint on its way. -/
structure Checkpoint (K V O : Type) where
  epoch : Nat
  /-- Offset of its first record. -/
  start : Nat
  /-- Number of its records. -/
  size : Nat
  changes : Changes K V
  output : List O
  /-- If this checkpoint also applies the changes to the actual keys: everything not applied yet. -/
  all : Option (Changes K V)
  status : Status

/-- An owner that processes records. -/
structure Running (K V O : Type) where
  /-- Offset where the last checkpoint ended, or the processing started. -/
  last : Nat
  /-- Records since then. -/
  count : Nat
  /-- Number of the last checkpoint that was started. -/
  epoch : Nat
  state : Table K V
  /-- Changed since the last checkpoint. -/
  dirty : Changes K V
  /-- Changed by earlier checkpoints, but not in the actual keys of the database. -/
  unapplied : Changes K V
  output : List O
  checkpoint : Option (Checkpoint K V O)

inductive Phase (K V O : Type)
  /-- Has opened the database. -/
  | opened
  /-- Has also taken over the producer. -/
  | hasProducer
  /-- Has also read checkpoint and offset from Kafka. -/
  | hasOffset (epoch offset : Nat)
  | running (r : Running K V O)

structure Owner (K V O : Type) where
  producer : Nat
  /-- The database as this owner sees it, with its writes that are not durable yet. -/
  view : Db K V
  phase : Phase K V O

/-- Everything about one task. -/
structure Sys (K V O : Type) where
  /-- Committed in Kafka: offset, number of the checkpoint, output. -/
  offset : Nat
  epoch : Nat
  output : List O
  /-- The newest producer. Only this one can commit. -/
  producer : Nat
  /-- Number of times the database was opened. Only the last writer can make anything durable. -/
  writer : Nat
  /-- The durable database. -/
  disk : Db K V
  /-- Owners by the number that they got when they opened the database. -/
  owners : Nat → Option (Owner K V O)
  /-- Records in each committed checkpoint, newest first. Only for the proof. -/
  history : List Nat

def Sys.initial : Sys K V O := ⟨0, 0, [], 0, 0, Db.empty, fun _ => none, []⟩

def update {α : Type} (f : Nat → α) (i : Nat) (x : α) : Nat → α := fun j => if j = i then x else f j

@[simp] theorem update_same {α : Type} (f : Nat → α) (i : Nat) (x : α) : update f i x i = x := by
  simp [update]

theorem update_other {α : Type} (f : Nat → α) {i j : Nat} (x : α) (h : j ≠ i) :
    update f i x j = f j := by simp [update, h]

def Db.stage (db : Db K V) (e : Nat) (c : Changes K V) : Db K V :=
  { db with committed := e - 1, redo := update db.redo e (some c) }

def Db.applyAll (db : Db K V) (e : Nat) (c : Changes K V) : Db K V :=
  ⟨e, e, db.base.apply c, fun _ => none⟩

section
variable (p : Processor K V R O) (input : Nat → R)

def Running.process (r : Running K V O) : Running K V O :=
  let s := p.step r.state (input (r.last + r.count))
  { r with
    count := r.count + 1
    state := r.state.apply s.1
    dirty := r.dirty.andThen s.1
    output := r.output ++ s.2 }

/-- `Task::start_checkpoint` -/
def Running.start (r : Running K V O) (applyAll : Bool) : Running K V O :=
  let unapplied := r.unapplied.andThen r.dirty
  { last := r.last + r.count
    count := 0
    epoch := r.epoch + 1
    state := r.state
    dirty := Changes.none
    unapplied := if applyAll then Changes.none else unapplied
    output := []
    checkpoint := some
      { epoch := r.epoch + 1
        start := r.last
        size := r.count
        changes := r.dirty
        output := r.output ++ p.flush r.state r.dirty
        all := if applyAll then some unapplied else none
        status := .started } }

def Checkpoint.finish (c : Checkpoint K V O) (db : Db K V) : Db K V :=
  match c.all with
  | some all => db.applyAll c.epoch all
  | none => db

/-- Everything that can happen. `available` is the number of records in the input so far. -/
inductive Step (available : Nat) : Sys K V O → Sys K V O → Prop
  /-- A new owner opens the database. -/
  | openDb (s : Sys K V O) :
    Step available s
      { s with
        writer := s.writer + 1
        owners := update s.owners (s.writer + 1) (some ⟨0, s.disk, .opened⟩) }
  | initProducer (s : Sys K V O) (i : Nat) (o : Owner K V O) :
    s.owners i = some o → o.phase = .opened →
    Step available s
      { s with
        producer := s.producer + 1
        owners := update s.owners i (some ⟨s.producer + 1, o.view, .hasProducer⟩) }
  | readOffset (s : Sys K V O) (i : Nat) (o : Owner K V O) :
    s.owners i = some o → o.phase = .hasProducer →
    Step available s
      { s with owners := update s.owners i (some { o with phase := .hasOffset s.epoch s.offset }) }
  /-- If this fails, the owner gives up, which is a `crash`. -/
  | recover (s : Sys K V O) (i : Nat) (o : Owner K V O) (epoch offset : Nat) (db : Db K V) :
    s.owners i = some o → o.phase = .hasOffset epoch offset → o.view.recover epoch = some db →
    Step available s
      { s with
        owners := update s.owners i (some
          ⟨o.producer, db, .running
            ⟨offset, 0, epoch, db.base, Changes.none, Changes.none, [], none⟩⟩) }
  /-- Also while a checkpoint is on its way. -/
  | process (s : Sys K V O) (i : Nat) (o : Owner K V O) (r : Running K V O) :
    s.owners i = some o → o.phase = .running r → r.last + r.count < available →
    Step available s
      { s with owners := update s.owners i (some { o with phase := .running (r.process p input) }) }
  | start (s : Sys K V O) (i : Nat) (o : Owner K V O) (r : Running K V O) (applyAll : Bool) :
    s.owners i = some o → o.phase = .running r → r.checkpoint = none →
    Step available s
      { s with owners := update s.owners i (some { o with phase := .running (r.start p applyAll) }) }
  /-- Writes the redo record and waits until it is durable. -/
  | stage (s : Sys K V O) (o : Owner K V O) (r : Running K V O) (c : Checkpoint K V O) :
    s.owners s.writer = some o → o.phase = .running r → r.checkpoint = some c →
    c.status = .started →
    Step available s
      { s with
        disk := o.view.stage c.epoch c.changes
        owners := update s.owners s.writer (some
          { o with
            view := o.view.stage c.epoch c.changes
            phase := .running { r with checkpoint := some { c with status := .staged } } }) }
  /-- The Kafka transaction. The owner may crash before it gets the answer. -/
  | commit (s : Sys K V O) (i : Nat) (o : Owner K V O) (r : Running K V O) (c : Checkpoint K V O) :
    s.owners i = some o → o.phase = .running r → r.checkpoint = some c → c.status = .staged →
    o.producer = s.producer →
    Step available s
      { s with
        offset := c.start + c.size
        epoch := c.epoch
        output := s.output ++ c.output
        history := c.size :: s.history
        owners := update s.owners i (some
          { o with phase := .running { r with checkpoint := some { c with status := .committed } } }) }
  /-- Applies the changes, if it is time for that. This is not durable yet. -/
  | finish (s : Sys K V O) (i : Nat) (o : Owner K V O) (r : Running K V O) (c : Checkpoint K V O) :
    s.owners i = some o → o.phase = .running r → r.checkpoint = some c → c.status = .committed →
    Step available s
      { s with
        owners := update s.owners i (some
          { o with view := c.finish o.view, phase := .running { r with checkpoint := none } }) }
  /-- Lets readers see the last checkpoint when there is nothing to do. -/
  | publish (s : Sys K V O) (i : Nat) (o : Owner K V O) (r : Running K V O) :
    s.owners i = some o → o.phase = .running r → r.checkpoint = none →
    Step available s
      { s with
        owners := update s.owners i (some { o with view := { o.view with committed := r.epoch } }) }
  /-- SlateDB may make writes durable at any time. -/
  | flush (s : Sys K V O) (o : Owner K V O) :
    s.owners s.writer = some o → Step available s { s with disk := o.view }
  /-- Also errors and clean ends. -/
  | crash (s : Sys K V O) (i : Nat) :
    Step available s { s with owners := update s.owners i none }

/-- Any number of steps, while more and more input becomes available. -/
inductive Reachable : Nat → Sys K V O → Prop
  | initial (n : Nat) : Reachable n Sys.initial
  | step {n n' : Nat} {s s' : Sys K V O} :
    Reachable n s → n ≤ n' → Step p input n' s s' → Reachable n' s'

/-! ## The invariant -/

/-- `redo` has the changes of the checkpoints `recent`, which came after `old`. -/
def Covers (redo : Nat → Option (Changes K V)) (old : List Nat) : List Nat → Prop
  | [] => True
  | d :: ds => Covers redo old ds ∧
    redo (ds.length + old.length + 1) = some (changesFrom p input (ds.sum + old.sum) d)

/-- The database has everything that is needed to get to the last committed checkpoint. -/
def Good (history : List Nat) (db : Db K V) : Prop :=
  ∃ recent old, history = recent ++ old ∧ db.applied = old.length ∧
    db.base = state p input old.sum ∧ Covers p input db.redo old recent

/-- What readers see is committed, and at most one checkpoint old. -/
def Marked (epoch : Nat) (db : Db K V) : Prop :=
  db.applied ≤ db.committed ∧ db.committed ≤ epoch ∧ epoch ≤ db.committed + 1

theorem covers_congr {redo redo' : Nat → Option (Changes K V)} {old recent : List Nat}
    (h : ∀ e, e ≤ recent.length + old.length → redo' e = redo e)
    (hc : Covers p input redo old recent) : Covers p input redo' old recent := by
  induction recent with
  | nil => trivial
  | cons d ds ih =>
    refine ⟨ih (fun e he => h e ?_) hc.1, ?_⟩
    · simp only [List.length_cons]; omega
    · rw [h _ (by simp only [List.length_cons]; omega)]; exact hc.2

theorem covers_replay {redo : Nat → Option (Changes K V)} {old recent : List Nat}
    (hc : Covers p input redo old recent) :
    replay redo old.length (state p input old.sum) recent.length =
      some (state p input (recent ++ old).sum) := by
  induction recent with
  | nil => rfl
  | cons d ds ih =>
    rw [List.length_cons, replay, ih hc.1, Option.bind_some, hc.2, Option.map_some,
      List.sum_append, ← state_add, List.cons_append, List.sum_cons, List.sum_append]
    congr 2; omega

theorem good_empty : Good p input [] (Db.empty : Db K V) :=
  ⟨[], [], rfl, rfl, rfl, trivial⟩

theorem good_applied {h : List Nat} {db : Db K V} (g : Good p input h db) :
    db.applied ≤ h.length := by
  obtain ⟨recent, old, rfl, ha, -, -⟩ := g
  simp [ha]

/-- A database at the last checkpoint, without redo records. -/
theorem good_clean (h : List Nat) {db : Db K V} (ha : db.applied = h.length)
    (hb : db.base = state p input h.sum) : Good p input h db :=
  ⟨[], h, rfl, ha, hb, trivial⟩

theorem good_recover {h : List Nat} {db : Db K V} (g : Good p input h db) :
    db.recover h.length = some ⟨h.length, h.length, state p input h.sum, fun _ => none⟩ := by
  obtain ⟨recent, old, rfl, ha, hb, hc⟩ := g
  have hle : db.applied ≤ (recent ++ old).length := by simp [ha]
  have hsub : (recent ++ old).length - db.applied = recent.length := by simp [ha]
  rw [Db.recover, ite_eq_left hle, hsub, ha, hb, covers_replay p input hc]
  rfl

/-- The redo record of the next checkpoint does not disturb the others. -/
theorem good_stage {h : List Nat} {db : Db K V} (g : Good p input h db) (c : Changes K V) :
    Good p input h (db.stage (h.length + 1) c) := by
  obtain ⟨recent, old, rfl, ha, hb, hc⟩ := g
  refine ⟨recent, old, rfl, ha, hb, covers_congr p input (fun e he => ?_) hc⟩
  exact update_other _ _ (by simp only [List.length_append]; omega)

/-- With the redo record of a checkpoint, the database stays good when that is committed. -/
theorem good_commit {h : List Nat} {db : Db K V} {d : Nat} (g : Good p input h db)
    (hr : db.redo (h.length + 1) = some (changesFrom p input h.sum d)) :
    Good p input (d :: h) db := by
  obtain ⟨recent, old, rfl, ha, hb, hc⟩ := g
  refine ⟨d :: recent, old, rfl, ha, hb, hc, ?_⟩
  simpa only [List.length_append, List.sum_append] using hr

theorem replay_prefix {redo : Nat → Option (Changes K V)} {old recent : List Nat}
    (hc : Covers p input redo old recent) (n : Nat) (hn : n ≤ recent.length) :
    ∃ newer kept, recent = newer ++ kept ∧ kept.length = n ∧
      replay redo old.length (state p input old.sum) n = some (state p input (kept ++ old).sum) := by
  induction recent with
  | nil =>
    have : n = 0 := by simpa using hn
    subst this; exact ⟨[], [], rfl, rfl, rfl⟩
  | cons d ds ih =>
    by_cases h : n ≤ ds.length
    · obtain ⟨newer, kept, h1, h2, h3⟩ := ih hc.1 h
      exact ⟨d :: newer, kept, by rw [h1]; rfl, h2, h3⟩
    · have : n = (d :: ds).length := by simp only [List.length_cons] at hn ⊢; omega
      subst this
      exact ⟨[], d :: ds, rfl, rfl, covers_replay p input hc⟩
end

end KStreams
