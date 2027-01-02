namespace KStreams.Protobuf

-- Wire is a relation: different byte sequences can denote the same logical value.
-- The codecs below are observed after projection from their generated Rust types.
abbrev Bytes := List UInt8
variable {V : Type} {wire : Bytes → V → Prop}

structure Codec (wire : Bytes → V → Prop) where
  write : V → Bytes
  read : Bytes → Option V
  emits : ∀ v, wire (write v) v
  accepts : ∀ b v, wire b v → read b = some v

theorem crossRead (writer reader : Codec wire) (v : V) :
    reader.read (writer.write v) = some v :=
  reader.accepts _ v (writer.emits v)

-- None is a tombstone. A failed decode is an outer None, never a delete.
structure Change (wire : Bytes → V → Prop) where
  key : Bytes
  value : Option V
  writer : Codec wire
  reader : Codec wire

def restore (c : Change wire) : Option (Option V) :=
  match c.value.map c.writer.write with
  | none => some none
  | some b => (c.reader.read b).map some

theorem restoreChange (c : Change wire) : restore c = some c.value := by
  unfold restore
  cases c.value <;> simp [crossRead]

abbrev Store (V : Type) := Bytes → Option V

def put (s : Store V) (key : Bytes) (v : Option V) : Store V :=
  fun k => if k = key then v else s k

def replay : List (Change wire) → Store V → Option (Store V)
  | [], s => some s
  | c :: cs, s => (restore c).bind fun v => replay cs (put s c.key v)

-- Any sequence of runtime choices, including switching at a checkpoint boundary.
theorem replayPreserves (cs : List (Change wire)) (s : Store V) :
    replay cs s = some (cs.foldl (fun acc c => put acc c.key c.value) s) := by
  induction cs generalizing s with
  | nil => rfl
  | cons c cs ih => simp [replay, restoreChange, ih]

-- A-8. Work on one present, already unframed record. View and V are different
-- types. observe describes the logical fields, not a required allocation.
structure Readers (View V : Type) where
  owned : Bytes → Option V
  eager : Bytes → Option View
  observe : View → V
  agrees : ∀ b, (eager b).map observe = owned b

variable {View Out : Type}

-- A callback can stop the pipeline. Its tag records the call even on rejection.
-- The final callback projects to an owned result. Outer none is a decode error;
-- some none is a filtered record, not a tombstone.
abbrev Gate (V : Type) := Nat × (V → Bool)
abbrev Run (Out : Type) := List Nat × Option (Option Out)

def call (tag : Nat) (r : Run Out) : Run Out := (tag :: r.1, r.2)

def pipeline (project : V → Out) (v : V) : List (Gate V) → Run Out
  | [] => ([], some (some (project v)))
  | (tag, keep) :: rest =>
    call tag (if keep v then pipeline project v rest else ([], some none))

def run (read : Bytes → Option V) (project : V → Out) (steps : List (Gate V))
    (b : Bytes) : Run Out :=
  match read b with
  | none => ([], none)
  | some v => pipeline project v steps

-- A queued continuation holds bytes and the remaining callbacks, never View.
-- retain is explicit so that losing or unframing the payload twice is testable.
def splitRun (read : Bytes → Option V) (retain : Bytes → Bytes) (project : V → Out)
    (later : List (Gate V)) (b : Bytes) (v : V) : List (Gate V) → Run Out
  | [] => run read project later (retain b)
  | (tag, keep) :: rest => call tag (if keep v then
      splitRun read retain project later b v rest else ([], some none))

def queued (r : Readers View V) (retain : Bytes → Bytes) (project : V → Out)
    (early later : List (Gate V)) (b : Bytes) : Run Out :=
  match r.eager b with
  | none => ([], none)
  | some view => splitRun (fun bytes => (r.eager bytes).map r.observe)
      retain project later b (r.observe view) early

theorem borrowedProjection (r : Readers View V) (project : V → Out)
    (steps : List (Gate V)) (b : Bytes) :
    run r.eager (project ∘ r.observe) (steps.map fun g => (g.1, g.2 ∘ r.observe)) b =
      run r.owned project steps b := by
  unfold run
  rw [← r.agrees b]
  cases r.eager b with
  | none => rfl
  | some view =>
    induction steps with
    | nil => rfl
    | cons gate rest ih =>
      obtain ⟨tag, keep⟩ := gate
      simp [pipeline] at ih ⊢
      rw [ih]

-- Equality includes the trace: no replay of the prefix, even when a gate stops.
theorem resumePreserves (r : Readers View V) (retain : Bytes → Bytes) (project : V → Out)
    (early later : List (Gate V)) (b : Bytes) (saved : retain b = b) :
    queued r retain project early later b = run r.owned project (early ++ later) b := by
  unfold queued run
  rw [← r.agrees b]
  cases h : r.eager b with
  | none => rfl
  | some view =>
    induction early with
    | nil => simp [splitRun, run, saved, h]
    | cons gate rest ih =>
      obtain ⟨tag, keep⟩ := gate
      simp [splitRun, pipeline] at ih ⊢
      rw [ih]

theorem badInput (r : Readers View V) (retain : Bytes → Bytes) (project : V → Out)
    (early later : List (Gate V)) (b : Bytes) (bad : r.owned b = none) :
    queued r retain project early later b = ([], none) := by
  rw [← r.agrees b] at bad
  cases h : r.eager b <;> simp [h, queued] at bad ⊢

-- A second strip changes even a valid payload, despite agreeing readers.
theorem lostPayload : ∃ (r : Readers Bytes Bytes) (b : Bytes),
    queued r List.tail id [] [] b ≠ run r.owned id [] b := by
  exact ⟨⟨some, some, id, fun _ => rfl⟩, [1], by decide⟩

end KStreams.Protobuf
