import KStreams.TaskTime

/-!
# Ticks (T-14)

Fix any one processor. The other processors and the input record may dirty a checkpoint too.
`history` is ghost state: times *between* checkpoints matter. `calls` records successful calls,
including those with no effect. The production cursor is just `now`. As in TaskTime, the commit step
models Kafka's decision, not when the owner hears of it. A failure before that decision is a takeover.
-/
namespace KStreams.Ticks

structure Log where
  now : Nat
  history : List (Nat × Nat)
  calls : List Nat
  effects : List Nat

def expected (d : Nat) (l : Log) : List Nat :=
  (l.history.filter fun (a,b) => a / d < b / d).map Prod.snd

def advance (d b : Nat) (effect : Bool) (l : Log) : Log :=
  let due := decide (l.now / d < b / d)
  ⟨b, (l.now, b) :: l.history, if due then b :: l.calls else l.calls,
   if due && effect then b :: l.effects else l.effects⟩

structure Task where
  saved : Log
  live : Log
  pending : Option (Log × Bool)
  dirty : Bool

def restore (l : Log) : Task := ⟨l, l, none, false⟩

def base (t : Task) := (t.pending.map Prod.fst).getD t.saved

inductive Step (d : Nat) : Task → Task → Prop
  | retry (t) : Step d t t -- failed call: the task goes back to its last checkpoint
  | takeover (t) : Step d t (restore t.saved)
  | move (t b effect other) : t.live.now ≤ b →
    Step d t { t with
      live := advance d b effect t.live
      dirty := t.dirty || other || (decide (t.live.now / d < b / d) && effect) }
  | start (t) : t.pending = none →
    Step d t { t with pending := some (t.live, t.dirty), dirty := false }
  | commit (t l regular) : t.pending = some (l, regular) →
    Step d t { t with saved := l, pending := none }

inductive Run (d : Nat) : Task → Prop
  | start : Run d (restore ⟨0, [], [], []⟩)
  | step {a b} : Run d a → Step d a b → Run d b

def Good (d : Nat) (t : Task) : Prop :=
  t.saved.calls = expected d t.saved ∧ t.live.calls = expected d t.live ∧
  (t.dirty = false → t.live.effects = (base t).effects) ∧
  ∀ l regular, t.pending = some (l, regular) →
    l.calls = expected d l ∧ (regular = false → l.effects = t.saved.effects)

theorem invariant {d t} (run : Run d t) : Good d t := by
  induction run with
  | start => exact ⟨rfl, rfl, fun _ => rfl, fun _ _ h => by cases h⟩
  | step _ s ih =>
    obtain ⟨hs, hl, clean, pending⟩ := ih
    cases s with
    | retry => exact ⟨hs, hl, clean, pending⟩
    | takeover => exact ⟨hs, hs, fun _ => rfl, fun _ _ h => by cases h⟩
    | move b effect other _ =>
      refine ⟨hs, ?_, ?_, pending⟩
      · unfold expected at *
        simp [advance, List.filter_cons, hl]
        split <;> rfl
      · intro h
        simp only [Bool.or_eq_false_iff] at h
        simp [advance, h.2, clean h.1.1, base]
    | start h =>
      refine ⟨hs, hl, fun _ => rfl, ?_⟩
      intro l r e
      cases e
      exact ⟨hl, fun eq => by simpa [base, h] using clean eq⟩
    | commit l regular h =>
      refine ⟨(pending l regular h).1, hl, ?_, fun _ _ e => by cases e⟩
      intro eq
      simpa [base, h] using clean eq

/-- One successful call at the new time per crossing in the committed history, in order (newest first). -/
theorem exactly_once {d t} (run : Run d t) : t.saved.calls = expected d t.saved :=
  (invariant run).1

/-- A time-only commit never loses an effect, even when further ticks ran while it was pending. -/
theorem time_only {d t l} (run : Run d t) (h : t.pending = some (l, false)) :
    l.effects = t.saved.effects := ((invariant run).2.2.2 l false h).2 rfl

/-! ## A round without input (T-16)

In addition to crossings, a processor can request a continuation. Take the ticks in topology order.
For a gate, `due` is what the step sees after the steps ahead of it have run.
-/

def round (steps : List Nat) (due unfinished : Nat → Bool) : List Nat :=
  steps.filter fun i => due i || unfinished i

/-- Even when time keeps advancing on every turn, nobody who asked for another call misses out.
A crossing that also continues a tick is one call, not two. -/
theorem one_call_each (steps : List Nat) (once : steps.Nodup) (due unfinished : Nat → Bool) :
    (round steps due unfinished).Sublist steps ∧ (round steps due unfinished).Nodup ∧
    ∀ i ∈ steps, i ∈ round steps due unfinished ↔ due i ∨ unfinished i := by
  have sub : (round steps due unfinished).Sublist steps := List.filter_sublist
  exact ⟨sub, once.sublist sub, fun i hi => by simp [round, hi]⟩

/-- A startup check has no previous counter. Once a turn has acknowledged its own writes,
only a new write or a continuation can schedule another turn, independent of time (T-17). -/
theorem wake_after_write (seen : Option Nat) (writes : Nat) (again : Bool) :
    (seen ≠ some (seen.getD 0 + writes) ∨ again) ↔
      seen = none ∨ 0 < writes ∨ again := by
  cases seen <;> simp [Nat.pos_iff_ne_zero]

/-- Checking restored work does not by itself clear retry mode. A change or finishing a
previously saved continuation does advance the checkpoint. -/
def progress (changed saved again : Bool) := changed || (saved && !again)

theorem startup_probe (steps : List Nat) (wake : Nat → Bool) (i : Nat) (inside : i ∈ steps)
    (watched : wake i) : i ∈ round steps wake (fun _ => false) ∧ progress false false false = false := by
  simp [round, inside, watched, progress]

/-- On a retry the first nonempty ready prefix is one record, regardless of the previous budget. -/
def portion (retry : Bool) (budget ready : Nat) := min ready (if retry then 1 else budget)

theorem retry_portion (budget ready : Nat) (work : ready > 0) :
    portion true budget ready = 1 ∧ ready - portion true budget ready < ready := by
  simp only [portion, ite_true]
  omega

/-- The full sweep of required ticks is indivisible. A failed sweep saves nothing.
Otherwise each productive wake probe commits alone after the sweep (T-17). -/
def retryCommits (sweep : Option Nat) (probes : List Nat) :=
  match sweep with
  | none => []
  | some cost => ((cost :: probes).filter (· > 0)).map (fun n => [n])

theorem separate_probes (sweep : Nat) (probes : List Nat) (limit : Nat)
    (fits : ∀ n ∈ sweep :: probes, n ≤ limit) :
    retryCommits none probes = [] ∧
    (retryCommits (some sweep) probes).flatten = (sweep :: probes).filter (· > 0) ∧
    ∀ tx ∈ retryCommits (some sweep) probes, tx.sum ≤ limit := by
  refine ⟨rfl, ?_, ?_⟩
  · simp only [retryCommits]
    generalize (sweep :: probes).filter (· > 0) = costs
    induction costs with
    | nil => rfl
    | cons n rest ih => simp [ih]
  · intro tx h
    obtain ⟨n, hn, rfl⟩ := List.mem_map.mp h
    simpa using fits n (List.mem_filter.mp hn).1

end KStreams.Ticks
