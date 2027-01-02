/-!
# Waiting on a stream–table join miss (J-14 to J-16)

Project one join onto one key in processing order. An arrival carries the result of its
lookup (J-3). A supply is a non-deleting table change that reaches this join (J-2, A-21).
`A` includes the timestamp and headers. Model the queue by its ready prefix and a suffix
starting at the first blank.
The reference keeps every input forever. List positions distinguish identical records.
-/
namespace KStreams.WaitOnMiss

variable {A B : Type}

inductive Op (A B : Type) where
  | arrive (record : A) (value : Option B)
  | supply (value : B)
  | send

abbrev Reference (A B : Type) := List (A × Option B)

def reference (r : Reference A B) : Op A B → Reference A B
  | .arrive a b => r ++ [(a, b)]
  | .supply b => r.map fun (a, v) => (a, v.or (some b))
  | .send => r

structure State (A B : Type) where
  waiting : List (A × Option B)
  ready : List (A × B)
  sent : List (A × B)

def step (s : State A B) : Op A B → State A B
  | .arrive a none => { s with waiting := s.waiting ++ [(a, none)] }
  | .arrive a (some b) => match s.waiting with
    | [] => { s with ready := s.ready ++ [(a, b)] }
    | _ => { s with waiting := s.waiting ++ [(a, some b)] }
  | .supply b => { s with waiting := [], ready := s.ready ++ s.waiting.map fun (a,v) => (a, v.getD b) }
  | .send => match s.ready with
    | [] => s
    | p :: ps => { s with sent := s.sent ++ [p], ready := ps }

def view (s : State A B) : Reference A B :=
  (s.sent ++ s.ready).map (fun p => (p.1, some p.2)) ++ s.waiting

theorem one (s : State A B) (op : Op A B) : view (step s op) = reference (view s) op := by
  cases op with
  | arrive a v => cases v <;> cases h : s.waiting <;> simp [step, h, view, reference]
  | supply b =>
    have fill (v : Option B) : some (v.getD b) = v.or (some b) := by cases v <;> rfl
    simp only [step, view, reference, List.map_append, List.map_map, Function.comp_def, fill]
    simp
  | send => cases h : s.ready <;> simp [step, h, view, reference]

/-- The output, the unsent prefix and the rest of the queue agree with the first update after
any missing value. A supplied value never changes, even among blanks. -/
theorem first_match (s : State A B) (ops : List (Op A B)) :
    view (ops.foldl step s) = ops.foldl reference (view s) := by
  induction ops generalizing s with
  | nil => rfl
  | cons op ops ih => simp only [List.foldl_cons, ih, one]

def turns : List (Op A B) → Nat
  | [] => 0
  | .send :: ops => turns ops + 1
  | _ :: ops => turns ops

def due (s : State A B) (n : Nat) := s.sent ++ s.ready.take n

theorem more (s : State A B) (rs : List (A × B)) (n : Nat) :
    due s n <+: due { s with ready := s.ready ++ rs } n := by
  simp only [due, List.take_append, ← List.append_assoc]
  exact List.prefix_append _ _

/-- Incoming records cannot delay the ready prefix beyond its own number of successful sends. -/
theorem release_prefix (s : State A B) (ops : List (Op A B)) :
    due s (turns ops) <+: (ops.foldl step s).sent := by
  induction ops generalizing s with
  | nil => simp [due, turns]
  | cons op ops ih =>
    refine List.IsPrefix.trans ?_ (ih (step s op))
    cases op with
    | arrive a v =>
      cases v with
      | none => exact List.prefix_refl _
      | some b =>
        cases e : s.waiting with
        | nil => simpa only [step, e, turns] using more s [(a,b)] (turns ops)
        | cons h t => simp [turns, step, e, due]
    | supply b => exact more s _ (turns ops)
    | send => cases e : s.ready <;> simp [due, turns, step, e]

/-! ## Fair release

Fix a turn number. Project the sorted ready index onto keys at or below it. Starting with the
first release after enrollment, each turn takes a nonempty prefix, possibly of different sizes.
The new turn number is strictly higher, so neither requeued keys nor later arrivals can join
that prefix. The suffix may be in any order: its keys all have newer turn numbers.
-/

abbrev Ticket := Nat × Nat

def older (cut : Nat) (q : List Ticket) := q.filter (fun t => decide (t.1 ≤ cut))

theorem progress (cut now : Nat) (h : cut ≤ now) (head : Ticket) (served rest : List Ticket)
    (first : head.1 ≤ cut) (newKeys : List Nat) :
    (older cut (rest ++ newKeys.map (now + 1, ·))).length <
      (older cut (head :: (served ++ rest))).length := by
  have fresh : older cut (newKeys.map (now + 1, ·)) = [] := by
    have later : ¬now + 1 ≤ cut := by omega
    induction newKeys with
    | nil => rfl
    | cons k ks ih => simp [older, later] at ih ⊢; exact ih
  unfold older at fresh ⊢
  simp [List.filter_append, fresh, first]
  omega

/-- Any number of later arrivals or returns per round. After at most as many turns as there were
keys in the closed prefix, each of them has received service. -/
theorem no_starvation (cut : Nat) (queues : Nat → List Ticket)
    (turn : ∀ i, older cut (queues i) ≠ [] →
      ∃ head served rest, ∃ newKeys : List Nat, queues i = head :: (served ++ rest) ∧ head.1 ≤ cut ∧
        queues (i+1) = rest ++ newKeys.map (cut + i + 1, ·))
    (stays : ∀ i, older cut (queues i) = [] → older cut (queues (i+1)) = []) (n : Nat) :
    (older cut (queues n)).length ≤ (older cut (queues 0)).length - n := by
  induction n with
  | zero => simp
  | succ i ih =>
    by_cases empty : older cut (queues i) = []
    · simp [stays i empty]
    obtain ⟨head, served, rest, added, before, first, after⟩ := turn i empty
    have shorter : (older cut (queues (i+1))).length < (older cut (queues i)).length := by
      rw [after, before]
      exact progress cut (cut + i) (by omega) head served rest first added
    omega

/-! ## A checkpoint can cut a range in two

The operation list stands for the actual input positions and successful turns in a cut. It is ghost
state. Kafka decides a frozen cut, not the live one, which can already include more input (C-4).
-/

structure Cut (A B : Type) where
  state : State A B
  ops : List (Op A B)

def advance (c : Cut A B) (op : Op A B) : Cut A B := ⟨step c.state op, c.ops ++ [op]⟩

structure Task (A B : Type) where
  saved : Cut A B
  frozen : Option (Cut A B)
  live : Cut A B

def restore (c : Cut A B) : Task A B := ⟨c, none, c⟩

def base (t : Task A B) := t.frozen.getD t.saved

inductive Run (start : State A B) : Task A B → Prop where
  | init : Run start (restore ⟨start, []⟩)
  | work {t} (run : Run start t) (op) : Run start { t with live := advance t.live op }
  | freeze {t} (run : Run start t) (idle : t.frozen = none) : Run start { t with frozen := some t.live }
  | commit {t} (run : Run start t) (c) (fixed : t.frozen = some c) :
      Run start { t with saved := c, frozen := none }
  | takeover {t} (run : Run start t) : Run start (restore t.saved)

def Replay (start : State A B) (c : Cut A B) : Prop := c.state = c.ops.foldl step start

structure Good (start : State A B) (t : Task A B) : Prop where
  saved : Replay start t.saved
  fixed : Replay start (base t)
  live : Replay start t.live
  before : t.saved.ops <+: (base t).ops
  after : (base t).ops <+: t.live.ops

theorem invariant {start : State A B} {t} (run : Run start t) : Good start t := by
  induction run with
  | init => exact ⟨rfl, rfl, rfl, List.prefix_refl _, List.prefix_refl _⟩
  | work _ op ih =>
    refine ⟨ih.saved, ih.fixed, ?_, ih.before, ih.after.trans (List.prefix_append _ [op])⟩
    simp only [Replay, advance, List.foldl_append, List.foldl_cons, List.foldl_nil]
    rw [show _ = _ from ih.live]
  | freeze _ _ ih =>
    refine ⟨ih.saved, ih.live, ih.live, ?_, List.prefix_refl _⟩
    exact ih.before.trans ih.after
  | @commit t _ c fixed ih =>
    obtain ⟨_, frozen, live, _, after⟩ := ih
    have eq : base t = c := by simp [base, fixed]
    rw [eq] at frozen after
    exact ⟨frozen, frozen, live, List.prefix_refl _, after⟩
  | takeover _ ih => exact ⟨ih.saved, ih.saved, ih.saved, List.prefix_refl _, List.prefix_refl _⟩

theorem extends_output {start : State A B} {a b} (ha : Replay start a) (hb : Replay start b)
    (pre : a.ops <+: b.ops) : a.state.sent <+: b.state.sent := by
  obtain ⟨ops, eq⟩ := pre
  unfold Replay at ha hb
  rw [hb, ← eq, List.foldl_append, ← ha]
  exact (List.prefix_append _ _).trans (release_prefix a.state ops)

/-- The committed state and any candidate for the next commit agree with the reference. A commit
only extends the output, including after any number of takeovers. -/
theorem checkpoint {start : State A B} {t} (run : Run start t) :
    view t.saved.state = t.saved.ops.foldl reference (view start) ∧
    ∀ c, t.frozen = some c → view c.state = c.ops.foldl reference (view start) ∧
      t.saved.state.sent <+: c.state.sent ∧ c.state.sent <+: t.live.state.sent := by
  obtain ⟨saved, fixed, live, before, after⟩ := invariant run
  refine ⟨by rw [show _ = _ from saved, first_match], ?_⟩
  intro c hc
  have eq : base t = c := by simp [base, hc]
  rw [eq] at fixed before after
  exact ⟨by rw [show _ = _ from fixed, first_match],
    extends_output saved fixed before, extends_output fixed live after⟩

/-- The first update resolves a miss but cannot replace a lookup hit. No more stream input
is needed and a second update cannot produce another result for the record. -/
theorem only_misses_wait (a : A) (lookup : Option B) (first next : B) :
    let start : State A B := ⟨[], [], []⟩
    let s := step start (.arrive a lookup)
    let done := [.supply first, .send, .supply next, .send].foldl step s
    s.waiting = (if lookup.isNone then [(a, none)] else []) ∧
      done.sent = [(a, lookup.getD first)] ∧ done.ready = [] ∧ done.waiting = [] := by
  cases lookup <;> exact ⟨rfl, rfl, rfl, rfl⟩

/-- Two identical occurrences match 7. After one send, reading the current table would give 8. -/
theorem rereading_loses_match :
    let start : State Nat Nat := ⟨[], [], []⟩
    let ops : List (Op Nat Nat) := [.arrive 2 none, .arrive 2 none, .supply 7, .send, .supply 8]
    let s := ops.foldl step start
    (step s .send).sent = [(2, 7), (2, 7)] := by
  rfl

/-- Publish the output without committing the queue removal. The next owner's send repeats it. -/
theorem split_commit_duplicates :
    let start : State Nat Nat := ⟨[], [], []⟩
    let s := step (step start (.arrive 2 none)) (.supply 7)
    let published := step s .send
    let torn := { s with sent := published.sent }
    (step published .send).sent = [(2, 7)] ∧ (step torn .send).sent = [(2, 7), (2, 7)] := by
  exact ⟨rfl, rfl⟩

end KStreams.WaitOnMiss
