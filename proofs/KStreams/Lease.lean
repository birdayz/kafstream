/-!
# One owner at a time, without the help of the broker (L-4 to L-6)

With transactions, the broker refuses whatever an old owner of a task sends. Without them, some brokers do not. So the owners
of a task have to see to it themselves that nobody sends results after somebody else has begun to.

Each owner claims the right to commit, and only the last one that did has it. So whoever has just committed knows that nobody else
has claimed the task before that, and may send results for some time (`L`). Each commit also says whether somebody sends. The last one
of a clean stop says that nobody does any more. A new owner that finds this begins at once. Any other waits (`W`) after its claim.

Count a send at its effect in the log. `bounded_append` below covers a late answer, clock error, and the time from the last
client check through the network to that effect. In this interpretation `L` includes the maximum delay.
-/

namespace KStreams.Lease

structure Owner where
  /-- When it has claimed the task. -/
  since : Nat := 0
  /-- The last commit before that said that nobody sends. -/
  quiet : Bool := false
  began : Bool := false
  /-- It has stopped, and said so. -/
  gone : Bool := false
  /-- Until when it may send. -/
  lease : Nat := 0

structure World where
  now : Nat := 0
  /-- How many have claimed the task. The first one is owner 0. -/
  claims : Nat := 0
  /-- What the last commit says. -/
  quiet : Bool := true
  owner : Nat → Owner := fun _ => {}
  /-- Who has sent something, the newest first. -/
  sent : List Nat := []

inductive Event
  | tick
  | claim
  /-- The first commit of an owner. It says that somebody sends. -/
  | begin (o : Nat)
  /-- Any other commit, possibly of the same checkpoint. -/
  | renew (o : Nat)
  | send (o : Nat)
  /-- The last commit, when everything has arrived. Whoever has not begun yet must not do it, because the one before could still
  send. -/
  | stop (o : Nat)

def World.set (w : World) (o : Nat) (x : Owner) : World :=
  { w with owner := fun i => if i = o then x else w.owner i }

/-- Can commit. -/
def World.Last (w : World) (o : Nat) : Prop := o + 1 = w.claims

/-- May send something now. -/
def World.Able (w : World) (o : Nat) : Prop :=
  (w.owner o).began = true ∧ (w.owner o).gone = false ∧ w.now < (w.owner o).lease

instance (w : World) (o : Nat) : Decidable (w.Last o) := by unfold World.Last; infer_instance
instance (w : World) (o : Nat) : Decidable (w.Able o) := by unfold World.Able; infer_instance

/-- What is not allowed does nothing. `W` is 0 for the counterexample. -/
def step (L W : Nat) (w : World) : Event → World
  | .tick => { w with now := w.now + 1 }
  | .claim => { w.set w.claims { since := w.now, quiet := w.quiet } with claims := w.claims + 1 }
  | .begin o =>
    if w.Last o ∧ ((w.owner o).quiet = true ∨ (w.owner o).since + W ≤ w.now) then
      { w.set o { w.owner o with began := true, lease := w.now + L } with quiet := false }
    else w
  | .renew o => if w.Last o ∧ (w.owner o).began = true then w.set o { w.owner o with lease := w.now + L } else w
  | .send o => if w.Able o then { w with sent := o :: w.sent } else w
  | .stop o => if w.Last o ∧ (w.owner o).began = true then { w.set o { w.owner o with gone := true } with quiet := true } else w

def run (L W : Nat) (events : List Event) : World := events.foldl (step L W) {}

/-- It cannot send anything, and that stays so once there is a later one. -/
def World.Silent (w : World) (o : Nat) : Prop :=
  (w.owner o).began = false ∨ (w.owner o).gone = true ∨ (o + 1 < w.claims ∧ (w.owner o).lease ≤ w.now)

structure Good (L W : Nat) (w : World) : Prop where
  since : ∀ o, o < w.claims → (w.owner o).since ≤ w.now
  later : ∀ o, w.claims ≤ o → (w.owner o).began = false
  lease : ∀ o, (w.owner o).lease ≤ w.now + L
  /-- It got its last yes before the next one has claimed the task. -/
  before : ∀ x y, x < y → y < w.claims → (w.owner x).lease ≤ (w.owner y).since + L
  waited : ∀ o, (w.owner o).began = true → (w.owner o).quiet = true ∨ (w.owner o).since + W ≤ w.now
  note : w.quiet = true → ∀ o, w.Silent o
  told : ∀ x y, x < y → y < w.claims → (w.owner y).quiet = true → w.Silent x
  sent : ∀ o ∈ w.sent, (w.owner o).began = true
  blocks : w.sent.Pairwise (· ≥ ·)

/-- Once a later one has begun, the one before cannot send any more. -/
theorem over {L W : Nat} (hW : L ≤ W) {w : World} (g : Good L W w) {x y : Nat} (h : x < y) (hy : (w.owner y).began = true) :
    ¬w.Able x := by
  intro ⟨a, b, c⟩
  have here : y < w.claims := Classical.byContradiction fun n => by
    rw [g.later y (by omega)] at hy; cases hy
  rcases g.waited y hy with q | q
  · rcases g.told x y h here q with s | s | s
    · rw [s] at a; cases a
    · rw [s] at b; cases b
    · omega
  · have := g.before x y h here; omega

theorem Silent.later {w w' : World} {o : Nat} (h : w.Silent o) (same : w'.owner o = w.owner o) (now : w.now ≤ w'.now)
    (claims : w.claims ≤ w'.claims) : w'.Silent o := by
  unfold World.Silent at h ⊢
  rw [same]
  exact h.imp id fun h => h.imp id fun h => ⟨by omega, by omega⟩

theorem good_step {L W : Nat} (hW : L ≤ W) {w : World} (g : Good L W w) (e : Event) : Good L W (step L W w e) := by
  cases e with
  | tick =>
    exact ⟨fun o h => Nat.le_succ_of_le (g.since o h), g.later,
      fun o => by have := g.lease o; show (w.owner o).lease ≤ w.now + 1 + L; omega, g.before,
      fun o h => (g.waited o h).imp id Nat.le_succ_of_le,
      fun h o => Silent.later (g.note h o) rfl (Nat.le_succ _) (Nat.le_refl _),
      fun x y h hy q => Silent.later (g.told x y h hy q) rfl (Nat.le_succ _) (Nat.le_refl _), g.sent, g.blocks⟩
  | claim =>
    have old : ∀ o, o ≠ w.claims → (step L W w .claim).owner o = w.owner o := fun o h => ite_eq_right h
    have new : (step L W w .claim).owner w.claims = { since := w.now, quiet := w.quiet } := ite_eq_left rfl
    refine ⟨fun o h => ?_, fun o h => ?_, fun o => ?_, fun x y h hy => ?_, fun o h => ?_, fun h o => ?_, fun x y h hy q => ?_,
      fun o h => ?_, g.blocks⟩
    · by_cases e : o = w.claims
      · subst e; rw [new]; exact Nat.le_refl _
      · rw [old o e]; exact g.since o (by have h : o < w.claims + 1 := h; omega)
    · have h : w.claims + 1 ≤ o := h
      rw [old o (by omega)]; exact g.later o (by omega)
    · by_cases e : o = w.claims
      · subst e; rw [new]; exact Nat.zero_le _
      · rw [old o e]; exact g.lease o
    · have hy : y < w.claims + 1 := hy
      rw [old x (by omega)]
      by_cases e : y = w.claims
      · subst e; rw [new]; exact g.lease x
      · rw [old y e]; exact g.before x y h (by omega)
    · by_cases e : o = w.claims
      · subst e; rw [new] at h; cases h
      · rw [old o e] at h ⊢; exact g.waited o h
    · by_cases e : o = w.claims
      · subst e; exact .inl (by rw [new])
      · exact Silent.later (g.note h o) (old o e) (Nat.le_refl _) (Nat.le_succ _)
    · have hy : y < w.claims + 1 := hy
      refine Silent.later ?_ (old x (by omega)) (Nat.le_refl _) (Nat.le_succ _)
      by_cases e : y = w.claims
      · subst e; rw [new] at q; exact g.note q x
      · rw [old y e] at q; exact g.told x y h (by omega) q
    · have s := g.sent o h
      by_cases e : o = w.claims
      · subst e; rw [g.later _ (Nat.le_refl _)] at s; cases s
      · rw [old o e]; exact s
  | send o =>
    simp only [step]
    split
    · rename_i able
      refine ⟨g.since, g.later, g.lease, g.before, g.waited, g.note, g.told, fun x h => ?_, List.pairwise_cons.mpr ⟨fun x h => ?_, g.blocks⟩⟩
      · rcases List.mem_cons.mp h with rfl | h
        · exact able.1
        · exact g.sent x h
      · exact Nat.le_of_not_lt fun lt => over hW g lt (g.sent x h) able
    · exact g
  | begin o =>
    simp only [step]
    split
    · rename_i ok
      have last : o + 1 = w.claims := ok.1
      let new : Owner := { w.owner o with began := true, lease := w.now + L }
      have at' : ∀ i, (w.set o new).owner i = if i = o then new else w.owner i := fun _ => rfl
      refine ⟨fun i h => ?_, fun i h => ?_, fun i => ?_, fun x y h hy => ?_, fun i h => ?_, fun h => (by cases h),
        fun x y h hy q => ?_, fun i h => ?_, g.blocks⟩
      · show ((w.set o new).owner i).since ≤ w.now
        rw [at']; split
        · subst_vars; exact g.since _ h
        · exact g.since _ h
      · have h : w.claims ≤ i := h
        show ((w.set o new).owner i).began = false
        rw [at', ite_eq_right (by omega)]; exact g.later i h
      · show ((w.set o new).owner i).lease ≤ w.now + L
        rw [at']; split
        · exact Nat.le_refl _
        · exact g.lease i
      · have hy : y < w.claims := hy
        show ((w.set o new).owner x).lease ≤ ((w.set o new).owner y).since + L
        rw [at', at', ite_eq_right (by omega)]
        have b := g.before x y h hy
        split
        · subst_vars; exact b
        · exact b
      · show ((w.set o new).owner i).quiet = true ∨ ((w.set o new).owner i).since + W ≤ w.now
        have h : ((w.set o new).owner i).began = true := h
        rw [at'] at h ⊢; split at h
        · subst_vars; rw [ite_eq_left rfl]; exact ok.2
        · rename_i ne; rw [ite_eq_right ne]; exact g.waited i h
      · have hy : y < w.claims := hy
        have q : ((w.set o new).owner y).quiet = true := q
        refine Silent.later (g.told x y h hy ?_) (ite_eq_right (by omega)) (Nat.le_refl _) (Nat.le_refl _)
        rw [at'] at q
        split at q
        · subst_vars; exact q
        · exact q
      · show ((w.set o new).owner i).began = true
        rw [at']; split
        · rfl
        · exact g.sent i h
    · exact g
  | renew o =>
    simp only [step]
    split
    · rename_i ok
      have last : o + 1 = w.claims := ok.1
      let new : Owner := { w.owner o with lease := w.now + L }
      have at' : ∀ i, (w.set o new).owner i = if i = o then new else w.owner i := fun _ => rfl
      have same : ∀ i, ((w.set o new).owner i).since = (w.owner i).since ∧ ((w.set o new).owner i).quiet = (w.owner i).quiet ∧
          ((w.set o new).owner i).began = (w.owner i).began ∧ ((w.set o new).owner i).gone = (w.owner i).gone := by
        intro i; rw [at']; split
        · subst_vars; exact ⟨rfl, rfl, rfl, rfl⟩
        · exact ⟨rfl, rfl, rfl, rfl⟩
      refine ⟨fun i h => ?_, fun i h => ?_, fun i => ?_, fun x y h hy => ?_, fun i h => ?_, fun h i => ?_, fun x y h hy q => ?_,
        fun i h => ?_, g.blocks⟩
      · show ((w.set o new).owner i).since ≤ w.now
        rw [(same i).1]; exact g.since i h
      · show ((w.set o new).owner i).began = false
        rw [(same i).2.2.1]; exact g.later i h
      · show ((w.set o new).owner i).lease ≤ w.now + L
        rw [at']; split
        · exact Nat.le_refl _
        · exact g.lease i
      · have hy : y < w.claims := hy
        rw [(same y).1, at', ite_eq_right (by omega)]; exact g.before x y h hy
      · rw [(same i).2.2.1] at h
        rw [(same i).1, (same i).2.1]; exact g.waited i h
      · rcases g.note h o with s | s | s
        · rw [s] at ok; exact absurd ok.2 (by simp)
        · by_cases e : i = o
          · subst e; exact .inr (.inl (by show ((w.set i new).owner i).gone = true; rw [(same i).2.2.2]; exact s))
          · exact Silent.later (g.note h i) (ite_eq_right e) (Nat.le_refl _) (Nat.le_refl _)
        · omega
      · have hy : y < w.claims := hy
        have q : ((w.set o new).owner y).quiet = true := q
        rw [(same y).2.1] at q
        exact Silent.later (g.told x y h hy q) (ite_eq_right (by omega)) (Nat.le_refl _) (Nat.le_refl _)
      · show ((w.set o new).owner i).began = true
        rw [(same i).2.2.1]; exact g.sent i h
    · exact g
  | stop o =>
    simp only [step]
    split
    · rename_i ok
      have last : o + 1 = w.claims := ok.1
      let new : Owner := { w.owner o with gone := true }
      have at' : ∀ i, (w.set o new).owner i = if i = o then new else w.owner i := fun _ => rfl
      have same : ∀ i, ((w.set o new).owner i).since = (w.owner i).since ∧ ((w.set o new).owner i).quiet = (w.owner i).quiet ∧
          ((w.set o new).owner i).began = (w.owner i).began ∧ ((w.set o new).owner i).lease = (w.owner i).lease := by
        intro i; rw [at']; split
        · subst_vars; exact ⟨rfl, rfl, rfl, rfl⟩
        · exact ⟨rfl, rfl, rfl, rfl⟩
      refine ⟨fun i h => ?_, fun i h => ?_, fun i => ?_, fun x y h hy => ?_, fun i h => ?_, fun _ i => ?_, fun x y h hy q => ?_,
        fun i h => ?_, g.blocks⟩
      · show ((w.set o new).owner i).since ≤ w.now
        rw [(same i).1]; exact g.since i h
      · show ((w.set o new).owner i).began = false
        rw [(same i).2.2.1]; exact g.later i h
      · show ((w.set o new).owner i).lease ≤ w.now + L
        rw [(same i).2.2.2]; exact g.lease i
      · show ((w.set o new).owner x).lease ≤ ((w.set o new).owner y).since + L
        rw [(same y).1, (same x).2.2.2]; exact g.before x y h hy
      · have h : ((w.set o new).owner i).began = true := h
        show ((w.set o new).owner i).quiet = true ∨ ((w.set o new).owner i).since + W ≤ w.now
        rw [(same i).2.2.1] at h
        rw [(same i).1, (same i).2.1]; exact g.waited i h
      · show (w.set o new).Silent i
        by_cases e : i = o
        · exact .inr (.inl (by rw [at', ite_eq_left e]))
        · by_cases later : w.claims ≤ i
          · exact .inl (by rw [(same i).2.2.1]; exact g.later i later)
          · refine Silent.later ?_ (ite_eq_right e) (Nat.le_refl _) (Nat.le_refl _)
            rcases g.waited o ok.2 with q | q
            · exact g.told i o (by omega) (by omega) q
            · have := g.before i o (by omega) (by omega)
              exact .inr (.inr ⟨by omega, by omega⟩)
      · have hy : y < w.claims := hy
        have q : ((w.set o new).owner y).quiet = true := q
        rw [(same y).2.1] at q
        exact Silent.later (g.told x y h hy q) (ite_eq_right (by omega)) (Nat.le_refl _) (Nat.le_refl _)
      · show ((w.set o new).owner i).began = true
        rw [(same i).2.2.1]; exact g.sent i h
    · exact g

theorem good {L W : Nat} (hW : L ≤ W) (events : List Event) : Good L W (run L W events) := by
  suffices h : ∀ w, Good L W w → Good L W (events.foldl (step L W) w) from
    h {} ⟨fun _ h => absurd h (Nat.not_lt_zero _), fun _ _ => rfl, fun _ => Nat.zero_le _, fun _ _ _ h => absurd h (Nat.not_lt_zero _),
      fun _ h => (by cases h), fun _ _ => .inl rfl, fun _ _ _ h => absurd h (Nat.not_lt_zero _), fun _ h => (by cases h), .nil⟩
  induction events with
  | nil => exact fun _ g => g
  | cons e es ih => exact fun w g => ih _ (good_step hW g e)

/-- **At any moment, at most one owner may send something**, whoever hangs for how long. -/
theorem one_at_a_time {L W : Nat} (hW : L ≤ W) (events : List Event) (x y : Nat) (hx : (run L W events).Able x)
    (hy : (run L W events).Able y) : x = y := by
  have g := good hW events
  rcases Nat.lt_trichotomy x y with h | h | h
  · exact absurd hx (over hW g h hy.1)
  · exact h
  · exact absurd hy (over hW g h hx.1)

/-- **What is sent comes in blocks, one for each owner**, in the order in which they have claimed the task. Nothing of an old one
comes after something of a newer one. -/
theorem in_blocks {L W : Nat} (hW : L ≤ W) (events : List Event) : (run L W events).sent.Pairwise (· ≥ ·) :=
  (good hW events).blocks

/-- Nobody has to wait forever: the last one that has claimed the task can begin `W` later, whatever others have done. -/
theorem can_begin (L W : Nat) (w : World) (o : Nat) (last : w.Last o) (later : (w.owner o).since + W ≤ w.now) :
    ((step L W w (.begin o)).owner o).began = true := by
  simp only [step, last, later, or_true, and_self, ite_true]
  show (if o = o then _ else _ : Owner).began = true
  rw [ite_eq_left rfl]

/-- The model allows effects for up to 5200 real ms from a decision and waits at least 5700 real ms from a claim.
These are conservative even if the old clock is 5% slow and the new clock 5% fast. The interval from the request
until the last check includes any delay before the reply. The effect can be another 2000 ms later (V-A11). -/
theorem bounded_append {request decision reply check append : Nat}
    (asked : request ≤ decision) (answered : decision ≤ reply) (confirmed : reply ≤ check)
    (beforeDeadline : 95 * (check - request) < 100 * 3000) (delay : append ≤ check + 2000) :
    append < decision + 5200 := by omega

theorem bounded_wait {claim start : Nat} (waited : 100 * 6000 ≤ 105 * (start - claim)) :
    claim + 5700 ≤ start := by omega

/-- Even a copy admitted under an earlier commit cannot append after another owner begins. The last decision
can only be newer. A sealed producer has no further effects: flush and idempotence (V-A10). -/
theorem no_late_value (events : List Event) (x y request decision reply check : Nat)
    (w : World) (state : w = run 5200 5700 events) (older : x < y) (began : (w.owner y).began = true)
    (active : (w.owner x).began = true) (unsealed : (w.owner x).gone = false)
    (lease : decision + 5200 ≤ (w.owner x).lease) (asked : request ≤ decision)
    (answered : decision ≤ reply) (confirmed : reply ≤ check)
    (beforeDeadline : 95 * (check - request) < 100 * 3000) (delay : w.now ≤ check + 2000) : False := by
  have g : Good 5200 5700 w := state.symm ▸ good (by decide : 5200 ≤ 5700) events
  have limit := bounded_append asked answered confirmed beforeDeadline delay
  exact over (by decide) g older began ⟨active, unsealed, by omega⟩

/-- Why the wait is needed: another one claims the task, and the first one does not know yet. -/
theorem impatient_ones_overlap :
    (run 5 0 [.claim, .begin 0, .send 0, .claim, .begin 1, .send 1, .send 0]).sent = [0, 1, 0] := by
  decide

/-- Whoever stops before it has begun must not say that nobody sends. This is what a first version did: owner 1 claims the task and
stops at once, while owner 0 still sends. Here it has no effect. -/
theorem stopping_before_the_begin_says_nothing :
    (run 5 5 [.claim, .begin 0, .send 0, .claim, .stop 1, .claim, .begin 2, .send 2, .send 0]).sent = [0, 0] := by
  decide

end KStreams.Lease
