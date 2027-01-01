/-! Completion of one round of offset requests to several leaders. -/
namespace KStreams.OffsetLookup

inductive Round where
  | waiting (repliesLeft : Nat)
  | complete
  | failed

inductive Reply where
  | nonterminal
  | terminal

def receive : Round → Reply → Round
  | .waiting _, .terminal => .failed
  | .waiting (.succ (.succ n)), .nonterminal => .waiting (.succ n)
  | .waiting _, .nonterminal => .complete
  | .complete, _ => .complete
  | .failed, _ => .failed

theorem terminal_does_not_wait (otherLeaders : Nat) :
    receive (.waiting (otherLeaders + 1)) .terminal = .failed := rfl

-- A reset is not an all-or-nothing lookup. A leader can report both kinds of result.
inductive Position where
  | waiting (strategy : Nat)
  | ready (offset : Nat)

def reset (p : Position) (asked : Nat) (answer : Option Nat) : Position :=
  match p, answer with
  | .waiting wanted, some offset => if wanted = asked then .ready offset else p
  | _, _ => p

def resetPair (left right : Position) (a b : Nat) (x y : Option Nat) : Position × Position :=
  (reset left a x, reset right b y)

theorem other_reset_does_not_block (other : Position) (a b offset : Nat) (y : Option Nat) :
    (resetPair (.waiting a) other a b (some offset) y).1 = .ready offset := by
  change (if a = a then Position.ready offset else Position.waiting a) = .ready offset
  exact ite_eq_left rfl

theorem seek_wins (offset asked : Nat) (answer : Option Nat) :
    reset (.ready offset) asked answer = .ready offset := by
  cases answer <;> rfl

-- Learning the first leader is not a failed request.
def retryAt (now backoff : Nat) (leaderFound : Bool) : Nat :=
  if leaderFound then now else now + backoff

theorem first_attempt_needs_no_backoff (now backoff : Nat) :
    retryAt now backoff true = now := rfl

theorem missing_leader_backs_off (now backoff : Nat) :
    retryAt now backoff false = now + backoff := rfl

/-- Each batched result names a group and an offset. Never use another group's result. -/
def selectOffset (wanted : Nat) (answers : List (Nat × Nat)) : Option Nat :=
  if (answers.map Prod.fst).Nodup then
    (answers.find? (fun p => p.1 == wanted)).map Prod.snd
  else none

theorem other_groups_cannot_supply_offsets (wanted offset : Nat) (answers : List (Nat × Nat))
    (h : selectOffset wanted answers = some offset) : (wanted, offset) ∈ answers := by
  unfold selectOffset at h
  split at h
  · cases e : answers.find? (fun p => p.1 == wanted) with
    | none => simp [e] at h
    | some p =>
      have hit := List.find?_some e
      have name : p.1 = wanted := eq_of_beq hit
      have value : p.2 = offset := by simpa [e] using h
      rw [← name, ← value]
      exact List.mem_of_find?_eq_some e
  · contradiction

theorem duplicate_groups_are_ambiguous (wanted : Nat) (answers : List (Nat × Nat))
    (h : ¬ (answers.map Prod.fst).Nodup) : selectOffset wanted answers = none := by
  simp [selectOffset, h]

/-- In v1 only unknown topics and topic denials stay local to the partition. -/
inductive OffsetError where
  | ok | unknownTopic | denied | group (code : Nat)

def firstGroupError : List OffsetError → Option Nat
  | [] => none
  | .group code :: _ => some code
  | _ :: rest => firstGroupError rest

theorem v1_preserves_group_error (before after : List OffsetError) (code : Nat)
    (h : firstGroupError before = none) :
    firstGroupError (before ++ .group code :: after) = some code := by
  induction before with
  | nil => rfl
  | cons e rest ih => cases e <;> simp_all [firstGroupError]

-- K-24. Broker replies, not a local disconnect. Count one failed send, not one per partition.
inductive OffsetOperation where
  | fetch | commit

inductive RetryCause where
  | wrongCoordinator | timedOut | loading

def rediscover : OffsetOperation → RetryCause → Bool
  | _, .wrongCoordinator => true
  | .commit, .timedOut => true
  | _, _ => false

theorem timeout_depends_on_request :
    rediscover .fetch .timedOut = false ∧ rediscover .commit .timedOut = true := ⟨rfl, rfl⟩

def attemptsAfter (n : Nat) (errors : List (Option RetryCause)) : Nat :=
  if errors.any Option.isSome then n + 1 else n

theorem one_attempt_per_reply (n : Nat) (before after : List (Option RetryCause)) (e : RetryCause) :
    attemptsAfter n (before ++ some e :: after) = n + 1 := by
  simp [attemptsAfter]

-- K-24. Partition sets in canonical order. A duplicate subscribes to an attempt, not its retry.
inductive FetchOutcome where
  | terminal (answer : Option Nat)
  | retry

inductive Delivery where
  | answer (value : Option Nat)
  | retry
  | deadline
  | separate

def deliver (keys other : List Nat) (outcome : FetchOutcome) : Delivery × Delivery :=
  let first := match outcome with
    | .terminal value => Delivery.answer value
    | .retry => Delivery.retry
  (first, if keys = other then match outcome with
    | .terminal value => Delivery.answer value
    | .retry => Delivery.deadline
  else Delivery.separate)

theorem shared_only_for_same_set (keys other : List Nat) (value : Option Nat) :
    (deliver keys other (.terminal value)).2 = .answer value ↔ keys = other := by
  by_cases h : keys = other <;> simp [deliver, h]

theorem retry_keeps_one_owner (keys : List Nat) :
    deliver keys keys .retry = (.retry, .deadline) := by simp [deliver]

-- KIP-848: submitting an async commit replaces the previous future. Only its
-- readiness matters. The synchronous operation may already have a result.
inductive CommitResult where
  | success
  | failure
  | timeout

def syncResult (lastAsync sync : Option CommitResult) (expired : Bool) : Option CommitResult :=
  match lastAsync, sync with
  | some _, some answer => some answer
  | _, _ => if expired then some .timeout else none

theorem sync_waits_for_async (answer : Option CommitResult) :
    syncResult none answer false = none := rfl

theorem async_error_is_separate (answer : CommitResult) (expired : Bool) :
    syncResult (some .failure) (some answer) expired = some answer := rfl

theorem one_commit_deadline (answer : Option CommitResult) :
    syncResult none answer true = some .timeout ∧
    syncResult answer none true = some .timeout := by
  cases answer <;> exact ⟨rfl, rfl⟩

end KStreams.OffsetLookup
