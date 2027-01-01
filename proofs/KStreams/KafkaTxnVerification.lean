namespace KafkaTxnVerification

structure Identity where
  producer : Nat
  epoch : Nat
  deriving DecidableEq

inductive Phase where
  | empty | open | ending | done
  deriving DecidableEq

structure Txn where
  identity : Identity
  phase : Phase
  enlisted : Bool
  deriving DecidableEq

-- All metadata and identity checks must pass before any partition is enlisted.
def addParts (txn : Txn) (valid : List Bool) (incoming : Identity) : Txn :=
  if valid.isEmpty || !valid.all id || incoming != txn.identity || txn.phase == .ending then
    txn
  else
    { txn with phase := .open, enlisted := true }

theorem invalid_request_keeps_enrollment (txn : Txn) (valid : List Bool)
    (incoming : Identity) (bad : valid.all id = false) :
    addParts txn valid incoming = txn := by
  simp [addParts, bad]

-- A fresh legacy offset request requires an open enrollment at this same epoch.
-- An implicit write may enroll before membership validation, but cannot stage
-- offsets until membership has passed.
def verifyGroup (txn : Txn) (incoming : Identity) (userPartitionValid implicit : Bool) : Bool :=
  userPartitionValid && incoming == txn.identity && txn.phase != .ending &&
    (implicit || (txn.phase == .open && txn.enlisted))

def canStage (txn : Txn) (incoming : Identity) (valid implicit membership : Bool) : Bool :=
  verifyGroup txn incoming valid implicit && membership

def enlistGroup (txn : Txn) (incoming : Identity) (valid implicit : Bool) : Txn :=
  if verifyGroup txn incoming valid implicit && implicit then
    { txn with phase := .open, enlisted := true }
  else
    txn

theorem accepted_stage_is_current (txn : Txn) (incoming : Identity) (valid implicit membership : Bool)
    (ok : canStage txn incoming valid implicit membership = true) :
    incoming = txn.identity ∧ membership = true := by
  simp [canStage, verifyGroup, Bool.and_eq_true] at ok
  exact ⟨ok.1.1.1.2, ok.2⟩

theorem invalid_stage_keeps_enrollment (txn : Txn) (incoming : Identity) (implicit : Bool) :
    enlistGroup txn incoming false implicit = txn := by
  simp [enlistGroup, verifyGroup]

theorem fresh_after_marker_cannot_stage (txn : Txn) (incoming : Identity)
    (valid membership : Bool) (completed : txn.phase = .done) :
    canStage txn incoming valid false membership = false := by
  simp [canStage, verifyGroup, completed]

-- Init and EndTxn remember an epoch independently: an Init replay retires EndTxn's outcome.
structure InitState where
  current : Nat
  previous : Option Nat
  phase : Phase
  endRetry : Bool
  deriving DecidableEq

inductive InitReply where
  | success (epoch : Nat) | concurrent | fenced
  deriving DecidableEq

def fence (v2 explicit : Bool) (s : InitState) : InitState :=
  ⟨s.current + 1, if v2 then some s.current else none, .ending, explicit⟩

def mark (s : InitState) : InitState := { s with phase := .done }

def init (expected : Option Nat) (s : InitState) : InitReply × InitState :=
  if s.phase == .ending then (.concurrent, s)
  else if expected.isNone || expected == some s.current then
    (.success (s.current + 1), ⟨s.current + 1, expected, .empty, false⟩)
  else if expected == s.previous then
    (.success s.current, { s with phase := .empty, endRetry := false })
  else (.fenced, s)

theorem init_reuses_completed_fence_epoch (s : InitState) (explicit : Bool) :
    (init (some s.current) (fence true explicit s)).1 = .concurrent ∧
    init (some s.current) (mark (fence true explicit s)) =
      (.success (s.current + 1), ⟨s.current + 1, some s.current, .empty, false⟩) := by
  simp [init, fence, mark]

theorem init_without_expected_bumps_again (s : InitState) (v2 explicit : Bool) :
    init none (mark (fence v2 explicit s)) =
      (.success (s.current + 2), ⟨s.current + 2, none, .empty, false⟩) := by
  simp [init, fence, mark, Nat.add_assoc]

theorem legacy_fence_cannot_be_retried_with_previous_epoch (s : InitState) :
    (init (some s.current) (mark (fence false false s))).1 = .fenced := by
  simp [init, fence, mark]

-- Verification precedes coordinator admission, so a failed attempt can constrain later appends.
structure Guard where
  epoch : Nat
  lowest : Nat
  v2 : Bool
  deriving DecidableEq

def observe (g : Guard) (epoch seq : Nat) : Guard :=
  if g.epoch < epoch then { g with epoch := epoch, lowest := seq }
  else if g.epoch == epoch then { g with lowest := min g.lowest seq }
  else g

def mayAppend (g : Guard) (cold : Bool) (seq : Nat) : Prop :=
  seq ≤ g.lowest ∧ (g.v2 = true → cold = true → seq = 0)

theorem guard_does_not_forget_a_lower_attempt (g : Guard) (seq append : Nat)
    (cold : Bool) (ok : mayAppend (observe g g.epoch seq) cold append) :
    append ≤ g.lowest ∧ append ≤ seq := by
  have h := ok.1
  simp [observe] at h
  exact ⟨Nat.le_trans h (Nat.min_le_left ..), Nat.le_trans h (Nat.min_le_right ..)⟩

theorem v2_guard_requires_zero_on_cold_partition (g : Guard) (epoch seq append : Nat)
    (v2 : g.v2 = true) (ok : mayAppend (observe g epoch seq) true append) : append = 0 := by
  apply ok.2 _ rfl
  dsimp [observe]
  split <;> (try split) <;> exact v2

-- A delayed batch from the old transaction may already have installed a guard.
-- The first batch in the new epoch starts at zero; an old copy cannot change that guard.
theorem new_epoch_clears_the_old_floor (g : Guard) (oldSeq : Nat) (cold : Bool) :
    let next := observe g (g.epoch + 1) 0
    mayAppend next cold 0 ∧ observe next g.epoch oldSeq = next := by
  simp [mayAppend, observe]

structure Rotation where
  current : Identity
  previous : Option Identity
  nextProducer : Nat
  deriving DecidableEq

def rotate (s : Rotation) (expected : Option Identity) : Rotation :=
  ⟨⟨s.nextProducer, 0⟩, expected, s.nextProducer + 1⟩

def recoverRotation (s : Rotation) (old : Identity) : Option Rotation :=
  if s.current.producer != old.producer && s.previous == some old then
    some { s with previous := none }
  else none

theorem old_identity_recovers_rotation_once (s : Rotation)
    (fresh : s.nextProducer ≠ s.current.producer) :
    let next := rotate s (some s.current)
    next.current.epoch = 0 ∧
      recoverRotation next s.current = some { next with previous := none } ∧
      recoverRotation { next with previous := none } s.current = none := by
  simp [rotate, recoverRotation, fresh]

-- One leader verification attempt. Only the final result can reach append.
inductive Attempt where
  | retry (afterMs : Nat) | reject | append
  deriving DecidableEq

def verifyProduce (txn : Txn) (incoming : Identity) (elapsed : Nat) : Attempt :=
  if incoming ≠ txn.identity then .reject
  else if txn.phase ≠ .ending then .append
  else if elapsed < 100 then .retry 20 else .reject

theorem retry_only_before_deadline (txn : Txn) (incoming : Identity) (elapsed delay : Nat) :
    verifyProduce txn incoming elapsed = .retry delay ↔
      incoming = txn.identity ∧ txn.phase = .ending ∧ elapsed < 100 ∧ delay = 20 := by
  unfold verifyProduce
  split <;> simp_all
  split <;> simp_all
  split <;> simp_all [eq_comm] <;> omega

end KafkaTxnVerification
