/-!
A producer that sends batches again (K-8 in `docs/spec`).

A producer writes batches 0, 1, 2, ... to a partition. Requests and answers get lost, arrive late, or arrive twice, and
the leader moves. So the producer sends the same batch again until it is acknowledged. The broker takes the batch that
comes next and nothing else. It recognizes the last 5, and confirms them again.
-/

namespace KStreams.Resend

/-- So many batches does a broker recognize when they come again. -/
def remembered : Nat := 5

structure Sys where
  /-- What is in the partition. -/
  log : List Nat
  /-- So many of them are on enough brokers. The others can get lost when the leader moves. -/
  safe : Nat
  /-- So many batches does the producer have. All of them may be on their way, any number of times. -/
  sent : Nat
  /-- So many are acknowledged. If the answer for a later one comes first, it counts once those before it are there. -/
  acked : Nat

def init : Sys := ⟨[], 0, 0, 0⟩

/-- `most` batches may be without an answer. -/
inductive Step (most : Nat) : Sys → Sys → Prop where
  | send {s} (h : s.sent < s.acked + most) : Step most s { s with sent := s.sent + 1 }
  /-- A batch arrives, for the first time or again, now or much later. -/
  | arrive {s} (k : Nat) (h : k < s.sent) :
      Step most s { s with log := if k = s.log.length then s.log ++ [k] else s.log }
  | replicate {s} (h : s.safe < s.log.length) : Step most s { s with safe := s.safe + 1 }
  /-- The new leader has everything that is safe, and maybe more. -/
  | move {s} (n : Nat) (h : s.safe ≤ n) : Step most s { s with log := s.log.take n }
  /-- The broker confirms a batch that is safe, if it recognizes it. -/
  | answer {s} (h : s.acked < s.sent) (hs : s.acked < s.safe) (hr : s.log.length ≤ s.acked + remembered) :
      Step most s { s with acked := s.acked + 1 }

inductive Reachable (most : Nat) : Sys → Prop where
  | init : Reachable most init
  | step {s s'} (h : Reachable most s) (hs : Step most s s') : Reachable most s'

structure Inv (most : Nat) (s : Sys) : Prop where
  order : s.log = List.range s.log.length
  known : s.log.length ≤ s.sent
  safe : s.safe ≤ s.log.length
  acked : s.acked ≤ s.safe
  most : s.sent ≤ s.acked + most

theorem inv_step {most : Nat} {s s' : Sys} (i : Inv most s) (h : Step most s s') : Inv most s' := by
  obtain ⟨o, k, sf, a, m⟩ := i
  cases h with
  | send h => exact ⟨o, Nat.le_succ_of_le k, sf, a, h⟩
  | arrive j h =>
    by_cases e : j = s.log.length
    · subst e
      refine ⟨?_, ?_, ?_, a, m⟩
      · simp only [ite_true, List.length_append, List.length_singleton, List.range_succ]; rw [← o]
      · simp only [ite_true, List.length_append, List.length_singleton]; exact h
      · simp only [ite_true, List.length_append, List.length_singleton]; exact Nat.le_succ_of_le sf
    · simp only [e, ite_false]; exact ⟨o, k, sf, a, m⟩
  | replicate h => exact ⟨o, k, h, Nat.le_succ_of_le a, m⟩
  | move n h =>
    refine ⟨?_, ?_, ?_, a, m⟩
    · show s.log.take n = List.range (s.log.take n).length
      rw [List.length_take]
      conv => lhs; rw [o]
      rw [List.take_range]
    · show (s.log.take n).length ≤ s.sent
      rw [List.length_take]; exact Nat.le_trans (Nat.min_le_right _ _) k
    · show s.safe ≤ (s.log.take n).length
      rw [List.length_take]; exact Nat.le_min.mpr ⟨h, sf⟩
  | answer h hs hr => exact ⟨o, k, sf, hs, by show s.sent ≤ s.acked + 1 + most; omega⟩

theorem inv {most : Nat} {s : Sys} (h : Reachable most s) : Inv most s := by
  induction h with
  | init => exact ⟨rfl, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.zero_le _⟩
  | step _ hs ih => exact inv_step ih hs

/-- **No batch is there twice, and none out of order**, whatever is sent again and whenever it arrives. -/
theorem in_order {most : Nat} {s : Sys} (h : Reachable most s) : s.log = List.range s.log.length := (inv h).order

/-- **When everything is acknowledged, exactly that is there.** Only then does the producer commit. -/
theorem complete {most : Nat} {s : Sys} (h : Reachable most s) (ha : s.acked = s.sent) : s.log = List.range s.sent := by
  have i := inv h
  have : s.log.length = s.sent := by have := i.known; have := i.safe; have := i.acked; omega
  rw [← this]; exact i.order

/-- **A copy that comes later changes nothing.** So none gets into the next transaction. -/
theorem late_copies_do_nothing {most : Nat} {s : Sys} (h : Reachable most s) (ha : s.acked = s.sent) (k : Nat)
    (hk : k < s.sent) : (if k = s.log.length then s.log ++ [k] else s.log) = s.log := by
  have : s.log.length = s.sent := by rw [complete h ha, List.length_range]
  rw [ite_eq_right (by omega)]

/-- **A broker always recognizes what is sent again.** So if it refuses the first one that is missing, something else is
wrong, and the producer may give up. -/
theorem recognized {s : Sys} (h : Reachable remembered s) (k : Nat) (hk : s.acked ≤ k) :
    s.log.length ≤ k + remembered := by
  have i := inv h; have := i.known; have := i.most; omega

/-- The first unacknowledged batch is sent alone. Once acknowledged, the usual window can open. -/
def maySend (most : Nat) (s : Sys) : Prop :=
  s.sent < s.acked + most ∧ (s.acked = 0 → s.sent = 0)

/-- Even a broker that takes any first sequence cannot start this producer's log with a gap. -/
theorem a_new_producer_cannot_start_with_a_gap {most : Nat} {s : Sys}
    (i : Inv most s) (single : s.acked = 0 → s.sent ≤ 1) (empty : s.log = [])
    (k : Nat) (sent : k < s.sent) : k = 0 := by
  have safe := i.safe
  have acked := i.acked
  simp [empty] at safe
  have first := single (by omega)
  omega

/-- The gate preserves the one-batch bound before the first acknowledgment. -/
theorem gate_keeps_one_before_the_first_ack {most : Nat} {s s' : Sys}
    (single : s.acked = 0 → s.sent ≤ 1) (h : Step most s s')
    (gate : s.sent < s'.sent → maySend most s) : s'.acked = 0 → s'.sent ≤ 1 := by
  cases h with
  | send _ =>
    intro zero
    have first := (gate (Nat.lt_succ_self _)).2 zero
    simp [first]
  | arrive k h => exact single
  | replicate h => exact single
  | move n h => exact single
  | answer h hs hr => simp

inductive Run (most : Nat) : Sys → Sys → Prop where
  | refl (s) : Run most s s
  | step {s s' s''} (hs : Step most s s') (h : Run most s' s'') : Run most s s''

/-- **There is always a way forward**: by sending again, everything gets acknowledged. -/
theorem way_forward {s : Sys} (h : Reachable remembered s) :
    ∃ s', Run remembered s s' ∧ s'.sent = s.sent ∧ s'.acked = s.sent := by
  generalize hn : 3 * (s.sent - s.acked) + (s.sent - s.log.length) + (s.sent - s.safe) = n
  induction n using Nat.strongRecOn generalizing s with
  | _ n ih =>
    have i := inv h
    have hk := i.known; have hs := i.safe; have ha := i.acked; have hm := i.most
    by_cases done : s.acked = s.sent
    · exact ⟨s, .refl s, rfl, done⟩
    · by_cases c : s.acked < s.safe
      · have st : Step remembered s _ := .answer (by omega) c (recognized h _ (Nat.le_refl _))
        obtain ⟨t, r, h1, h2⟩ := ih _ (by simp only; omega) (h.step st) rfl
        exact ⟨t, .step st r, h1, h2⟩
      · by_cases d : s.safe < s.log.length
        · have st : Step remembered s _ := .replicate d
          obtain ⟨t, r, h1, h2⟩ := ih _ (by simp only; omega) (h.step st) rfl
          exact ⟨t, .step st r, h1, h2⟩
        · have st : Step remembered s _ := .arrive s.log.length (by omega)
          obtain ⟨t, r, h1, h2⟩ := ih _
            (by simp only [ite_true, List.length_append, List.length_singleton]; omega) (h.step st) rfl
          exact ⟨t, .step st r, h1, h2⟩

/-- With six batches on their way, all can be there and all answers lost. Then the broker does not recognize the first
one any more, and refuses it forever. -/
theorem six_are_too_many :
    ∃ s, Reachable 6 s ∧ s.acked = 0 ∧ s.log.length = 6 ∧ ¬ s.log.length ≤ s.acked + remembered := by
  have go : ∀ n, n ≤ 6 → Reachable 6 ⟨List.range n, 0, n, 0⟩ := by
    intro n
    induction n with
    | zero => intro _; exact .init
    | succ n ih =>
      intro hn
      have h1 := (ih (by omega)).step (.send (by show n < 0 + 6; omega))
      have h2 := h1.step (.arrive n (by show n < n + 1; omega))
      simpa [List.range_succ] using h2
  exact ⟨_, go 6 (Nat.le_refl _), rfl, by simp, by simp [remembered]⟩

/-- The next sequence after a final refusal. An earlier attempt may already be in the log.
    Only if all attempts failed before appending can we give the numbers back. -/
def afterRefusal (first count uncertainAttempts : Nat) : Nat :=
  if uncertainAttempts = 0 then first else first + count

/-- If a later batch settles the gap, continue beyond the failed range. Otherwise a new epoch
    is necessary, or the producer must stop. No key in the range can identify new records. -/
theorem refused_retry_does_not_reuse_numbers (first count uncertainAttempts epoch : Nat)
    (retried : uncertainAttempts > 0) (next : Option (Nat × Nat))
    (safe : next = none ∨ next = some (epoch + 1, 0) ∨
      ∃ n, next = some (epoch, n) ∧ afterRefusal first count uncertainAttempts ≤ n)
    (k : Nat) (old : first ≤ k ∧ k < first + count) : next ≠ some (epoch, k) := by
  simp [afterRefusal, Nat.ne_of_gt retried] at safe
  rintro rfl
  simp at safe
  omega

/-!
## Requests to the coordinators (K-16)

"Add these offsets" and "commit" have no sequence number. A copy that comes late looks like a request of the
transaction that is open now. All that a coordinator checks is the epoch.
-/

namespace Late

structure Sys where
  epoch : Nat
  /-- Number of the open transaction. The coordinator does not know it. -/
  txn : Nat
  /-- A request of this transaction got no answer. -/
  lost : Bool
  /-- Requests that can still arrive: their epoch, and the transaction that they are meant for. -/
  copies : List (Nat × Nat)

def init : Sys := ⟨0, 0, false, []⟩

/-- When the producer takes a new epoch. -/
inductive Renew where
  | never
  /-- After a transaction with a request that got lost. -/
  | afterLoss
  /-- After each transaction, as in Kafka 4 (KIP-890). There, batches add their partition to the transaction, so they are
  requests of this kind as well. -/
  | always

def Renew.next (r : Renew) (lost : Bool) (epoch : Nat) : Nat :=
  match r with
  | never => epoch
  | afterLoss => if lost then epoch + 1 else epoch
  | always => epoch + 1

inductive Step (renew : Renew) : Sys → Sys → Prop where
  | noAnswer {s} : Step renew s { s with lost := true, copies := (s.epoch, s.txn) :: s.copies }
  | finish {s} : Step renew s { s with
      txn := s.txn + 1, lost := false, epoch := renew.next s.lost s.epoch }
  | takeover {s} : Step renew s { s with txn := s.txn + 1, lost := false, epoch := s.epoch + 1 }

inductive Reachable (renew : Renew) : Sys → Prop where
  | init : Reachable renew init
  | step {s s'} (h : Reachable renew s) (hs : Step renew s s') : Reachable renew s'

/-- **A copy that a coordinator accepts belongs to the transaction that is open.** So no old one ends the next
transaction, or brings old offsets into it. -/
theorem accepted_is_right {renew : Renew} (hr : renew ≠ .never) {s : Sys} (h : Reachable renew s) (e t : Nat)
    (hc : (e, t) ∈ s.copies) (he : e = s.epoch) : t = s.txn := by
  suffices i : (∀ e t, (e, t) ∈ s.copies → e ≤ s.epoch ∧ (e = s.epoch → t = s.txn ∧ s.lost = true)) from
    ((i e t hc).2 he).1
  clear hc he e t
  induction h with
  | init => intro e t h; cases h
  | @step s _ _ hs ih =>
    cases hs with
    | noAnswer =>
      intro e t h
      rcases List.mem_cons.mp h with h | h
      · cases h; exact ⟨Nat.le_refl _, fun _ => ⟨rfl, rfl⟩⟩
      · exact ⟨(ih e t h).1, fun x => ⟨((ih e t h).2 x).1, rfl⟩⟩
    | finish =>
      intro e t h
      have := ih e t h
      have up : e ≤ s.epoch + 1 ∧ (e = s.epoch + 1 → t = s.txn + 1 ∧ false = true) :=
        ⟨Nat.le_succ_of_le this.1, fun x => by have := this.1; omega⟩
      cases renew with
      | never => exact absurd rfl hr
      | always => exact up
      | afterLoss =>
        cases l : s.lost
        · simp only [Renew.next, Bool.false_eq_true, ite_false]
          exact ⟨this.1, fun x => by have := (this.2 x).2; rw [l] at this; cases this⟩
        · simp only [Renew.next, ite_true]; exact up
    | takeover =>
      intro e t h
      have := (ih e t h).1
      exact ⟨Nat.le_succ_of_le this, fun x => by simp only at x; omega⟩

/-- The coordinator has replied to EndTxn. Renewal may still fail. Only a live producer can send again. -/
def afterDecision (s : Sys) (commit renewed : Bool) : Bool × Option Sys :=
  let next := { s with txn := s.txn + 1, lost := false, epoch := Renew.afterLoss.next s.lost s.epoch }
  if s.lost && !renewed then (commit, none) else (commit, some next)

theorem failed_renewal_stops_the_next_transaction (s : Sys) (lost : s.lost = true) (commit : Bool) :
    afterDecision s commit false = (commit, none) ∧
      ∀ next, (afterDecision s commit true).2 = some next → Step .afterLoss s next := by
  simp [afterDecision, lost]
  simpa [lost] using (Step.finish (renew := .afterLoss) (s := s))

/-- With the same epoch, a copy of "commit" can end the next transaction. -/
theorem same_epoch_is_wrong : ∃ s, Reachable .never s ∧ ∃ t, (s.epoch, t) ∈ s.copies ∧ t ≠ s.txn :=
  ⟨_, (Reachable.init.step .noAnswer).step .finish, 0, by simp [init, Renew.next], by simp [init]⟩

end Late

-- K-28. Later authorizations apply only to new batches, not to an older retry.
structure LimitedBatch where
  sequence : Nat
  deadline : Nat

def mayWrite (sealed : Bool) (batch : LimitedBatch) (now writeLimit : Nat) : Prop :=
  sealed = false ∧ now < min batch.deadline writeLimit

theorem no_late_retry (batch : LimitedBatch) (now limit : Nat) (expired : batch.deadline ≤ now) :
    ¬ mayWrite false batch now limit := by
  intro h
  exact Nat.not_lt_of_ge expired (Nat.lt_of_lt_of_le h.2 (Nat.min_le_left _ _))

def trySeal (pending : List LimitedBatch) : Option Bool :=
  match pending with
  | [] => some true
  | _ :: _ => none

theorem seal_requires_acknowledgements (pending : List LimitedBatch) (ok : trySeal pending = some true) :
    pending = [] := by
  cases pending <;> first | rfl | contradiction

theorem sealed_cannot_write (batch : LimitedBatch) (now limit : Nat) :
    ¬ mayWrite true batch now limit := by
  intro h
  exact Bool.noConfusion h.1

end KStreams.Resend
