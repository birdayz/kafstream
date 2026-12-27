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

/-- With `renew`, the producer takes a new epoch after a transaction with a request that got lost. -/
inductive Step (renew : Bool) : Sys → Sys → Prop where
  | noAnswer {s} : Step renew s { s with lost := true, copies := (s.epoch, s.txn) :: s.copies }
  | finish {s} : Step renew s { s with
      txn := s.txn + 1, lost := false, epoch := if s.lost && renew then s.epoch + 1 else s.epoch }
  | takeover {s} : Step renew s { s with txn := s.txn + 1, lost := false, epoch := s.epoch + 1 }

inductive Reachable (renew : Bool) : Sys → Prop where
  | init : Reachable renew init
  | step {s s'} (h : Reachable renew s) (hs : Step renew s s') : Reachable renew s'

/-- **A copy that a coordinator accepts belongs to the transaction that is open.** So no old one ends the next
transaction, or brings old offsets into it. -/
theorem accepted_is_right {s : Sys} (h : Reachable true s) (e t : Nat) (hc : (e, t) ∈ s.copies) (he : e = s.epoch) :
    t = s.txn := by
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
      cases l : s.lost
      · simp only [Bool.false_and, Bool.false_eq_true, ite_false]
        exact ⟨this.1, fun x => by have := (this.2 x).2; rw [l] at this; cases this⟩
      · simp only [Bool.true_and, ite_true]
        exact ⟨Nat.le_succ_of_le this.1, fun x => by have := this.1; omega⟩
    | takeover =>
      intro e t h
      have := (ih e t h).1
      exact ⟨Nat.le_succ_of_le this, fun x => by simp only at x; omega⟩

/-- With the same epoch, a copy of "commit" can end the next transaction. -/
theorem same_epoch_is_wrong : ∃ s, Reachable false s ∧ ∃ t, (s.epoch, t) ∈ s.copies ∧ t ≠ s.txn :=
  ⟨_, (Reachable.init.step .noAnswer).step .finish, 0, by simp [init], by simp [init]⟩

end Late

end KStreams.Resend
