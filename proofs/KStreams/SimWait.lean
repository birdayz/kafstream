namespace KStreams.SimWait

-- The waiters are in registration order. A wakeup may need several batches of wakers.
def wake (live : Nat → Bool) : List (List Nat) → List Nat
  | [] => []
  | batch :: rest => batch.filter live ++ wake live rest

theorem wake_in_order (live : Nat → Bool) (batches : List (List Nat)) :
    wake live batches = batches.flatten.filter live := by
  induction batches with
  | nil => rfl
  | cons batch rest ih => simp [wake, ih]

-- A waiter listens at one generation, checks the state, then polls the notification.
-- Each state change advances the generation. If the condition becomes true and stays true,
-- either the check sees it or the notification has changed since we began listening.
theorem no_missed_change (listen check change poll : Nat)
    (first : listen ≤ check) (ready : change ≤ poll) :
    change ≤ check ∨ listen < poll := by
  omega

-- One return removes only its call ID. Process death separately clears waits by client.
def returned (waiting : List Nat) (call : Nat) := waiting.filter (· != call)

theorem return_preserves_other_waits (waiting : List Nat) (call other : Nat) :
    call ∉ returned waiting call ∧
    (other ≠ call → (other ∈ returned waiting call ↔ other ∈ waiting)) := by
  simp [returned]
  grind

end KStreams.SimWait
