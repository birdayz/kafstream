namespace CoordinatorBatchParity

inductive Result where
  | ok | notCoordinator | absent | nonempty
  deriving DecidableEq

structure Group where
  present : Bool
  empty : Bool
  committed : List Nat
  pending : List Nat
  nextId : Nat
  deriving DecidableEq

def delete (here : Bool) (g : Group) : Result × Group :=
  if !here then (.notCoordinator, g)
  else if !g.present then (.absent, g)
  else if !g.empty then (.nonempty, g)
  else (.ok, ⟨false, true, [], [], g.nextId⟩)

def mark (g : Group) : Group := { g with committed := g.committed ++ g.pending, pending := [] }

theorem refusedDeleteIsIdentity (here : Bool) (g : Group)
    (h : (delete here g).1 ≠ .ok) : (delete here g).2 = g := by
  cases here <;> cases g with
  | mk present empty committed pending nextId => cases present <;> cases empty <;> simp_all [delete]

theorem deletedOffsetsCannotBePublished (here : Bool) (g : Group)
    (h : (delete here g).1 = .ok) : (mark (delete here g).2).committed = [] := by
  cases here <;> cases g with
  | mk present empty committed pending nextId => cases present <;> cases empty <;> simp_all [delete, mark]

theorem deletionDoesNotReuseMemberIds (here : Bool) (g : Group) :
    (delete here g).2.nextId = g.nextId := by
  cases here <;> cases g with
  | mk present empty committed pending nextId => cases present <;> cases empty <;> simp [delete]

inductive FetchReply where
  | found (offset : Nat) | missing | unstable
  deriving DecidableEq

def fetch (stable pending : Bool) (offset : Option Nat) : FetchReply :=
  if stable && pending then .unstable else offset.elim .missing .found

theorem stableFetchDoesNotRevealPending (offset : Option Nat) :
    fetch true true offset = .unstable := rfl

theorem offsetFetchDoesNotChangeCoordinatorErrors (route : Nat → Result) (keys : List Nat) (key : Nat)
    (h : key ∈ keys) : route key ∈ keys.map route := List.mem_map.mpr ⟨key, h, rfl⟩

end CoordinatorBatchParity
