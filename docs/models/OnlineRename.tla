----------------------- MODULE OnlineRename -----------------------
EXTENDS Naturals, FiniteSets
CONSTANTS Workers, Plans, Guarded, MaxBegins
VARIABLES phase, catalog, everCompleted, everRolledBack, badRollback, applied,
          pc, op, plan, valid, stagedPhase, stagedCatalog, lock, begins
vars == <<phase, catalog, everCompleted, everRolledBack, badRollback, applied,
          pc, op, plan, valid, stagedPhase, stagedCatalog, lock, begins>>
Ops == {"apply", "start", "complete", "rollback", "cleanup"}
Init ==
 /\ phase = [p \in Plans |-> "none"]
 /\ catalog = [p \in Plans |-> "old"]
 /\ everCompleted = {} /\ everRolledBack = {} /\ badRollback = FALSE /\ applied = FALSE
 /\ pc = [w \in Workers |-> "idle"]
 /\ op = [w \in Workers |-> "none"]
 /\ plan = [w \in Workers |-> CHOOSE p \in Plans : TRUE]
 /\ valid = [w \in Workers |-> FALSE]
 /\ stagedPhase = [w \in Workers |-> "none"]
 /\ stagedCatalog = [w \in Workers |-> "old"]
 /\ lock = "free" /\ begins = 0
Reserved == {"active", "completed", "rolledback"}
Eligible(o, p) ==
 CASE o = "apply" -> \A q \in Plans : phase[q] \notin Reserved
   [] o = "start" -> phase[p] = "none" /\ \A q \in Plans : phase[q] \notin Reserved
   [] o = "complete" -> phase[p] = "active"
   [] o = "rollback" -> phase[p] = "active"
   [] o = "cleanup" -> phase[p] \in {"completed", "rolledback"}
TargetPhase(o) == CASE o = "start" -> "active" [] o = "complete" -> "completed"
 [] o = "rollback" -> "rolledback" [] o = "cleanup" -> "cleaned" [] OTHER -> "none"
TargetCatalog(o, p) == CASE o = "start" -> "view" [] o = "complete" -> "renamed_view"
 [] o = "rollback" -> "old"
 [] o = "cleanup" -> IF phase[p] = "completed" THEN "renamed" ELSE "old"
 [] OTHER -> "old"
Begin(w, o, p) ==
 /\ pc[w] = "idle" /\ begins < MaxBegins
 /\ pc' = [pc EXCEPT ![w] = "open"] /\ op' = [op EXCEPT ![w] = o]
 /\ plan' = [plan EXCEPT ![w] = p] /\ valid' = [valid EXCEPT ![w] = Eligible(o,p)]
 /\ begins' = begins + 1
 /\ UNCHANGED <<phase, catalog, everCompleted, everRolledBack, badRollback, applied, stagedPhase, stagedCatalog, lock>>
Acquire(w) ==
 /\ pc[w] = "open" /\ (~Guarded \/ lock = "free")
 /\ pc' = [pc EXCEPT ![w] = "locked"]
 /\ lock' = IF Guarded THEN w ELSE lock
 /\ valid' = [valid EXCEPT ![w] = IF Guarded THEN Eligible(op[w],plan[w]) ELSE @]
 /\ UNCHANGED <<phase, catalog, everCompleted, everRolledBack, badRollback, applied, op, plan, stagedPhase, stagedCatalog, begins>>
Stage(w) ==
 /\ pc[w] = "locked" /\ valid[w]
 /\ pc' = [pc EXCEPT ![w] = "staged"]
 /\ stagedPhase' = [stagedPhase EXCEPT ![w] = TargetPhase(op[w])]
 /\ stagedCatalog' = [stagedCatalog EXCEPT ![w] = TargetCatalog(op[w],plan[w])]
 /\ UNCHANGED <<phase, catalog, everCompleted, everRolledBack, badRollback, applied, op, plan, valid, lock, begins>>
Reject(w) ==
 /\ pc[w] = "locked" /\ ~valid[w]
 /\ pc' = [pc EXCEPT ![w] = "idle"] /\ lock' = IF Guarded THEN "free" ELSE lock
 /\ UNCHANGED <<phase, catalog, everCompleted, everRolledBack, badRollback, applied, op, plan, valid, stagedPhase, stagedCatalog, begins>>
Commit(w) ==
 /\ pc[w] = "staged"
 /\ phase' = IF op[w] = "apply" THEN phase ELSE [phase EXCEPT ![plan[w]] = stagedPhase[w]]
 /\ catalog' = IF op[w] = "apply" THEN catalog ELSE [catalog EXCEPT ![plan[w]] = stagedCatalog[w]]
 /\ applied' = (applied \/ op[w] = "apply")
 /\ everCompleted' = IF op[w] = "complete" THEN everCompleted \cup {plan[w]} ELSE everCompleted
 /\ everRolledBack' = IF op[w] = "rollback" THEN everRolledBack \cup {plan[w]} ELSE everRolledBack
 /\ badRollback' = (badRollback \/ (op[w] = "rollback" /\ plan[w] \in everCompleted))
 /\ pc' = [pc EXCEPT ![w] = "ack"] /\ lock' = IF Guarded THEN "free" ELSE lock
 /\ UNCHANGED <<op, plan, valid, stagedPhase, stagedCatalog, begins>>
Acknowledge(w) ==
 /\ pc[w] = "ack" /\ pc' = [pc EXCEPT ![w] = "idle"]
 /\ UNCHANGED <<phase, catalog, everCompleted, everRolledBack, badRollback, applied, op, plan, valid, stagedPhase, stagedCatalog, lock, begins>>
Disconnect(w) ==
 /\ pc[w] \in {"open", "locked", "staged"}
 /\ pc' = [pc EXCEPT ![w] = "retry"]
 /\ lock' = IF Guarded /\ lock = w THEN "free" ELSE lock
 /\ stagedPhase' = [stagedPhase EXCEPT ![w] = "none"]
 /\ stagedCatalog' = [stagedCatalog EXCEPT ![w] = "old"]
 /\ valid' = [valid EXCEPT ![w] = FALSE]
 /\ UNCHANGED <<phase, catalog, everCompleted, everRolledBack, badRollback, applied, op, plan, begins>>
LoseAck(w) ==
 /\ pc[w] = "ack" /\ pc' = [pc EXCEPT ![w] = "retry"]
 /\ UNCHANGED <<phase, catalog, everCompleted, everRolledBack, badRollback, applied, op, plan, valid, stagedPhase, stagedCatalog, lock, begins>>
AlreadyDone(w) == CASE op[w] = "apply" -> applied
 [] op[w] = "start" -> phase[plan[w]] # "none"
 [] op[w] = "complete" -> phase[plan[w]] \in {"completed", "cleaned"} /\ plan[w] \in everCompleted
 [] op[w] = "rollback" -> plan[w] \in everRolledBack
 [] op[w] = "cleanup" -> phase[plan[w]] = "cleaned"
Retry(w) ==
 /\ pc[w] = "retry"
 /\ pc' = [pc EXCEPT ![w] = IF AlreadyDone(w) THEN "idle" ELSE "open"]
 /\ valid' = [valid EXCEPT ![w] = IF AlreadyDone(w) THEN FALSE ELSE Eligible(op[w],plan[w])]
 /\ stagedPhase' = [stagedPhase EXCEPT ![w] = "none"]
 /\ stagedCatalog' = [stagedCatalog EXCEPT ![w] = "old"]
 /\ UNCHANGED <<phase, catalog, everCompleted, everRolledBack, badRollback, applied, op, plan, lock, begins>>
Next == \E w \in Workers :
 \/ \E o \in Ops, p \in Plans : Begin(w,o,p)
 \/ Acquire(w) \/ Stage(w) \/ Reject(w) \/ Commit(w)
 \/ Acknowledge(w) \/ Disconnect(w) \/ LoseAck(w) \/ Retry(w)
Spec == Init /\ [][Next]_vars
OneActive == Cardinality({p \in Plans : phase[p] = "active"}) <= 1
OneReservation == Cardinality({p \in Plans : phase[p] \in Reserved}) <= 1
PhaseCatalog == \A p \in Plans :
 /\ (phase[p] = "none" => catalog[p] = "old")
 /\ (phase[p] = "active" => catalog[p] = "view")
 /\ (phase[p] = "completed" => catalog[p] = "renamed_view")
 /\ (phase[p] = "rolledback" => catalog[p] = "old")
 /\ (phase[p] = "cleaned" =>
      catalog[p] = IF p \in everCompleted THEN "renamed" ELSE "old")
NoRollbackAfterComplete == ~badRollback
=================================================================
