---------------------------- MODULE Online ----------------------------
EXTENDS Naturals, TLC
CONSTANT Guard
Workers == {1, 2}
Kinds == {"rename", "index", "drop", "constraint", "convert", "required"}
VARIABLES owner, pending, snapshot, phase, kind, view, oldColumn, newColumn, idx,
          copied, written, validated, requiredReady, completed, applied, conflict,
          lost, acked, retried
vars == <<owner, pending, snapshot, phase, kind, view, oldColumn, newColumn, idx,
          copied, written, validated, requiredReady, completed, applied, conflict,
          lost, acked, retried>>
Init == /\ owner = 0 /\ pending = [i \in Workers |-> "idle"]
        /\ snapshot = [i \in Workers |-> FALSE]
        /\ phase = "none" /\ kind \in Kinds
        /\ view = FALSE /\ oldColumn = TRUE /\ newColumn = FALSE
        /\ idx = IF kind = "drop" THEN "valid" ELSE "absent"
        /\ copied = {} /\ written = {} /\ validated = FALSE
        /\ requiredReady = FALSE /\ completed = FALSE /\ applied = FALSE
        /\ conflict = FALSE /\ lost = {} /\ acked = {} /\ retried = {}
NextPhase == CASE phase = "none" -> {"install"} \cup (IF applied THEN {} ELSE {"apply"})
              [] phase = "installed" -> (IF kind = "drop" THEN {} ELSE {"rollback"}) \cup
                 (IF kind \in {"convert", "required"} /\ copied # Workers THEN {"batch"}
                  ELSE IF kind \in {"convert", "index"} /\ idx # "valid" THEN {"build"}
                  ELSE IF kind = "drop" /\ idx # "absent" THEN {"drop"}
                  ELSE IF kind \in {"constraint", "convert", "required"} /\ ~validated THEN {"validate"}
                  ELSE {"ready"})
              [] phase = "ready" -> {"complete"} \cup
                   (IF kind \in {"drop", "required"} THEN {} ELSE {"rollback"})
              [] phase = "complete" -> {"retry", "clean"}
              [] phase = "clean" -> {"retry"}
              [] OTHER -> {}
Acquire(i) == /\ pending[i] = "idle" /\ (owner = 0 \/ ~Guard)
              /\ owner' = i /\ pending' = [pending EXCEPT ![i] = "locked"]
              /\ UNCHANGED <<snapshot, phase, kind, view, oldColumn, newColumn, idx,
                    copied, written, validated, requiredReady, completed, applied, conflict, lost, acked, retried>>
Begin(i) == /\ pending[i] = "locked"
            /\ \E a \in NextPhase : pending' = [pending EXCEPT ![i] = a]
            /\ snapshot' = [snapshot EXCEPT ![i] = applied]
            /\ UNCHANGED <<owner, phase, kind, view, oldColumn, newColumn, idx,
                    copied, written, validated, requiredReady, completed, applied, conflict, lost, acked, retried>>
\* Concurrent create can be interrupted with an invalid index or finish before its checkpoint.
ConcurrentBuild(i) == /\ pending[i] = "build" /\ idx # "valid"
                      /\ idx' \in (IF idx = "invalid" THEN {"absent", "valid"} ELSE {"invalid"})
                      /\ UNCHANGED <<owner, pending, snapshot, phase, kind, view, oldColumn, newColumn,
                           copied, written, validated, requiredReady, completed, applied, conflict, lost, acked, retried>>
\* DROP INDEX CONCURRENTLY commits outside the metadata transaction; a retry sees it absent.
ConcurrentDrop(i) == /\ pending[i] = "drop" /\ idx # "absent"
                     /\ idx' \in (IF idx = "valid" THEN {"invalid", "absent"} ELSE {"absent"})
                     /\ UNCHANGED <<owner, pending, snapshot, phase, kind, view, oldColumn, newColumn,
                           copied, written, validated, requiredReady, completed, applied, conflict, lost, acked, retried>>
Commit(i) == LET a == pending[i] IN
            /\ a \notin {"idle", "locked", "ack"}
            /\ a = "build" => idx = "valid"
            /\ a = "drop" => idx = "absent"
            /\ conflict' = (conflict \/ (a \notin NextPhase /\
                      ~(phase = "installed" /\ a \in {"batch", "build", "drop"})) \/
                      (a = "install" /\ snapshot[i] # applied))
            /\ phase' = CASE a = "install" -> "installed"
                         [] a \in {"ready", "validate"} -> "ready"
                         [] a = "complete" -> "complete"
                         [] a = "rollback" -> "rollback"
                         [] a = "clean" -> "clean"
                         [] OTHER -> phase
            /\ view' = CASE a = "install" -> TRUE
                        [] a \in {"rollback", "clean"} -> FALSE
                        [] OTHER -> view
            /\ oldColumn' = IF a = "complete" /\ kind \in {"rename", "convert"}
                            THEN FALSE ELSE oldColumn
            /\ newColumn' = CASE a = "install" /\ kind \in {"convert", "required"} -> TRUE
                             [] a = "complete" /\ kind = "rename" -> TRUE
                             [] a = "rollback" -> FALSE
                             [] OTHER -> newColumn
            /\ idx' = IF a = "rollback" /\ kind \in {"index", "convert"} THEN "absent" ELSE idx
            /\ copied' = IF a = "batch" /\ copied # Workers
                           THEN copied \cup {CHOOSE r \in Workers \ copied : TRUE} ELSE copied
            /\ validated' = IF a = "validate" THEN TRUE ELSE IF a = "rollback" THEN FALSE ELSE validated
            /\ requiredReady' = (requiredReady \/ (a \in {"ready", "validate"} /\ kind = "required"))
            /\ completed' = (completed \/ a = "complete")
            /\ applied' = (applied \/ a = "apply")
            /\ retried' = IF a = "retry" THEN retried \cup {i} ELSE retried
            /\ pending' = [pending EXCEPT ![i] = "ack"]
            /\ UNCHANGED <<owner, snapshot, kind, written, lost, acked>>
Disconnect(i) == /\ pending[i] # "idle"
                 /\ lost' = IF pending[i] = "ack" THEN lost \cup {i} ELSE lost
                 /\ owner' = IF owner = i THEN 0 ELSE owner
                 /\ pending' = [pending EXCEPT ![i] = "idle"]
                 /\ UNCHANGED <<snapshot, phase, kind, view, oldColumn, newColumn, idx, copied,
                                written, validated, requiredReady, completed, applied, conflict, acked, retried>>
Acknowledge(i) == /\ pending[i] = "ack"
                  /\ acked' = acked \cup {i}
                  /\ owner' = IF owner = i THEN 0 ELSE owner
                  /\ pending' = [pending EXCEPT ![i] = "idle"]
                  /\ UNCHANGED <<snapshot, phase, kind, view, oldColumn, newColumn, idx, copied,
                                 written, validated, requiredReady, completed, applied, conflict, lost, retried>>
WriteRow(i) == /\ written' = written \cup {i}
               /\ copied' = IF phase \in {"installed", "ready", "complete", "clean"}
                            THEN copied \cup {i} ELSE copied \ {i}
               /\ UNCHANGED <<owner, pending, snapshot, phase, kind, view, oldColumn, newColumn, idx,
                              validated, requiredReady, completed, applied, conflict, lost, acked, retried>>
Next == \E i \in Workers : Acquire(i) \/ Begin(i) \/ ConcurrentBuild(i) \/ ConcurrentDrop(i) \/ Commit(i)
                              \/ Disconnect(i) \/ Acknowledge(i) \/ WriteRow(i)
NoStaleCommit == ~conflict
ObjectEffects == /\ (phase = "none" => ~view /\ oldColumn /\ ~newColumn)
                 /\ (phase \in {"installed", "ready", "complete"} => view)
                 /\ (phase \in {"rollback", "clean"} => ~view)
                 /\ (phase = "rollback" => oldColumn /\ ~newColumn /\
                       (kind \in {"index", "convert"} => idx = "absent"))
                 /\ (completed /\ kind \in {"rename", "convert"} => ~oldColumn /\ newColumn)
                 /\ (completed /\ kind = "drop" => idx = "absent")
NoRollbackAfterComplete == completed => phase \in {"complete", "clean"}
NoDropRollback == kind = "drop" => phase # "rollback"
NoRequiredRollbackFromReady == kind = "required" /\ requiredReady => phase # "rollback"
ReadyIsSafe == phase \in {"ready", "complete", "clean"} =>
                 /\ (kind \in {"convert", "required"} => copied = Workers)
                 /\ (kind \in {"convert", "index"} => idx = "valid")
                 /\ (kind = "drop" => idx = "absent")
                 /\ (kind \in {"constraint", "convert", "required"} => validated)
                 /\ (kind = "required" => requiredReady /\ newColumn)
=======================================================================
