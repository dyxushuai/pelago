---------------------------- MODULE Persistence ----------------------------
(*
 * TLA+ specification of Pelago's persistence, snapshot, compaction, and
 * crash-recovery state machine.
 *
 * Maps 1-to-1 to:
 *   - crates/pelago-node/src/runtime.rs         (ReplicaRuntime::new, drain_actions)
 *   - crates/pelago-node/src/apply.rs           (handle_disk_done, Action::Commit, ReadReady)
 *   - crates/pelago-node/src/disk_writer.rs     (queue_persist, run_disk_writer)
 *   - crates/pelago-node/src/snapshot_worker.rs (run_snapshot_worker, schedule_snapshot)
 *   - crates/pelago-node/src/wal.rs             (Wal::open, append, replace, SnapshotStore)
 *   - crates/pelago-mvcc/src/store.rs           (Store::apply_deferred_compact, revision)
 *   - crates/pelago-mvcc/src/compact.rs         (step_compaction, flush_compaction)
 *
 * Slot indexing convention:
 *   Slots in TLA+ are 1-indexed (1..MaxSlots), corresponding to 0-indexed
 *   quepaxa Slot(0)..Slot(MaxSlots - 1). A prefix length / floor / through
 *   value k \in 0..MaxSlots represents slots 1..k (0 = empty/none), matching
 *   Rust's `through + 1` (`CoreState.next` / `Replica::emitted_index()`).
 *)

EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    MaxSlots,       \* Maximum committed consensus slots to explore (e.g. 3)
    MaxCrashes      \* Maximum crash/restart cycles to explore (e.g. 2)

VARIABLES
    committed,          \* Sequence of committed commands, Len(committed) <= MaxSlots
    maxClientAcked,     \* Highest slot 0..Len(committed) acknowledged to clients
    maxObservedRead,    \* Highest [slot, rev, compactedRev] seen by linearizable reads
    walDurableFloor,    \* Highest compacted prefix in active WAL segment (0..MaxSlots)
    walDurableSlots,    \* Set of Decided slots fdatasync'd in active WAL segment
    walUnflushedSlots,  \* Set of Decided slots written before fdatasync (lost/torn on crash)
    walTornTail,        \* TRUE if a torn/partial WAL frame sits at EOF on disk
    walTmpExists,       \* TRUE if wal-*.tmp exists from interrupted wal.replace
    walStaleSegExists,  \* TRUE if superseded wal-*.log awaits SnapJob::RemoveFiles
    diskSnap,           \* [present, through, rev, compactedRev] on disk (snapshot.bin)
    diskSnapTmp,        \* TRUE if snapshot.tmp exists from interrupted atomic write
    nodeUp,             \* TRUE while node is running, FALSE while crashed before Restart
    diskWriterUp,       \* TRUE while disk_writer thread is alive (exits on first I/O failure)
    fenced,             \* ReplicaRuntime.fenced after storage I/O failure
    crashCount,         \* Number of crashes so far (bounded by MaxCrashes)
    memApplied,         \* ReplicaRuntime.applied (0..MaxSlots)
    memEmitted,         \* Replica.emitted_index() (0..MaxSlots)
    memFloor,           \* Replica.floor (0..MaxSlots)
    memStore,           \* [rev, compactedRev, pendingCompact] (pelago_mvcc::Store)
    snapStoreNewest,    \* SnapshotStore.newest monotonic guard (0..MaxSlots)
    hasSnapshot,        \* ReplicaRuntime.has_snapshot
    snapshotting,       \* ReplicaRuntime.snapshotting
    pendingPeerSnap,    \* ReplicaRuntime.pending_peer_snap (0 if None)
    corruptSnapTested,  \* Bounds corrupt peer-snapshot fault injection to avoid loops
    peerSnapEpoch,      \* > 0 while awaiting SavePeerSnapshot + wal.replace persist
    persistEpoch,       \* Increments on peer snapshot install (models PersistId ordering)
    deferredWriteAck,   \* Highest slot ack deferred while peerSnapEpoch > 0 (0 if none)
    diskQueue,          \* FIFO queue to disk_writer thread (DiskJob)
    snapQueue,          \* FIFO queue to snapshot_worker thread (SnapJob)
    diskDone            \* FIFO queue from workers to runtime (DiskDone)

oracleVars == <<committed, maxClientAcked, maxObservedRead>>
walDiskVars == <<walDurableFloor, walDurableSlots, walUnflushedSlots, walTornTail,
                 walTmpExists, walStaleSegExists>>
snapDiskVars == <<diskSnap, diskSnapTmp>>
diskVars == <<walDiskVars, snapDiskVars>>
memCoreVars == <<nodeUp, diskWriterUp, fenced, crashCount, memApplied, memEmitted, memFloor, memStore>>
memSnapVars == <<snapStoreNewest, hasSnapshot, snapshotting, pendingPeerSnap,
                 corruptSnapTested, peerSnapEpoch, persistEpoch, deferredWriteAck>>
memStateVars == <<memCoreVars, memSnapVars>>
queueVars == <<diskQueue, snapQueue, diskDone>>
vars == <<oracleVars, diskVars, memStateVars, queueVars>>

-----------------------------------------------------------------------------
(* Helpers & Pure MVCC Semantics *)

Max(a, b) == IF a >= b THEN a ELSE b
MaxSet(S) == CHOOSE x \in S : \A y \in S : x >= y

ContiguousThrough(floor, slots) ==
    MaxSet({k \in floor..MaxSlots : \A j \in (floor + 1)..k : j \in slots})

RECURSIVE OracleState(_)
OracleState(k) ==
    IF k = 0 THEN [rev |-> 1, compactedRev |-> 0]
    ELSE LET prev == OracleState(k - 1)
             cmd  == committed[k]
         IN IF cmd.op = "Put"
            THEN [rev |-> prev.rev + 1, compactedRev |-> prev.compactedRev]
            ELSE IF cmd.target > prev.compactedRev /\ cmd.target <= prev.rev
                 THEN [rev |-> prev.rev, compactedRev |-> cmd.target]
                 ELSE prev

ApplyMvccDeferred(st, cmd) ==
    IF cmd.op = "Put"
    THEN [rev |-> st.rev + 1, compactedRev |-> st.compactedRev, pendingCompact |-> st.pendingCompact]
    ELSE IF cmd.target > st.compactedRev /\ cmd.target <= st.rev
         THEN [rev |-> st.rev, compactedRev |-> cmd.target, pendingCompact |-> TRUE]
         ELSE st

RECURSIVE ReplayMvcc(_, _, _)
ReplayMvcc(st, fromSlot, toSlot) ==
    IF fromSlot > toSlot THEN st
    ELSE LET nextSt == ApplyMvccDeferred(st, committed[fromSlot])
         IN ReplayMvcc([rev |-> nextSt.rev, compactedRev |-> nextSt.compactedRev,
                        pendingCompact |-> FALSE], fromSlot + 1, toSlot)

DurableBaseFloor == IF diskSnap.present THEN diskSnap.through ELSE 0
RecoverableThrough == ContiguousThrough(DurableBaseFloor, walDurableSlots)

ValidCommands ==
    LET cur == OracleState(Len(committed))
    IN {[op |-> "Put", target |-> 0]}
       \cup (IF cur.rev > cur.compactedRev
             THEN {[op |-> "Compact", target |-> cur.rev]}
             ELSE {})

SnapRecord ==
    [present : BOOLEAN, through : 0..MaxSlots, rev : 1..(MaxSlots + 1), compactedRev : 0..(MaxSlots + 1)]
StoreRecord ==
    [rev : 1..(MaxSlots + 1), compactedRev : 0..(MaxSlots + 1), pendingCompact : BOOLEAN]
ReadRecord ==
    [slot : 0..MaxSlots, rev : 1..(MaxSlots + 1), compactedRev : 0..(MaxSlots + 1)]

-----------------------------------------------------------------------------
(* Initial State & Cluster Progress *)

Init ==
    /\ committed = <<>> /\ maxClientAcked = 0
    /\ maxObservedRead = [slot |-> 0, rev |-> 1, compactedRev |-> 0]
    /\ walDurableFloor = 0 /\ walDurableSlots = {} /\ walUnflushedSlots = {}
    /\ walTornTail = FALSE /\ walTmpExists = FALSE /\ walStaleSegExists = FALSE
    /\ diskSnap = [present |-> FALSE, through |-> 0, rev |-> 1, compactedRev |-> 0]
    /\ diskSnapTmp = FALSE
    /\ nodeUp = TRUE /\ diskWriterUp = TRUE /\ fenced = FALSE /\ crashCount = 0
    /\ memApplied = 0 /\ memEmitted = 0 /\ memFloor = 0
    /\ memStore = [rev |-> 1, compactedRev |-> 0, pendingCompact |-> FALSE]
    /\ snapStoreNewest = 0 /\ hasSnapshot = FALSE /\ snapshotting = FALSE
    /\ pendingPeerSnap = 0 /\ corruptSnapTested = FALSE
    /\ peerSnapEpoch = 0 /\ persistEpoch = 0 /\ deferredWriteAck = 0
    /\ diskQueue = <<>> /\ snapQueue = <<>> /\ diskDone = <<>>

CommitToCluster(cmd) ==
    /\ Len(committed) < MaxSlots
    /\ cmd \in ValidCommands
    /\ committed' = Append(committed, cmd)
    /\ UNCHANGED <<maxClientAcked, maxObservedRead, diskVars, memStateVars, queueVars>>

-----------------------------------------------------------------------------
(* WAL Append & Disk Writer Actions (disk_writer.rs + wal.rs) *)

QueueWalAppend(s) ==
    /\ nodeUp /\ ~fenced /\ s \in (memFloor + 1)..Len(committed)
    /\ s \notin walDurableSlots /\ s \notin walUnflushedSlots
    /\ \A i \in 1..Len(diskQueue) : ~(diskQueue[i].kind = "Append" /\ diskQueue[i].slot = s)
    /\ walUnflushedSlots' = walUnflushedSlots \cup {s}
    /\ diskQueue' = Append(diskQueue, [kind |-> "Append", slot |-> s, epoch |-> persistEpoch])
    /\ UNCHANGED <<oracleVars, walDurableFloor, walDurableSlots, walTornTail,
                   walTmpExists, walStaleSegExists, snapDiskVars, memStateVars,
                   snapQueue, diskDone>>

DiskWriterAppendOk ==
    /\ nodeUp /\ diskWriterUp /\ Len(diskQueue) > 0 /\ diskQueue[1].kind = "Append"
    /\ LET job == diskQueue[1]
       IN /\ walDurableSlots' = walDurableSlots \cup {job.slot}
          /\ walUnflushedSlots' = walUnflushedSlots \ {job.slot}
          /\ diskQueue' = Tail(diskQueue)
          /\ diskDone' = Append(diskDone, [kind |-> "Persisted", epoch |-> job.epoch, ok |-> TRUE])
    /\ UNCHANGED <<oracleVars, walDurableFloor, walTornTail, walTmpExists, walStaleSegExists,
                   snapDiskVars, memStateVars, snapQueue>>

DiskWriterAppendFail ==
    /\ nodeUp /\ diskWriterUp /\ Len(diskQueue) > 0 /\ diskQueue[1].kind = "Append"
    /\ LET job == diskQueue[1]
       IN /\ walUnflushedSlots' = walUnflushedSlots \ {job.slot}
          /\ diskQueue' = Tail(diskQueue)
          /\ diskWriterUp' = FALSE
          /\ diskDone' = Append(diskDone, [kind |-> "Persisted", epoch |-> job.epoch, ok |-> FALSE])
    /\ UNCHANGED <<oracleVars, walDurableFloor, walDurableSlots, walTornTail, walTmpExists,
                   walStaleSegExists, snapDiskVars, nodeUp, fenced, crashCount, memApplied,
                   memEmitted, memFloor, memStore, memSnapVars, snapQueue>>

DiskWriterSavePeerSnapOk ==
    /\ nodeUp /\ diskWriterUp /\ Len(diskQueue) > 0 /\ diskQueue[1].kind = "SavePeerSnap"
    /\ LET job == diskQueue[1]
       IN /\ IF snapStoreNewest < job.through
             THEN /\ diskSnap' = [present |-> TRUE, through |-> job.through,
                                  rev |-> job.rev, compactedRev |-> job.compactedRev]
                  /\ snapStoreNewest' = job.through
             ELSE UNCHANGED <<diskSnap, snapStoreNewest>>
          /\ diskSnapTmp' = FALSE
          /\ diskQueue' = Tail(diskQueue)
    /\ UNCHANGED <<oracleVars, walDiskVars, memCoreVars, hasSnapshot, snapshotting,
                   pendingPeerSnap, corruptSnapTested, peerSnapEpoch, persistEpoch,
                   deferredWriteAck, snapQueue, diskDone>>

DiskWriterSavePeerSnapFail ==
    /\ nodeUp /\ diskWriterUp /\ Len(diskQueue) > 0 /\ diskQueue[1].kind = "SavePeerSnap"
    /\ diskWriterUp' = FALSE
    /\ IF Len(diskQueue) >= 2 /\ diskQueue[2].kind = "Replace"
       THEN /\ diskQueue' = SubSeq(diskQueue, 3, Len(diskQueue))
            /\ diskDone' = Append(diskDone,
                 [kind |-> "Persisted", epoch |-> diskQueue[2].epoch, ok |-> FALSE])
       ELSE /\ diskQueue' = Tail(diskQueue)
            /\ diskDone' = Append(diskDone, [kind |-> "SnapshotWriteFailed"])
    /\ UNCHANGED <<oracleVars, diskVars, nodeUp, fenced, crashCount, memApplied, memEmitted,
                   memFloor, memStore, memSnapVars, snapQueue>>

DiskWriterReplaceOk ==
    /\ nodeUp /\ diskWriterUp /\ Len(diskQueue) > 0 /\ diskQueue[1].kind = "Replace"
    /\ LET job == diskQueue[1]
           newFloor == job.floor
       IN /\ walDurableFloor' = Max(walDurableFloor, newFloor)
          /\ walDurableSlots' = {s \in walDurableSlots : s > newFloor}
          /\ walUnflushedSlots' = {s \in walUnflushedSlots : s > newFloor}
          /\ walTornTail' = FALSE
          /\ walTmpExists' = FALSE
          /\ walStaleSegExists' = TRUE
          /\ diskQueue' = Tail(diskQueue)
          /\ diskDone' = Append(diskDone, [kind |-> "Persisted", epoch |-> job.epoch, ok |-> TRUE])
    /\ UNCHANGED <<oracleVars, snapDiskVars, memStateVars, snapQueue>>

DiskWriterReplaceFail ==
    /\ nodeUp /\ diskWriterUp /\ Len(diskQueue) > 0 /\ diskQueue[1].kind = "Replace"
    /\ LET job == diskQueue[1]
       IN /\ walTmpExists' = FALSE
          /\ diskQueue' = Tail(diskQueue)
          /\ diskWriterUp' = FALSE
          /\ diskDone' = Append(diskDone, [kind |-> "Persisted", epoch |-> job.epoch, ok |-> FALSE])
    /\ UNCHANGED <<oracleVars, walDurableFloor, walDurableSlots, walUnflushedSlots, walTornTail,
                   walStaleSegExists, snapDiskVars, nodeUp, fenced, crashCount, memApplied,
                   memEmitted, memFloor, memStore, memSnapVars, snapQueue>>

CleanupStaleWal ==
    /\ nodeUp /\ walStaleSegExists
    /\ walStaleSegExists' = FALSE
    /\ UNCHANGED <<oracleVars, walDurableFloor, walDurableSlots, walUnflushedSlots, walTornTail,
                   walTmpExists, snapDiskVars, memStateVars, queueVars>>

-----------------------------------------------------------------------------
(* Ordered MVCC Apply, Compaction, and Linearizable Reads *)

ApplyCommit(s) ==
    /\ nodeUp /\ ~fenced /\ s = memApplied + 1 /\ s <= Len(committed) /\ s \in walDurableSlots
    /\ memApplied' = s
    /\ memEmitted' = Max(s, memEmitted)
    /\ memStore' = ApplyMvccDeferred(memStore, committed[s])
    /\ IF peerSnapEpoch = 0
       THEN /\ maxClientAcked' = Max(maxClientAcked, s)
            /\ UNCHANGED deferredWriteAck
       ELSE /\ deferredWriteAck' = Max(deferredWriteAck, s)
            /\ UNCHANGED maxClientAcked
    /\ UNCHANGED <<committed, maxObservedRead, diskVars, nodeUp, diskWriterUp, fenced,
                   crashCount, memFloor, snapStoreNewest, hasSnapshot, snapshotting,
                   pendingPeerSnap, corruptSnapTested, peerSnapEpoch, persistEpoch, queueVars>>

StepBackgroundCompaction ==
    /\ nodeUp /\ ~fenced /\ memStore.pendingCompact
    /\ memStore' = [memStore EXCEPT !.pendingCompact = FALSE]
    /\ UNCHANGED <<oracleVars, diskVars, nodeUp, diskWriterUp, fenced, crashCount, memApplied,
                   memEmitted, memFloor, memSnapVars, queueVars>>

LinearizableRead ==
    /\ nodeUp /\ ~fenced /\ peerSnapEpoch = 0 /\ memApplied > maxObservedRead.slot
    /\ maxObservedRead' = [slot |-> memApplied, rev |-> memStore.rev,
                           compactedRev |-> memStore.compactedRev]
    /\ UNCHANGED <<committed, maxClientAcked, diskVars, memStateVars, queueVars>>

-----------------------------------------------------------------------------
(* Local Snapshot & Peer Snapshot Lifecycle (snapshot_worker.rs + apply.rs) *)

ScheduleLocalSnapshot ==
    /\ nodeUp /\ ~fenced /\ ~snapshotting /\ ~memStore.pendingCompact
    /\ memApplied > 0 /\ memApplied = memEmitted /\ memApplied > memFloor
    /\ snapshotting' = TRUE
    /\ snapQueue' = Append(snapQueue,
         [kind |-> "SaveLocal", through |-> memApplied,
          rev |-> memStore.rev, compactedRev |-> memStore.compactedRev])
    /\ UNCHANGED <<oracleVars, diskVars, memCoreVars, snapStoreNewest, hasSnapshot,
                   pendingPeerSnap, corruptSnapTested, peerSnapEpoch, persistEpoch,
                   deferredWriteAck, diskQueue, diskDone>>

SnapshotWorkerSaveLocalDone ==
    /\ nodeUp /\ Len(snapQueue) > 0 /\ snapQueue[1].kind = "SaveLocal"
    /\ LET job == snapQueue[1]
       IN /\ IF snapStoreNewest < job.through
             THEN /\ diskSnap' = [present |-> TRUE, through |-> job.through,
                                  rev |-> job.rev, compactedRev |-> job.compactedRev]
                  /\ snapStoreNewest' = job.through
                  /\ diskDone' = Append(diskDone,
                       [kind |-> "LocalSnapshotDone", through |-> job.through, saved |-> TRUE])
             ELSE /\ diskDone' = Append(diskDone,
                       [kind |-> "LocalSnapshotDone", through |-> job.through, saved |-> FALSE])
                  /\ UNCHANGED <<diskSnap, snapStoreNewest>>
          /\ diskSnapTmp' = FALSE
          /\ snapQueue' = Tail(snapQueue)
    /\ UNCHANGED <<oracleVars, walDiskVars, memCoreVars, hasSnapshot, snapshotting,
                   pendingPeerSnap, corruptSnapTested, peerSnapEpoch, persistEpoch,
                   deferredWriteAck, diskQueue>>

SnapshotWorkerSaveLocalFail ==
    /\ nodeUp /\ Len(snapQueue) > 0 /\ snapQueue[1].kind = "SaveLocal"
    /\ LET job == snapQueue[1]
       IN /\ diskSnapTmp' = FALSE
          /\ snapQueue' = Tail(snapQueue)
          /\ diskDone' = Append(diskDone,
               [kind |-> "LocalSnapshotDone", through |-> job.through, saved |-> FALSE])
    /\ UNCHANGED <<oracleVars, walDiskVars, diskSnap, memStateVars, diskQueue>>

ReceivePeerSnapshot(k) ==
    /\ nodeUp /\ ~fenced /\ k \in 1..Len(committed) /\ k > memApplied /\ k > pendingPeerSnap
    /\ pendingPeerSnap' = k
    /\ LET st == OracleState(k)
       IN snapQueue' = Append(snapQueue,
            [kind |-> "DecodePeer", through |-> k, rev |-> st.rev, compactedRev |-> st.compactedRev])
    /\ UNCHANGED <<oracleVars, diskVars, memCoreVars, snapStoreNewest, hasSnapshot,
                   snapshotting, corruptSnapTested, peerSnapEpoch, persistEpoch,
                   deferredWriteAck, diskQueue, diskDone>>

SnapshotWorkerDecodePeer ==
    /\ nodeUp /\ Len(snapQueue) > 0 /\ snapQueue[1].kind = "DecodePeer"
    /\ LET job == snapQueue[1]
       IN /\ snapQueue' = Tail(snapQueue)
          /\ \/ /\ diskDone' = Append(diskDone,
                     [kind |-> "PeerSnapshotDecoded", through |-> job.through, valid |-> TRUE,
                      rev |-> job.rev, compactedRev |-> job.compactedRev])
                /\ UNCHANGED corruptSnapTested
             \/ /\ ~corruptSnapTested
                /\ corruptSnapTested' = TRUE
                /\ diskDone' = Append(diskDone,
                     [kind |-> "PeerSnapshotDecoded", through |-> job.through, valid |-> FALSE,
                      rev |-> 1, compactedRev |-> 0])
    /\ UNCHANGED <<oracleVars, diskVars, memCoreVars, snapStoreNewest, hasSnapshot,
                   snapshotting, pendingPeerSnap, peerSnapEpoch, persistEpoch,
                   deferredWriteAck, diskQueue>>

-----------------------------------------------------------------------------
(* Runtime DiskDone Handlers (apply.rs::handle_disk_done) *)

HandleDiskDonePersisted ==
    /\ nodeUp /\ Len(diskDone) > 0 /\ diskDone[1].kind = "Persisted"
    /\ LET d == diskDone[1]
       IN /\ IF ~d.ok
             THEN /\ fenced' = TRUE
                  /\ deferredWriteAck' = 0
                  /\ UNCHANGED <<peerSnapEpoch, maxClientAcked>>
             ELSE /\ UNCHANGED fenced
                  /\ IF ~fenced /\ peerSnapEpoch > 0 /\ d.epoch >= peerSnapEpoch
                     THEN /\ peerSnapEpoch' = 0
                          /\ maxClientAcked' = Max(maxClientAcked, deferredWriteAck)
                          /\ deferredWriteAck' = 0
                     ELSE UNCHANGED <<peerSnapEpoch, maxClientAcked, deferredWriteAck>>
          /\ diskDone' = Tail(diskDone)
    /\ UNCHANGED <<committed, maxObservedRead, diskVars, nodeUp, diskWriterUp, crashCount,
                   memApplied, memEmitted, memFloor, memStore, snapStoreNewest, hasSnapshot,
                   snapshotting, pendingPeerSnap, corruptSnapTested, persistEpoch,
                   diskQueue, snapQueue>>

HandleDiskDoneLocalSnapshot ==
    /\ nodeUp /\ Len(diskDone) > 0 /\ diskDone[1].kind = "LocalSnapshotDone"
    /\ LET d == diskDone[1]
       IN /\ snapshotting' = FALSE
          /\ IF d.saved /\ ~fenced
             THEN /\ hasSnapshot' = TRUE
                  /\ IF d.through > memFloor /\ d.through <= memEmitted
                     THEN /\ memFloor' = d.through
                          /\ diskQueue' = Append(diskQueue,
                               [kind |-> "Replace", floor |-> d.through, epoch |-> persistEpoch])
                     ELSE UNCHANGED <<memFloor, diskQueue>>
             ELSE UNCHANGED <<hasSnapshot, memFloor, diskQueue>>
          /\ diskDone' = Tail(diskDone)
    /\ UNCHANGED <<oracleVars, diskVars, nodeUp, diskWriterUp, fenced, crashCount, memApplied,
                   memEmitted, memStore, snapStoreNewest, pendingPeerSnap, corruptSnapTested,
                   peerSnapEpoch, persistEpoch, deferredWriteAck, snapQueue>>

HandleDiskDonePeerSnapshot ==
    /\ nodeUp /\ Len(diskDone) > 0 /\ diskDone[1].kind = "PeerSnapshotDecoded"
    /\ LET d == diskDone[1]
       IN /\ pendingPeerSnap' = IF pendingPeerSnap <= d.through THEN 0 ELSE pendingPeerSnap
          /\ IF d.valid /\ ~fenced /\ d.through > memApplied /\ d.through > memEmitted
             THEN LET nextEp == persistEpoch + 1
                  IN /\ memEmitted' = d.through
                     /\ memFloor' = d.through
                     /\ memApplied' = d.through
                     /\ memStore' = [rev |-> d.rev, compactedRev |-> d.compactedRev,
                                     pendingCompact |-> FALSE]
                     /\ hasSnapshot' = TRUE
                     /\ persistEpoch' = nextEp
                     /\ peerSnapEpoch' = nextEp
                     /\ diskQueue' = diskQueue
                                       \o <<[kind |-> "SavePeerSnap", through |-> d.through,
                                             rev |-> d.rev, compactedRev |-> d.compactedRev],
                                            [kind |-> "Replace", floor |-> d.through, epoch |-> nextEp]>>
             ELSE UNCHANGED <<memEmitted, memFloor, memApplied, memStore,
                              hasSnapshot, peerSnapEpoch, persistEpoch, diskQueue>>
          /\ diskDone' = Tail(diskDone)
    /\ UNCHANGED <<oracleVars, diskVars, nodeUp, diskWriterUp, fenced, crashCount,
                   snapStoreNewest, snapshotting, corruptSnapTested, deferredWriteAck, snapQueue>>

HandleDiskDoneSnapWriteFailed ==
    /\ nodeUp /\ Len(diskDone) > 0 /\ diskDone[1].kind = "SnapshotWriteFailed"
    /\ fenced' = TRUE
    /\ deferredWriteAck' = 0
    /\ diskDone' = Tail(diskDone)
    /\ UNCHANGED <<oracleVars, diskVars, nodeUp, diskWriterUp, crashCount, memApplied, memEmitted,
                   memFloor, memStore, snapStoreNewest, hasSnapshot, snapshotting,
                   pendingPeerSnap, corruptSnapTested, peerSnapEpoch, persistEpoch,
                   diskQueue, snapQueue>>

-----------------------------------------------------------------------------
(* Crash & Restart Recovery (Wal::open + SnapshotStore::new + ReplicaRuntime::new) *)

Crash ==
    /\ nodeUp /\ crashCount < MaxCrashes
    /\ \E flushed \in SUBSET walUnflushedSlots, torn \in BOOLEAN :
         /\ (walUnflushedSlots = {} => (~torn /\ flushed = {}))
         /\ walDurableSlots' = walDurableSlots \cup flushed
         /\ walTornTail' = (walTornTail \/ torn)
    /\ walTmpExists' = (\E i \in 1..Len(diskQueue) : diskQueue[i].kind = "Replace")
    /\ diskSnapTmp' = ((\E i \in 1..Len(snapQueue) : snapQueue[i].kind = "SaveLocal")
                       \/ (\E i \in 1..Len(diskQueue) : diskQueue[i].kind = "SavePeerSnap"))
    /\ walUnflushedSlots' = {}
    /\ nodeUp' = FALSE /\ diskWriterUp' = FALSE /\ fenced' = FALSE
    /\ crashCount' = crashCount + 1
    /\ memApplied' = 0 /\ memEmitted' = 0 /\ memFloor' = 0
    /\ memStore' = [rev |-> 1, compactedRev |-> 0, pendingCompact |-> FALSE]
    /\ snapStoreNewest' = 0 /\ hasSnapshot' = FALSE /\ snapshotting' = FALSE
    /\ pendingPeerSnap' = 0 /\ corruptSnapTested' = FALSE
    /\ peerSnapEpoch' = 0 /\ persistEpoch' = 0 /\ deferredWriteAck' = 0
    /\ diskQueue' = <<>> /\ snapQueue' = <<>> /\ diskDone' = <<>>
    /\ UNCHANGED <<oracleVars, walDurableFloor, walStaleSegExists, diskSnap>>

Restart ==
    /\ ~nodeUp
    /\ LET walEmitted == ContiguousThrough(walDurableFloor, walDurableSlots)
           snapThr    == IF diskSnap.present THEN diskSnap.through ELSE 0
           baseStore  == IF diskSnap.present
                         THEN [rev |-> diskSnap.rev, compactedRev |-> diskSnap.compactedRev,
                               pendingCompact |-> FALSE]
                         ELSE [rev |-> 1, compactedRev |-> 0, pendingCompact |-> FALSE]
       IN /\ walTornTail' = FALSE
          /\ walTmpExists' = FALSE
          /\ walStaleSegExists' = FALSE
          /\ diskSnapTmp' = FALSE
          /\ snapStoreNewest' = snapThr
          /\ hasSnapshot' = diskSnap.present
          /\ IF diskSnap.present /\ snapThr > walEmitted
             THEN LET finalEmitted == ContiguousThrough(snapThr, walDurableSlots)
                  IN /\ memApplied' = finalEmitted
                     /\ memEmitted' = finalEmitted
                     /\ memFloor' = snapThr
                     /\ memStore' = ReplayMvcc(baseStore, snapThr + 1, finalEmitted)
                     /\ diskQueue' = <<[kind |-> "Replace", floor |-> snapThr, epoch |-> 0]>>
             ELSE /\ memApplied' = Max(walEmitted, snapThr)
                  /\ memEmitted' = walEmitted
                  /\ memFloor' = walDurableFloor
                  /\ memStore' = ReplayMvcc(baseStore, snapThr + 1, walEmitted)
                  /\ diskQueue' = <<>>
          /\ nodeUp' = TRUE /\ diskWriterUp' = TRUE /\ fenced' = FALSE
    /\ UNCHANGED <<oracleVars, walDurableFloor, walDurableSlots, walUnflushedSlots, diskSnap,
                   crashCount, snapshotting, pendingPeerSnap, corruptSnapTested,
                   peerSnapEpoch, persistEpoch, deferredWriteAck, snapQueue, diskDone>>

-----------------------------------------------------------------------------
(* Next-State Relation & Safety Invariants *)

Next ==
    \/ \E cmd \in ValidCommands : CommitToCluster(cmd)
    \/ \E s \in 1..MaxSlots : QueueWalAppend(s)
    \/ DiskWriterAppendOk \/ DiskWriterAppendFail
    \/ DiskWriterSavePeerSnapOk \/ DiskWriterSavePeerSnapFail
    \/ DiskWriterReplaceOk \/ DiskWriterReplaceFail \/ CleanupStaleWal
    \/ \E s \in 1..MaxSlots : ApplyCommit(s)
    \/ StepBackgroundCompaction \/ LinearizableRead
    \/ ScheduleLocalSnapshot \/ SnapshotWorkerSaveLocalDone \/ SnapshotWorkerSaveLocalFail
    \/ \E k \in 1..MaxSlots : ReceivePeerSnapshot(k)
    \/ SnapshotWorkerDecodePeer
    \/ HandleDiskDonePersisted \/ HandleDiskDoneLocalSnapshot
    \/ HandleDiskDonePeerSnapshot \/ HandleDiskDoneSnapWriteFailed
    \/ Crash \/ Restart

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ Len(committed) <= MaxSlots
    /\ maxClientAcked \in 0..MaxSlots
    /\ maxObservedRead \in ReadRecord
    /\ walDurableFloor \in 0..MaxSlots
    /\ walDurableSlots \subseteq (1..MaxSlots)
    /\ walUnflushedSlots \subseteq (1..MaxSlots)
    /\ walTornTail \in BOOLEAN /\ walTmpExists \in BOOLEAN /\ walStaleSegExists \in BOOLEAN
    /\ diskSnap \in SnapRecord /\ diskSnapTmp \in BOOLEAN
    /\ nodeUp \in BOOLEAN /\ diskWriterUp \in BOOLEAN /\ fenced \in BOOLEAN
    /\ crashCount \in 0..MaxCrashes
    /\ memApplied \in 0..MaxSlots /\ memEmitted \in 0..MaxSlots /\ memFloor \in 0..MaxSlots
    /\ memStore \in StoreRecord
    /\ snapStoreNewest \in 0..MaxSlots
    /\ hasSnapshot \in BOOLEAN /\ snapshotting \in BOOLEAN
    /\ pendingPeerSnap \in 0..MaxSlots /\ corruptSnapTested \in BOOLEAN
    /\ peerSnapEpoch \in Nat /\ persistEpoch \in Nat /\ deferredWriteAck \in 0..MaxSlots

SnapshotFloorOrder ==
    /\ (walDurableFloor > 0) => (diskSnap.present /\ diskSnap.through >= walDurableFloor)
    /\ diskSnap.present => (diskSnap.through >= 1 /\ diskSnap.through <= Len(committed))
    /\ nodeUp =>
         /\ memFloor <= memEmitted
         /\ memApplied = memEmitted
         /\ (diskSnap.present => snapStoreNewest >= diskSnap.through)
         /\ ((~fenced /\ peerSnapEpoch = 0 /\ memFloor > 0) => snapStoreNewest >= memFloor)

PrefixConsistency ==
    /\ (diskSnap.present =>
         /\ diskSnap.through <= Len(committed)
         /\ diskSnap.rev = OracleState(diskSnap.through).rev
         /\ diskSnap.compactedRev = OracleState(diskSnap.through).compactedRev)
    /\ (nodeUp =>
         /\ memApplied <= Len(committed)
         /\ memStore.rev = OracleState(memApplied).rev
         /\ memStore.compactedRev = OracleState(memApplied).compactedRev)

NoCommittedEntryLost ==
    /\ maxClientAcked <= Len(committed)
    /\ maxClientAcked <= RecoverableThrough
    /\ (nodeUp => memApplied >= maxClientAcked)

NoRevisionRegressionOrGap ==
    /\ memStore.compactedRev <= memStore.rev /\ memStore.rev >= 1
    /\ maxObservedRead.slot <= Len(committed)
    /\ maxObservedRead.slot <= RecoverableThrough
    /\ maxObservedRead.rev = OracleState(maxObservedRead.slot).rev
    /\ maxObservedRead.compactedRev = OracleState(maxObservedRead.slot).compactedRev
    /\ (nodeUp =>
         /\ memApplied >= maxObservedRead.slot
         /\ memStore.rev >= maxObservedRead.rev
         /\ memStore.compactedRev >= maxObservedRead.compactedRev)

TornTailNeverCommitted ==
    /\ \A s \in walDurableSlots : s <= Len(committed)
    /\ (nodeUp => ~walTornTail)

=============================================================================
