// webJanitor.ts
import { database } from "./firebase";
import { getActiveUsername, endAndArchiveWebSession } from "./webArchiver";
import { db, LocalHistoryVault } from "./dexie_db";
import { calculateElapsedFromTimeline } from "./timeEngine";
import { ref, get, set } from "firebase/database";

const SIX_HOURS_MS = 6 * 60 * 60 * 1000;

/**
 * RUNS ON BROWSER TAB LOAD OR WINDOW FOCUS
 */
export async function runWebJanitorOnBoot(): Promise<void> {
  try {
    const username = getActiveUsername();
    const userRef = ref(database, `/users/${username}`);
    const snapshot = await get(userRef);
    const serverState = snapshot.val();

    if (!serverState) return;

    const nowMs = Date.now();

    if (serverState.status === "FOCUSING" || serverState.status === "PAUSED" || serverState.status === "BREAK") {
      const timeline = serverState.timelineJson ? JSON.parse(serverState.timelineJson) : [];
      const elapsedMs = calculateElapsedFromTimeline(serverState.timelineJson);

      // --- INTERCEPT ZOMBIE SESSION (> 6 HOURS) ---
      if (serverState.status === "FOCUSING" && elapsedMs > SIX_HOURS_MS) {
        console.warn("Janitor detected zombie web timer running > 6 hours! Executing rescue protocol...");

        // 1. Force update local Dexie scratchpad with a capped 6-hour duration
        const baseStart = timeline.length > 0 ? timeline[0].tsMs : nowMs;
        const cappedTimeline = [
          ...timeline,
          { id: `cap_${nowMs}`, event: "pause", tsMs: baseStart + SIX_HOURS_MS }
        ];

        await db.localActiveSession.put({
          sessionId: serverState.sessionId || `sess_${nowMs}`,
          status: "PAUSED", // Freeze clock
          tag: serverState.currentTag || "Study",
          taskTitle: `${serverState.currentTask || "Session"} [Auto-Capped by Janitor]`,
          timelineJson: JSON.stringify(cappedTimeline),
          isCurrentLeader: 1
        });

        // 2. Execute standard archival pipeline (saves to Dexie & queues Firestore write)
        await endAndArchiveWebSession();

        // 3. Clean wipe RTDB Hot Node
        await set(userRef, {
          ...serverState,
          status: "RELAXING",
          mode: null,
          currentTask: null,
          currentTag: null,
          sessionId: null,
          timelineJson: null,
          syncSettings: null,
          lastModifiedTs: nowMs
        });

        console.log("Janitor rescue complete: Session capped at exactly 06:00:00 and archived safely.");
      } else {
        // Adopt active cloud state!
        console.log("[Janitor] Adopting active cloud session state on boot:", serverState);
        await db.localActiveSession.put({
          sessionId: serverState.sessionId || `sess_${nowMs}`,
          status: serverState.status,
          tag: serverState.currentTag || "Study",
          taskTitle: serverState.currentTask || "General Focus",
          timelineJson: serverState.timelineJson || "[]",
          isCurrentLeader: serverState.isCurrentLeader !== undefined ? serverState.isCurrentLeader : 1
        });
      }
    }
  } catch (err) {
    console.warn("Web janitor run encountered an error (likely network or auth missing):", err);
  }
}

/**
 * DELETES LOCAL INDEXEDDB RECORDS OLDER THAN 180 DAYS
 * Runs weekly via localStorage check to limit database scans.
 */
export async function executeIndexedDbQuotaPruner(): Promise<void> {
  try {
    const now = Date.now();
    const lastPrune = localStorage.getItem("last_quota_prune_time");
    if (lastPrune && now - Number(lastPrune) < 7 * 24 * 60 * 60 * 1000) {
      // Run already performed within the last 7 days, skip
      return;
    }

    const cutoffMs = now - (180 * 24 * 60 * 60 * 1000); // 180 days ago

    // Filter local history vault records older than cutoff and safely backed up (isSyncedToFirestore === 1)
    const oldRecords = await db.localHistoryVault
      .where("startTimeMs")
      .below(cutoffMs)
      .toArray();

    if (oldRecords.length > 0) {
      // Prune entries that have been synced
      const recordsToPrune = oldRecords.filter((record: LocalHistoryVault) => record.isSyncedToFirestore === 1);
      if (recordsToPrune.length > 0) {
        const idsToDelete = recordsToPrune.map((r: LocalHistoryVault) => r.recordId);
        await db.localHistoryVault.bulkDelete(idsToDelete);
        console.log(`Quota Janitor safely pruned ${idsToDelete.length} synced historical records from IndexedDB.`);
      }
    }
    
    localStorage.setItem("last_quota_prune_time", String(now));
  } catch (err) {
    console.warn("executeIndexedDbQuotaPruner failed:", err);
  }
}
