import Dexie, { Table } from "dexie";
import { calculateElapsedFromTimeline, getServerTime } from "./timeEngine";
import { getWebDeviceId } from "./deviceIdProvider";

// 1. Define Interfaces matching our Kotlin data classes
export interface LocalActiveSession {
  sessionId: string;
  status: "FOCUSING" | "PAUSED" | "IDLE" | "BREAK" | "RELAXING";
  tag: string;
  taskTitle: string;
  timelineJson: string; // JSON array of event markers: [{ id, event, tsMs }]
  isCurrentLeader: number;
}

export interface OutboxMutation {
  queueId?: number;
  mutationId: string;
  createdAtMs: number;
  routingTarget: "RTDB_LIVE_SYNC" | "FIRESTORE_DIRECT_VAULT";
  actionType: string;
  payloadJson: string;
  retryCount: number;
  status: "PENDING" | "PROCESSING" | "FAILED" | "SYNCED" | "QUARANTINED";
}

export interface LocalHistoryVault {
  recordId: string;
  dateString: string;
  subject: string;
  taskTitle: string;
  startTimeMs: number;
  endTimeMs: number;
  totalFocusMs: number;
  durationFormatted: string;
  startTimeFormatted: string;
  endTimeFormatted: string;
  isSyncedToFirestore: number;
  mode?: string;
  lastModifiedMs?: number;
  sourceDeviceId?: string;
}

// 2. Initialize the Dexie Database
export class StudyDatabase extends Dexie {
  localActiveSession!: Table<LocalActiveSession, string>;
  outboxQueue!: Table<OutboxMutation, number>;
  localHistoryVault!: Table<LocalHistoryVault, string>;
  timerSettings!: Table<{ key: string; value: any }, string>;

  constructor() {
    super("LifeOS_StudyDatabase");
    
    // Define schemas and indices (similar to Room @Index)
    this.version(1).stores({
      localActiveSession: "sessionId",
      outboxQueue: "++queueId, createdAtMs, status, routingTarget",
      localHistoryVault: "recordId, [dateString+subject], startTimeMs, isSyncedToFirestore"
    });

    this.version(2).stores({
      localActiveSession: "sessionId",
      outboxQueue: "++queueId, createdAtMs, status, routingTarget",
      localHistoryVault: "recordId, dateString, lastModifiedMs, mode"
    });

    this.version(3).stores({
      localActiveSession: "sessionId",
      outboxQueue: "++queueId, createdAtMs, status, routingTarget",
      localHistoryVault: "recordId, dateString, lastModifiedMs, mode",
      timerSettings: "key"
    });
  }
}

// Perform one-time structural wipe of legacy DB if needed before loading
if (typeof window !== "undefined") {
  const isV3Cleaned = localStorage.getItem("lifeos_dexie_v3_wiped");
  if (!isV3Cleaned) {
    localStorage.setItem("lifeos_dexie_v3_wiped", "true");
    Dexie.delete("LifeOS_StudyDatabase").then(() => {
      console.log("[Dexie] Successfully performed structural wipe of legacy DB");
    }).catch(err => {
      console.error("[Dexie] Structural wipe failed:", err);
    });
  }
}

export const db = new StudyDatabase();

// Format helper to format duration ms into HH:MM:SS
function formatMsToHMS(ms: number): string {
  const s = Math.floor(ms / 1000);
  const secs = s % 60;
  const mins = Math.floor(s / 60) % 60;
  const hrs = Math.floor(s / 3600);
  return [hrs, mins, secs].map(v => String(v).padStart(2, "0")).join(":");
}

/**
 * Upserts an RTDB_LIVE_SYNC mutation. If a pending RTDB_LIVE_SYNC mutation is already in the outbox queue,
 * we update its payload and action type instead of adding a new row.
 */
async function queueLiveSync(actionType: string, payload: any): Promise<void> {
  const pending = await db.outboxQueue
    .where("status")
    .equals("PENDING")
    .and(item => item.routingTarget === "RTDB_LIVE_SYNC")
    .toArray();

  if (pending.length > 0) {
    const first = pending[0];
    await db.outboxQueue.update(first.queueId!, {
      actionType,
      payloadJson: JSON.stringify(payload),
      createdAtMs: getServerTime()
    });
  } else {
    const nowMs = getServerTime();
    await db.outboxQueue.add({
      mutationId: `mut_${nowMs}`,
      createdAtMs: nowMs,
      routingTarget: "RTDB_LIVE_SYNC",
      actionType,
      payloadJson: JSON.stringify(payload),
      retryCount: 0,
      status: "PENDING"
    });
  }
}

// 3. Web Optimistic Start Method with Dexie Transaction
export async function startWebFocusSession(tag: string, taskTitle: string): Promise<void> {
  const nowMs = getServerTime();
  const sessionId = `sess_${nowMs}`;
  const timeline = [{ id: `-Nx_${nowMs}`, event: "start", tsMs: nowMs }];
  const timelineJson = JSON.stringify(timeline);

  const cachedConfig = await db.timerSettings.get("config");
  const cachedVal = cachedConfig ? cachedConfig.value : null;
  const pomoDurationMinutes = (cachedVal && cachedVal.timerDurationMinutes !== undefined)
    ? Number(cachedVal.timerDurationMinutes)
    : Number(localStorage.getItem("life_os_pomodoro_minutes") || 25);
  const breakDurationMinutes = (cachedVal && cachedVal.stopwatchBreakDurationMinutes !== undefined)
    ? Number(cachedVal.stopwatchBreakDurationMinutes)
    : Number(localStorage.getItem("life_os_break_minutes") || 5);

  await db.transaction("rw", [db.localActiveSession, db.outboxQueue], async () => {
    // Clear any previous active session
    await db.localActiveSession.clear();

    // A. Overwrite local scratchpad
    await db.localActiveSession.put({
      sessionId,
      status: "FOCUSING",
      tag,
      taskTitle,
      timelineJson,
      isCurrentLeader: 1
    });

    // B. Queue or update RTDB Live Sync
    await queueLiveSync("START", {
      sessionId,
      status: "FOCUSING",
      currentTag: tag,
      currentTask: taskTitle,
      timelineJson,
      lastModifiedTs: nowMs,
      syncSettings: {
        pomoDurationMinutes,
        breakDurationMinutes,
        starterDeviceId: getWebDeviceId()
      }
    });
  });
}

export async function startWebBreakSession(durationMinutes: number): Promise<void> {
  const nowMs = getServerTime();
  const sessionId = `sess_${nowMs}`;
  const timeline = [{ id: `-Nx_${nowMs}`, event: "break_start", tsMs: nowMs }];
  const timelineJson = JSON.stringify(timeline);

  const cachedConfig = await db.timerSettings.get("config");
  const cachedVal = cachedConfig ? cachedConfig.value : null;
  const pomoDurationMinutes = (cachedVal && cachedVal.timerDurationMinutes !== undefined)
    ? Number(cachedVal.timerDurationMinutes)
    : Number(localStorage.getItem("life_os_pomodoro_minutes") || 25);
  const breakDurationMinutes = durationMinutes || ((cachedVal && cachedVal.stopwatchBreakDurationMinutes !== undefined)
    ? Number(cachedVal.stopwatchBreakDurationMinutes)
    : Number(localStorage.getItem("life_os_break_minutes") || 5));

  await db.transaction("rw", [db.localActiveSession, db.outboxQueue], async () => {
    await db.localActiveSession.clear();

    await db.localActiveSession.put({
      sessionId,
      status: "BREAK",
      tag: "Break",
      taskTitle: "Rest Phase",
      timelineJson,
      isCurrentLeader: 1
    });

    await queueLiveSync("BREAK", {
      sessionId,
      status: "BREAK",
      currentTag: "Break",
      currentTask: "Rest Phase",
      timelineJson,
      lastModifiedTs: nowMs,
      syncSettings: {
        pomoDurationMinutes,
        breakDurationMinutes,
        starterDeviceId: getWebDeviceId()
      }
    });
  });
}

// 4. Web Optimistic Pause Method with Dexie Transaction
export async function pauseWebFocusSession(): Promise<void> {
  const nowMs = getServerTime();
  const sessions = await db.localActiveSession.toArray();
  if (sessions.length === 0) return;
  
  const current = sessions[0];
  if (current.status !== "FOCUSING") return;

  const timeline = JSON.parse(current.timelineJson || "[]");
  timeline.push({ id: `-Nx_${nowMs}`, event: "pause", tsMs: nowMs });
  const timelineJson = JSON.stringify(timeline);

  await db.transaction("rw", [db.localActiveSession, db.outboxQueue], async () => {
    await db.localActiveSession.put({
      ...current,
      status: "PAUSED",
      timelineJson
    });

    // Queue or update RTDB Live Sync
    await queueLiveSync("PAUSE", {
      sessionId: current.sessionId,
      status: "PAUSED",
      currentTag: current.tag,
      currentTask: current.taskTitle,
      timelineJson,
      lastModifiedTs: nowMs
    });
  });
}

// 5. Web Optimistic Resume Method with Dexie Transaction
export async function resumeWebFocusSession(): Promise<void> {
  const nowMs = getServerTime();
  const sessions = await db.localActiveSession.toArray();
  if (sessions.length === 0) return;

  const current = sessions[0];
  if (current.status !== "PAUSED") return;

  const timeline = JSON.parse(current.timelineJson || "[]");
  timeline.push({ id: `-Nx_${nowMs}`, event: "resume", tsMs: nowMs });
  const timelineJson = JSON.stringify(timeline);

  await db.transaction("rw", [db.localActiveSession, db.outboxQueue], async () => {
    await db.localActiveSession.put({
      ...current,
      status: "FOCUSING",
      timelineJson
    });

    // Queue or update RTDB Live Sync
    await queueLiveSync("RESUME", {
      sessionId: current.sessionId,
      status: "FOCUSING",
      currentTag: current.tag,
      currentTask: current.taskTitle,
      timelineJson,
      lastModifiedTs: nowMs
    });
  });
}

// 6. Web Subject Switch Method with Dexie Transaction
export async function switchWebFocusSubject(newSubject: string): Promise<void> {
  const nowMs = getServerTime();
  const sessions = await db.localActiveSession.toArray();
  if (sessions.length === 0) return;

  const current = sessions[0];
  const timeline = JSON.parse(current.timelineJson || "[]");
  timeline.push({ id: `-Nx_${nowMs}`, event: "switch", tsMs: nowMs, newSubject });
  const timelineJson = JSON.stringify(timeline);

  await db.transaction("rw", [db.localActiveSession, db.outboxQueue], async () => {
    await db.localActiveSession.put({
      ...current,
      tag: newSubject,
      timelineJson
    });

    // Queue or update RTDB Live Sync
    await queueLiveSync("SWITCH_SUBJECT", {
      sessionId: current.sessionId,
      status: current.status,
      currentTag: newSubject,
      currentTask: current.taskTitle,
      timelineJson,
      lastModifiedTs: nowMs
    });
  });
}

// 7. Web End & Save Session Method with 10s short-circuit and LeetCode 56 Merger
export async function endWebFocusSession(): Promise<{ success: boolean; error?: string }> {
  const nowMs = getServerTime();
  const sessions = await db.localActiveSession.toArray();
  if (sessions.length === 0) {
    return { success: false, error: "No active session to end." };
  }

  const current = sessions[0];
  const totalFocusMs = calculateElapsedFromTimeline(current.timelineJson, "FOCUS", nowMs);

  // --- 10-Second Short-Circuit Guard ---
  if (totalFocusMs < 10000) {
    await db.transaction("rw", [db.localActiveSession, db.outboxQueue], async () => {
      await db.localActiveSession.clear();
      await queueLiveSync("WIPE", {
        status: "RELAXING",
        lastModifiedTs: nowMs
      });
    });
    return { success: false, error: "Session too short to save (<10s). Local scratchpad wiped." };
  }

  // --- LeetCode 56 Segment Merger logic applied to timelineJson ---
  const events = JSON.parse(current.timelineJson || "[]");
  const intervals: { start: number; end: number }[] = [];
  
  let segmentStart: number | null = null;
  events.forEach((evt: any) => {
    if (evt.event === "start" || evt.event === "resume") {
      segmentStart = evt.tsMs;
    } else if ((evt.event === "pause" || evt.event === "switch") && segmentStart !== null) {
      intervals.push({ start: segmentStart, end: evt.tsMs });
      segmentStart = null;
    }
  });
  if (segmentStart !== null) {
    intervals.push({ start: segmentStart, end: nowMs });
  }

  const mergedIntervals: { start: number; end: number }[] = [];
  if (intervals.length > 0) {
    const sorted = [...intervals].sort((a, b) => a.start - b.start);
    mergedIntervals.push(sorted[0]);
    for (let i = 1; i < sorted.length; i++) {
      const last = mergedIntervals[mergedIntervals.length - 1];
      const curr = sorted[i];
      if (curr.start <= last.end) {
        last.end = Math.max(last.end, curr.end);
      } else {
        mergedIntervals.push(curr);
      }
    }
  }

  const dateString = new Date(nowMs).toISOString().slice(0, 10); // YYYY-MM-DD
  const recordId = `vault_${nowMs}`;

  const historyRecord: LocalHistoryVault = {
    recordId,
    dateString,
    subject: current.tag,
    taskTitle: current.taskTitle,
    startTimeMs: events[0]?.tsMs || nowMs,
    endTimeMs: nowMs,
    totalFocusMs,
    durationFormatted: formatMsToHMS(totalFocusMs),
    startTimeFormatted: new Date(events[0]?.tsMs || nowMs).toLocaleTimeString(),
    endTimeFormatted: new Date(nowMs).toLocaleTimeString(),
    isSyncedToFirestore: 0,
    mode: "POMODORO",
    lastModifiedMs: nowMs
  };

  await db.transaction("rw", [db.localActiveSession, db.localHistoryVault, db.outboxQueue], async () => {
    // Save to Vault
    await db.localHistoryVault.put(historyRecord);
    // Clear Scratchpad
    await db.localActiveSession.clear();
    // Enqueue Archive Mutation directly to Firestore Direct Vault (Bypassing RTDB!)
    await db.outboxQueue.add({
      mutationId: `mut_archive_${nowMs}`,
      createdAtMs: nowMs,
      routingTarget: "FIRESTORE_DIRECT_VAULT",
      actionType: "ARCHIVE_SESSION",
      payloadJson: JSON.stringify(historyRecord),
      retryCount: 0,
      status: "PENDING"
    });
    // Set status to RELAXING to clean remote state
    await queueLiveSync("WIPE", {
      status: "RELAXING",
      lastModifiedTs: nowMs
    });
  });

  return { success: true };
}

// Process single Outbox mutation row (Simulated or triggered)
export async function processDexieOutboxRow(queueId: number): Promise<void> {
  await db.outboxQueue.update(queueId, { status: "SYNCED" });
}

// Clear all data
export async function clearDexieAll(): Promise<void> {
  await db.localActiveSession.clear();
  await db.outboxQueue.clear();
  await db.localHistoryVault.clear();
}

/**
 * Executes a local rollback to adopt the winning server state
 * in case the Lamport Monotonic Guard rejects our optimistic write.
 */
export async function rollbackWebActiveSession(session: any): Promise<void> {
  const localSessions = await db.localActiveSession.toArray();
  const nowMs = getServerTime();

  if (localSessions.length > 0) {
    const current = localSessions[0];
    const totalFocusMs = calculateElapsedFromTimeline(current.timelineJson, "FOCUS", nowMs);

    if (totalFocusMs > 60000) {
      const dateString = new Date(nowMs).toISOString().slice(0, 10);
      const recordId = `vault_rollback_${nowMs}`;

      const historyRecord: LocalHistoryVault = {
        recordId,
        dateString,
        subject: current.tag,
        taskTitle: current.taskTitle,
        startTimeMs: nowMs - totalFocusMs,
        endTimeMs: nowMs,
        totalFocusMs,
        durationFormatted: formatMsToHMS(totalFocusMs),
        startTimeFormatted: new Date(nowMs - totalFocusMs).toLocaleTimeString(),
        endTimeFormatted: new Date(nowMs).toLocaleTimeString(),
        isSyncedToFirestore: 0,
        mode: "POMODORO",
        lastModifiedMs: nowMs
      };

      await db.transaction("rw", [db.localHistoryVault, db.outboxQueue], async () => {
        // Safe-archive locally and in outbox queue
        await db.localHistoryVault.put(historyRecord);
        await db.outboxQueue.add({
          mutationId: `mut_rollback_archive_${nowMs}`,
          createdAtMs: nowMs,
          routingTarget: "FIRESTORE_DIRECT_VAULT",
          actionType: "ARCHIVE_SESSION",
          payloadJson: JSON.stringify(historyRecord),
          retryCount: 0,
          status: "PENDING"
        });
      });
      console.log(`[Rollback Guard] Auto-archived local unarchived active session of ${totalFocusMs}ms.`);
    }
  }

  await db.localActiveSession.clear();
  if (session && session.status !== "IDLE" && session.status !== "RELAXING" && session.sessionId !== "none" && session.session_id !== "none") {
    const sId = session.sessionId || session.session_id || "sess_unknown";
    await db.localActiveSession.put({
      sessionId: sId,
      status: session.status || "IDLE",
      tag: session.currentTag || session.tag || "",
      taskTitle: session.currentTask || session.taskTitle || session.task_title || "",
      timelineJson: session.timelineJson || session.timeline_json || "[]",
      isCurrentLeader: 1
    });
  }
  if (typeof window !== "undefined") {
    window.dispatchEvent(new Event("life_os_sqlite_changed"));
  }
}
