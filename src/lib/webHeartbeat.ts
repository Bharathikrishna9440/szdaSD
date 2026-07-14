import { db } from "./dexie_db";
import { publishWebPresenceCard } from "./webPresence";
import { auth } from "./firebase";
import { calculateElapsedFromTimeline } from "./timeEngine";

let heartbeatInterval: any = null;

/**
 * THE 60-SECOND HEARTBEAT
 * Pulses presence card update every minute based on current event-sourced session timeline.
 */
export function startWebHeartbeatLoop(): void {
  if (typeof window === "undefined") return;
  if (heartbeatInterval) clearInterval(heartbeatInterval);

  let lastPulseDate = new Date().toISOString().split("T")[0];

  heartbeatInterval = window.setInterval(async () => {
    // Sync only if online, authenticated, and sync is not disabled
    if (!navigator.onLine || !auth.currentUser) return;
    if (localStorage.getItem("life_os_offline_mode_active") === "true") return;

    // Read active session from Dexie IndexedDB
    const session = await db.localActiveSession.toCollection().first();
    if (!session || session.status !== "FOCUSING") return;

    const nowMs = Date.now();
    const currentDate = new Date().toISOString().split("T")[0];

    const currentSessionElapsedMs = calculateElapsedFromTimeline(session.timelineJson);

    // Calculate total focus time for today to update public presence card
    let todaySavedFocusMsFromHistory = 0;
    try {
      const records = await db.localHistoryVault.toArray();
      todaySavedFocusMsFromHistory = records
        .filter(rec => rec.dateString === currentDate)
        .reduce((sum, r) => sum + r.totalFocusMs, 0);
    } catch (err) {
      console.warn("Heartbeat failed to query localHistoryVault:", err);
    }

    const todaySavedFocusMs = todaySavedFocusMsFromHistory + currentSessionElapsedMs;
    
    // 1. Update public presence card with new base total and reset timestamp anchor to right now
    await publishWebPresenceCard("FOCUSING", session.tag, todaySavedFocusMs, nowMs);
    lastPulseDate = currentDate;
  }, 60000);
}
