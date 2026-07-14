import { database } from "./firebase";
import { ref, onValue } from "firebase/database";

let serverTimeOffsetMs = 0;

if (typeof window !== "undefined") {
  const cached = localStorage.getItem("firebase_server_time_offset");
  if (cached) {
    serverTimeOffsetMs = Number(cached);
  }
}

if (typeof window !== "undefined" && database) {
  try {
    const offsetRef = ref(database, ".info/serverTimeOffset");
    onValue(offsetRef, (snapshot) => {
      const val = snapshot.val();
      if (typeof val === "number") {
        serverTimeOffsetMs = val;
        localStorage.setItem("firebase_server_time_offset", String(val));
        console.log("[TimeEngine] NTP universal time offset synced:", serverTimeOffsetMs, "ms");
      }
    }, (error) => {
      console.warn("[TimeEngine] serverTimeOffset subscription error:", error);
    });
  } catch (err) {
    console.warn("[TimeEngine] Failed to initialize serverTimeOffset listener:", err);
  }
}

export function getUniversalTimeMs(): number {
  return Date.now() + serverTimeOffsetMs;
}

export function getServerTime(): number {
  return getUniversalTimeMs();
}

export function calculateElapsedFromTimeline(
  timelineJson: string | null | undefined,
  targetType: "FOCUS" | "BREAK" = "FOCUS",
  nowMs: number = Date.now()
): number {
  if (!timelineJson) return 0;
  try {
    const events: { id?: string; event: string; tsMs: number }[] = JSON.parse(timelineJson);
    if (!Array.isArray(events) || events.length === 0) return 0;

    const sortedEvents = [...events].sort((a, b) => a.tsMs - b.tsMs);

    let totalFocusMs = 0;
    let totalBreakMs = 0;

    let focusStart: number | null = null;
    let breakStart: number | null = null;

    for (const evt of sortedEvents) {
      const type = evt.event.toLowerCase();
      
      if (type === "start" || type === "resume") {
        if (focusStart === null) {
          focusStart = evt.tsMs;
        }
        if (breakStart !== null) {
          totalBreakMs += Math.max(0, evt.tsMs - breakStart);
          breakStart = null;
        }
      } else if (type === "pause" || type === "switch" || type === "break_start") {
        if (focusStart !== null) {
          totalFocusMs += Math.max(0, evt.tsMs - focusStart);
          focusStart = null;
        }
        if (type === "break_start") {
          if (breakStart === null) {
            breakStart = evt.tsMs;
          }
        }
      } else if (type === "break_end") {
        if (breakStart !== null) {
          totalBreakMs += Math.max(0, evt.tsMs - breakStart);
          breakStart = null;
        }
      }
    }

    if (focusStart !== null) {
      totalFocusMs += Math.max(0, nowMs - focusStart);
    }
    if (breakStart !== null) {
      totalBreakMs += Math.max(0, nowMs - breakStart);
    }

    return targetType === "FOCUS" ? totalFocusMs : totalBreakMs;
  } catch (err) {
    console.error("Error parsing timelineJson in timeEngine:", err);
    return 0;
  }
}

export function getStartOfDayMs(): number {
  const d = new Date();
  d.setHours(0, 0, 0, 0);
  return d.getTime();
}
