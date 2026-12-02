export * as StorageRetry from "./storage-retry.js"

import { Cause, Effect, Schedule } from "effect"

// SQLite clears these once the competing transaction finishes. A busy BEGIN or COMMIT
// leaves no committed transaction behind, so replaying the whole atomic effect is safe.
const TRANSIENT_CODES = ["SQLITE_BUSY", "SQLITE_LOCKED"]
const TRANSIENT_PRIMARY_CODES = new Set([5, 6])

/** Retry a failed durable write for a short window instead of killing an otherwise healthy turn. */
export const write = Schedule.min([Schedule.exponential("100 millis"), Schedule.spaced("2 seconds")]).pipe(
  Schedule.upTo({ duration: "30 seconds" }),
)

/** Terminal records have no later producer, so their retry and shutdown policy is deliberately longer. */
export const settlement = Schedule.min([Schedule.exponential("1 second"), Schedule.spaced("10 seconds")]).pipe(
  Schedule.upTo({ duration: "15 minutes" }),
)

/** Whether a failure or Cause is a SQLite lock conflict that can clear without intervention. */
export function isTransient(cause: unknown): boolean {
  return transient(cause, 0) !== undefined
}

/** Reruns an atomic storage effect only while every failure is a retryable lock conflict. */
export const retry =
  (schedule: Schedule.Schedule<unknown, Cause.Cause<unknown>> = write) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.sandbox,
      Effect.retry({ schedule, while: isTransient }),
      Effect.catch(Effect.failCause),
    )

function transient(value: unknown, depth: number): object | undefined {
  if (depth > 8 || typeof value !== "object" || value === null) return undefined
  if (Cause.isCause(value)) {
    if (Cause.hasInterrupts(value) || value.reasons.length === 0) return undefined
    let match: object | undefined
    for (const reason of value.reasons) {
      const found = transient(reasonValue(reason), depth + 1)
      if (!found) return undefined
      match ??= found
    }
    return match
  }
  const code = sqliteCode(value)
  if (code !== undefined) return code ? value : undefined
  return "cause" in value ? transient(value.cause, depth + 1) : undefined
}

function reasonValue(reason: Cause.Reason<unknown>) {
  if (Cause.isFailReason(reason)) return reason.error
  if (Cause.isDieReason(reason)) return reason.defect
  return undefined
}

// Bun reports `code: "SQLITE_BUSY"`; node:sqlite uses a numeric `errcode`.
function sqliteCode(value: object) {
  const code = "code" in value ? value.code : undefined
  if (typeof code === "string" && code.startsWith("SQLITE_"))
    return TRANSIENT_CODES.some((prefix) => code === prefix || code.startsWith(`${prefix}_`))
  const errcode = "errcode" in value ? value.errcode : undefined
  if (code === "ERR_SQLITE_ERROR" && typeof errcode === "number") return TRANSIENT_PRIMARY_CODES.has(errcode & 0xff)
  return undefined
}