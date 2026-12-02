import { Database as Native, type SQLQueryBindings } from "bun:sqlite"
import { Context, Effect, Fiber, identity, Layer, Scope, Semaphore, Stream } from "effect"
import { Reactivity } from "effect/reactivity"
import { SqlClient, Statement } from "effect/sql"
import type { Connection } from "effect/sql/SqlConnection"
import { classifySqliteError, SqlError } from "effect/sql/SqlError"
import { TestClock } from "effect/testing"
import { Database } from "@opencode/core/database/database"

const busyError = new SqlError({
  reason: classifySqliteError(Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" }), {
    message: "Failed to execute statement",
    operation: "execute",
  }),
})

/** A real SQLite database whose immediate BEGIN fails like a competing writer holding the lock. */
export function make() {
  const state = { locked: false, failures: 0 }
  const fail = () => {
    state.failures++
    return Effect.fail(busyError)
  }

  const client = Layer.effect(
    SqlClient.SqlClient,
    Effect.gen(function* () {
      const native = new Native(":memory:")
      yield* Effect.addFinalizer(() => Effect.sync(() => native.close()))
      state.locked = false
      state.failures = 0
      const execute =
        <A>(read: (statement: ReturnType<Native["query"]>, params: SQLQueryBindings[]) => A) =>
        (query: string, params: ReadonlyArray<unknown> = []) =>
          Effect.withFiber<A, SqlError>((fiber) => {
            if (
              state.locked &&
              (/^\s*begin\s+immediate\b/i.test(query) ||
                /^\s*commit\b/i.test(query) ||
                (!native.inTransaction && /^\s*(insert|update|delete|replace)\b/i.test(query)))
            )
              return fail()
            const statement = native.query(query)
            // @ts-ignore bun-types is missing the safeIntegers method
            statement.safeIntegers(Context.get(fiber.context, SqlClient.SafeIntegers))
            try {
              return Effect.succeed(read(statement, params as SQLQueryBindings[]))
            } catch (cause) {
              return Effect.fail(
                new SqlError({
                  reason: classifySqliteError(cause, { message: "Failed to execute statement", operation: "execute" }),
                }),
              )
            }
          })
      const all = (query: string, params: ReadonlyArray<unknown> = []) =>
        execute((statement, bound) => (statement.all(...bound) ?? []) as Array<Record<string, unknown>>)(query, params)
      const values = (query: string, params: ReadonlyArray<unknown> = []) =>
        execute((statement, bound) => (statement.values(...bound) ?? []) as Array<unknown[]>)(query, params)
      const connection = identity<Connection>({
        execute: (query, params, transformRows) =>
          transformRows ? Effect.map(all(query, params), transformRows) : all(query, params),
        executeRaw: (query, params) => all(query, params),
        executeValues: (query, params) => values(query, params),
        executeValuesUnprepared: (query, params) => values(query, params),
        executeUnprepared: (query, params, transformRows) =>
          transformRows ? Effect.map(all(query, params), transformRows) : all(query, params),
        executeStream: () => Stream.die("executeStream not implemented"),
      })
      const semaphore = yield* Semaphore.make(1)
      const transactionAcquirer = Effect.uninterruptibleMask((restore) => {
        const fiber = Fiber.getCurrent()!
        const scope = Context.getUnsafe(fiber.context, Scope.Scope)
        return Effect.as(
          Effect.tap(restore(semaphore.take(1)), () => Scope.addFinalizer(scope, semaphore.release(1))),
          connection,
        )
      })
      return yield* SqlClient.make({
        acquirer: semaphore.withPermits(1)(Effect.succeed(connection)),
        driver: "sqlite-bun",
        compiler: Statement.makeCompilerSqlite(),
        transactionAcquirer,
        spanAttributes: [["db.system.name", "sqlite"]],
      })
    }),
  ).pipe(Layer.provide(Reactivity.layer))

  return {
    node: Database.configuredClient(client),
    /** Immediate transaction starts fail until `free`. */
    lock: Effect.sync(() => {
      state.locked = true
    }),
    free: Effect.sync(() => {
      state.locked = false
    }),
    die: Effect.die(busyError),
    failures: Effect.sync(() => state.failures),
  }
}

/** Moves TestClock time forward while allowing lock retries to reschedule. */
export const elapse = Effect.fnUntraced(function* (millis: number) {
  for (let elapsed = 0; elapsed < millis; elapsed += 500) {
    yield* Effect.yieldNow
    yield* TestClock.adjust("500 millis")
  }
  yield* Effect.yieldNow
})

export * as StorageFault from "./storage-fault"