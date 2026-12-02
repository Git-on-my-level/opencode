import { describe, expect, test } from "bun:test"
import { Database as Native } from "bun:sqlite"
import { Cause, Effect, Exit, Fiber, Schema } from "effect"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { StorageRetry } from "@opencode/core/database/storage-retry"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Event } from "@opencode/schema/event"
import { EventTable } from "@opencode/core/event/sql"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { eq } from "drizzle-orm"
import { testEffect } from "./lib/effect"
import { StorageFault } from "./lib/storage-fault"

const disk = StorageFault.make()
const it = testEffect(
  AppNodeBuilder.build(LayerNode.group([Database.node, Bus.node]), [
    Database.node.replace(disk.node),
    Bus.node.replace(Bus.configured({ persist: true })),
  ]),
)

const Noted = Bus.durable({
  type: "test.storage.noted",
  durable: { version: 1, aggregate: "id" },
  schema: { id: Schema.String, text: Schema.String },
})

const stored = (id: string) =>
  Effect.gen(function* () {
    const { db } = yield* Database.Service
    return yield* db.select().from(EventTable).where(eq(EventTable.aggregate_id, id)).all().pipe(Effect.orDie)
  })

describe("StorageRetry", () => {
  test("retries only SQLite lock conflicts", () => {
    const native = new Native(":memory:")
    native.run("CREATE TABLE once (id INTEGER PRIMARY KEY)")
    native.run("INSERT INTO once (id) VALUES (1)")
    let constraint: unknown
    try {
      native.run("INSERT INTO once (id) VALUES (1)")
    } catch (cause) {
      constraint = cause
    }
    native.close()
    const busy = Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" })
    const lockedSnapshot = Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY_SNAPSHOT" })

    expect(StorageRetry.isTransient(Cause.die(busy))).toBe(true)
    expect(StorageRetry.isTransient(Cause.fail(lockedSnapshot))).toBe(true)
    expect(StorageRetry.isTransient(Object.assign(new Error("locked"), { code: "ERR_SQLITE_ERROR", errcode: 6 }))).toBe(
      true,
    )
    expect(StorageRetry.isTransient(Cause.die(constraint))).toBe(false)
    expect(StorageRetry.isTransient(Cause.combine(Cause.die(busy), Cause.interrupt()))).toBe(false)
  })

  it.effect("a durable publish waits out BEGIN IMMEDIATE contention and commits once", () =>
    Effect.gen(function* () {
      const bus = yield* Bus.Service
      yield* disk.lock
      const publishing = yield* bus.publish(Noted, { id: "agg_single", text: "kept" }).pipe(Effect.forkScoped)
      const batching = yield* bus
        .publishAll([
          [Noted, { id: "agg_batch", text: "first" }],
          [Noted, { id: "agg_batch", text: "second" }],
        ])
        .pipe(Effect.forkScoped)

      yield* StorageFault.elapse(10_000)
      expect(publishing.pollUnsafe()).toBeUndefined()
      expect(batching.pollUnsafe()).toBeUndefined()
      expect(yield* stored("agg_single")).toEqual([])
      expect(yield* disk.failures).toBeGreaterThan(2)

      yield* disk.free
      yield* StorageFault.elapse(3_000)
      expect((yield* Fiber.join(publishing)).durable?.seq).toBe(Event.Seq.make(0))
      expect((yield* Fiber.join(batching)).map((event) => event.durable?.seq)).toEqual([
        Event.Seq.make(0),
        Event.Seq.make(1),
      ])
      expect((yield* stored("agg_single")).map((row) => row.data)).toEqual([{ id: "agg_single", text: "kept" }])
      expect((yield* stored("agg_batch")).map((row) => row.seq)).toEqual([0, 1])
    }),
  )

  it.effect("an autocommit statement waits out a competing write lock", () =>
    Effect.gen(function* () {
      const { db } = yield* Database.Service
      yield* db.run("CREATE TABLE autocommit_probe (value TEXT NOT NULL)")
      yield* disk.lock
      const writing = yield* db.run("INSERT INTO autocommit_probe (value) VALUES ('kept once')").pipe(Effect.forkScoped)

      yield* StorageFault.elapse(10_000)
      expect(writing.pollUnsafe()).toBeUndefined()
      expect(yield* db.all("SELECT value FROM autocommit_probe")).toEqual([])
      yield* disk.free
      yield* StorageFault.elapse(3_000)
      yield* Fiber.join(writing)
      expect(yield* db.all("SELECT value FROM autocommit_probe")).toEqual([{ value: "kept once" }])
    }),
  )

  it.effect("remove waits out a competing writer before deleting an aggregate's events", () =>
    Effect.gen(function* () {
      const bus = yield* Bus.Service
      yield* bus.publish(Noted, { id: "agg_remove", text: "kept" })
      yield* disk.lock
      const removing = yield* bus.remove("agg_remove").pipe(Effect.forkScoped)

      yield* StorageFault.elapse(10_000)
      expect(removing.pollUnsafe()).toBeUndefined()
      expect((yield* stored("agg_remove")).map((row) => row.seq)).toEqual([0])
      expect(yield* disk.failures).toBeGreaterThan(2)

      yield* disk.free
      yield* StorageFault.elapse(3_000)
      yield* Fiber.join(removing)
      expect(yield* stored("agg_remove")).toEqual([])
    }),
  )

  it.effect("a lock that outlasts the retry window fails without committing an event", () =>
    Effect.gen(function* () {
      const bus = yield* Bus.Service
      yield* disk.lock
      const publishing = yield* bus
        .publish(Noted, { id: "agg_lost", text: "not committed" })
        .pipe(Effect.exit, Effect.forkScoped)

      yield* StorageFault.elapse(40_000)
      const exit = yield* Fiber.join(publishing)
      expect(Exit.isFailure(exit) && StorageRetry.isTransient(exit.cause)).toBe(true)
      yield* disk.free
      expect(yield* stored("agg_lost")).toEqual([])
    }),
  )
})