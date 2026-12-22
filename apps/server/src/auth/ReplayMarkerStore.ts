import * as NodeSqlite from "node:sqlite";

import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";

export class ReplayMarkerStoreError extends Schema.TaggedError<ReplayMarkerStoreError>()(
  "ReplayMarkerStoreError",
  {
    operation: Schema.Literals(["open", "consume", "checkpoint", "prune"]),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Failed to ${this.operation} replay markers.`;
  }
}

export class ReplayMarkerStore extends Context.Service<
  ReplayMarkerStore,
  {
    readonly consume: (keys: readonly string[]) => Effect.Effect<boolean, ReplayMarkerStoreError>;
    readonly checkpoint: Effect.Effect<void, ReplayMarkerStoreError>;
    readonly prune: Effect.Effect<void, ReplayMarkerStoreError>;
  }
>()("t3/auth/ReplayMarkerStore") {}

// Retain the old file lifetime, comfortably beyond both proof windows including clock skew.
const maxAgeMs = Duration.toMillis(Duration.days(1));

// Each proof dirties several pages. Keep them small without checkpointing more often.
const pageBytes = 512;
const journalBytes = 4 * 1024 * 1024;

const encodeKeys = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));

const make = Effect.gen(function* () {
  const { secretsDir } = yield* ServerConfig.ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const filename = path.join(secretsDir, "replay-markers.sqlite");
  yield* fs.makeDirectory(secretsDir, { recursive: true, mode: 0o700 });
  const db = yield* Effect.acquireRelease(
    Effect.try({
      try: () => new NodeSqlite.DatabaseSync(filename),
      catch: (cause) => new ReplayMarkerStoreError({ operation: "open", cause }),
    }),
    (db) => Effect.sync(() => db.close()),
  );
  if ((yield* HostProcess.Platform) !== "win32") yield* fs.chmod(filename, 0o600);
  const { insert, remove } = yield* Effect.try({
    try: () => {
      // NORMAL survives process restarts. An OS crash or power loss can roll back writes since the last checkpoint.
      db.exec(`
        PRAGMA busy_timeout = 5000;
        PRAGMA page_size = ${pageBytes};
        PRAGMA journal_mode = WAL;
        PRAGMA wal_autocheckpoint = ${journalBytes / pageBytes};
        PRAGMA synchronous = NORMAL;
        PRAGMA checkpoint_fullfsync = ON;
        PRAGMA journal_size_limit = ${journalBytes};
        CREATE TABLE IF NOT EXISTS replay_markers (
          marker_key TEXT PRIMARY KEY,
          expires_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS replay_markers_expiry ON replay_markers(expires_at_ms);
      `);
      return {
        insert: db.prepare(`
          INSERT OR IGNORE INTO replay_markers (marker_key, expires_at_ms)
          SELECT value, ? FROM json_each(?)
        `),
        remove: db.prepare("DELETE FROM replay_markers WHERE expires_at_ms <= ?"),
      };
    },
    catch: (cause) => new ReplayMarkerStoreError({ operation: "open", cause }),
  });

  const consume = Effect.fn("ReplayMarkerStore.consume")(function* (keys: readonly string[]) {
    const now = yield* Clock.currentTimeMillis;
    // A conflicting jti must still consume the fresh nonce and vice versa, in one commit.
    return yield* Effect.try({
      try: () => insert.run(now + maxAgeMs, encodeKeys(keys)).changes === keys.length,
      catch: (cause) => new ReplayMarkerStoreError({ operation: "consume", cause }),
    });
  });
  const prune = Effect.fn("ReplayMarkerStore.prune")(function* () {
    const now = yield* Clock.currentTimeMillis;
    const result = yield* Effect.try({
      try: () => remove.run(now),
      catch: (cause) => new ReplayMarkerStoreError({ operation: "prune", cause }),
    });
    yield* Effect.annotateCurrentSpan("replay_markers.removed", Number(result.changes));
  });
  const checkpoint = Effect.try({
    try: () => {
      const result = db.prepare("PRAGMA wal_checkpoint(TRUNCATE)").get();
      if (result?.busy !== 0 || result.log !== 0) {
        throw new Error("Replay marker WAL checkpoint did not complete.");
      }
    },
    catch: (cause) => new ReplayMarkerStoreError({ operation: "checkpoint", cause }),
  });
  return ReplayMarkerStore.of({ consume, checkpoint, prune: prune() });
});

export const layer = Layer.effect(ReplayMarkerStore, make);
