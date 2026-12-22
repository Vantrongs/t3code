import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as ReplayMarkerStore from "./ReplayMarkerStore.ts";

const openStore = Layer.build(ReplayMarkerStore.layer).pipe(
  Effect.map(Context.get(ReplayMarkerStore.ReplayMarkerStore)),
);

it.effect("shares consumption between handles and retains it across restart until pruning", () =>
  Effect.gen(function* () {
    yield* Effect.scoped(
      Effect.gen(function* () {
        const first = yield* openStore;
        const second = yield* openStore;
        assert.notStrictEqual(first, second);
        const results = yield* Effect.all([first.consume(["key"]), second.consume(["key"])], {
          concurrency: "unbounded",
        });
        assert.sameMembers(results, [true, false]);
      }),
    );

    const { secretsDir } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    assert.deepEqual(yield* fs.readDirectory(secretsDir), ["replay-markers.sqlite"]);
    const reopened = yield* openStore;
    if ((yield* HostProcess.Platform) !== "win32") {
      assert.equal((yield* fs.stat(secretsDir)).mode & 0o777, 0o700);
      for (const suffix of ["", "-wal", "-shm"]) {
        const file = yield* fs.stat(path.join(secretsDir, `replay-markers.sqlite${suffix}`));
        assert.equal(file.mode & 0o777, 0o600);
      }
    }
    yield* TestClock.adjust("1 minute");
    assert.isTrue(yield* reopened.consume(["recent"]));
    yield* reopened.prune;
    assert.isFalse(yield* reopened.consume(["key"]));
    yield* TestClock.setTime(24 * 60 * 60 * 1_000);
    yield* reopened.prune;
    assert.isTrue(yield* reopened.consume(["key"]));
    assert.isFalse(yield* reopened.consume(["recent"]));
  }).pipe(
    Effect.scoped,
    Effect.provide(
      ServerConfig.layerTest("/", { prefix: "t3-replay-store-" }).pipe(
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
  ),
);
