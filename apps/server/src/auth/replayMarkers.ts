import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";

import * as ServerConfig from "../config.ts";
import { forkParked } from "../serverActivation.ts";
import * as ReplayMarkerStore from "./ReplayMarkerStore.ts";

export const prefixes = {
  dpop: "dpop-proof-",
  mintJti: "cloud-mint-jti-",
  mintNonce: "cloud-mint-nonce-",
  healthJti: "cloud-health-jti-",
  healthNonce: "cloud-health-nonce-",
} as const;

const importLegacyMarkers = Effect.fn("replayMarkers.importLegacy")(function* () {
  const store = yield* ReplayMarkerStore.ReplayMarkerStore;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { secretsDir } = yield* ServerConfig.ServerConfig;
  const allowed = Object.values(prefixes);
  const files = (yield* fs.readDirectory(secretsDir)).filter(
    (name) => name.endsWith(".bin") && allowed.some((prefix) => name.startsWith(prefix)),
  );
  if (files.length === 0) return Effect.void;

  // Only the server owns these files. CLI auth can run alongside a server that still uses them.
  yield* store.consume(files.map((name) => name.slice(0, -".bin".length)));
  const cleanup = Effect.forEach(
    files,
    (name) =>
      fs
        .remove(path.join(secretsDir, name), { force: true })
        .pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Failed to remove legacy replay marker", { cause }),
          ),
        ),
    { discard: true },
  );
  return store.checkpoint.pipe(
    Effect.andThen(cleanup),
    Effect.catch((cause) =>
      Effect.logWarning("Keeping legacy replay markers until the next startup", { cause }),
    ),
  );
});

export const layerMaintenance = Layer.effectDiscard(
  Effect.gen(function* () {
    const store = yield* ReplayMarkerStore.ReplayMarkerStore;
    const cleanup = yield* importLegacyMarkers();
    const prune = store.prune.pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Failed to prune expired replay markers", { cause }),
      ),
      Effect.repeat(Schedule.spaced(Duration.hours(1))),
    );
    yield* forkParked(Effect.andThen(cleanup, prune));
  }),
);
