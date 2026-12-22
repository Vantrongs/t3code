import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";

export const prefixes = {
  dpop: "dpop-proof-",
  mintJti: "cloud-mint-jti-",
  mintNonce: "cloud-mint-nonce-",
  healthJti: "cloud-health-jti-",
  healthNonce: "cloud-health-nonce-",
} as const;

export const migrateLegacyMarkers = Effect.fn("replayMarkers.migrateLegacy")(function* <E>(
  consume: (keys: readonly string[]) => Effect.Effect<boolean, E>,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { secretsDir } = yield* ServerConfig.ServerConfig;
  const allowed = Object.values(prefixes);
  const files = (yield* fs.readDirectory(secretsDir)).filter(
    (name) => name.endsWith(".bin") && allowed.some((prefix) => name.startsWith(prefix)),
  );
  if (files.length === 0) return Effect.void;

  // Commit before serving proofs. Deleting the old files can wait until activation.
  yield* consume(files.map((name) => name.slice(0, -".bin".length)));
  return Effect.forEach(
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
});
