import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import { ServerActivation } from "../serverActivation.ts";
import * as EnvironmentAuth from "./EnvironmentAuth.ts";
import * as ReplayMarkers from "./replayMarkers.ts";
import * as ReplayMarkerStore from "./ReplayMarkerStore.ts";
import * as ServerSecretStore from "./ServerSecretStore.ts";

const REAL_SECRET_NAMES = [
  "server-signing-key",
  "asset-access-signing-key",
  "cloud-cli-oauth-token",
  "cloud-cli-desired-link",
  "cloud-link-ed25519-key-pair",
  "cloud-link-ed25519-private-key",
  "cloud-link-ed25519-public-key",
  "cloud-mint-ed25519-public-key",
  "cloud-endpoint-runtime-config",
  "cloud-endpoint-confirmed-origin",
  "cloud-linked-user-id",
  "cloud-relay-url",
  "cloud-relay-issuer",
  "cloud-relay-environment-credential",
  "cloud-publish-agent-activity",
  "provider-env-Y29kZXg-T1BFTkFJX0FQSV9LRVk",
  "provider-auth-0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0",
  "usage-limit-source-aHVi",
];

it.layer(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))("replayMarkers", (it) => {
  it.effect("leaves legacy markers for the running server when CLI auth opens", () =>
    Effect.gen(function* () {
      const secrets = yield* ServerSecretStore.ServerSecretStore;
      const name = "dpop-proof-cli";
      yield* secrets.create(name, Uint8Array.of(1));
      yield* EnvironmentAuth.EnvironmentAuth.use((auth) => auth.listSessions()).pipe(
        Effect.provide(EnvironmentAuth.layerRuntime),
      );
      assert.deepEqual(yield* secrets.get(name), Option.some(Uint8Array.of(1)));
    }).pipe(
      Effect.provide(
        ServerSecretStore.layer.pipe(
          Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-replay-cli-" })),
        ),
      ),
    ),
  );

  it.effect.each([
    { action: "removes", checkpoint: "succeeds" },
    { action: "keeps", checkpoint: "fails" },
  ] as const)(
    "imports legacy markers before activation and $action their files when the checkpoint $checkpoint",
    ({ checkpoint }) =>
      Effect.gen(function* () {
        const secretStore = yield* ServerSecretStore.ServerSecretStore;
        const { secretsDir } = yield* ServerConfig.ServerConfig;
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const store = yield* ReplayMarkerStore.ReplayMarkerStore;
        const markers = [
          "dpop-proof-old",
          "cloud-mint-jti-old",
          "cloud-mint-nonce-old",
          "cloud-health-jti-old",
          "cloud-health-nonce-old",
        ];
        for (const name of [...markers, ...REAL_SECRET_NAMES]) {
          yield* secretStore.create(name, Uint8Array.of(1));
        }
        const pending = "dpop-proof-pending.bin.0000.tmp";
        yield* fileSystem.writeFile(path.join(secretsDir, pending), Uint8Array.of(1));
        const activation = yield* Deferred.make<void>();
        const pruned = yield* Deferred.make<void>();
        let filesAtCheckpoint: string[] = [];
        yield* Layer.build(ReplayMarkers.layerMaintenance).pipe(
          Effect.provideService(ServerActivation, Deferred.await(activation)),
          Effect.provideService(ReplayMarkerStore.ReplayMarkerStore, {
            ...store,
            checkpoint: Effect.gen(function* () {
              filesAtCheckpoint = yield* fileSystem.readDirectory(secretsDir).pipe(Effect.orDie);
              if (checkpoint === "fails") {
                return yield* new ReplayMarkerStore.ReplayMarkerStoreError({
                  operation: "checkpoint",
                  cause: new Error("Database is busy"),
                });
              }
              yield* store.checkpoint;
            }),
            prune: store.prune.pipe(Effect.tap(() => Deferred.succeed(pruned, undefined))),
          }),
        );
        for (const name of markers) {
          assert.isFalse(yield* store.consume([name]));
          assert.isTrue(Option.isSome(yield* secretStore.get(name)));
        }
        const wal = path.join(secretsDir, "replay-markers.sqlite-wal");
        assert.isTrue((yield* fileSystem.stat(wal)).size > 0n);
        assert.isEmpty(filesAtCheckpoint);
        yield* Deferred.succeed(activation, undefined);
        yield* Deferred.await(pruned);
        assert.includeMembers(
          filesAtCheckpoint,
          markers.map((name) => `${name}.bin`),
        );
        if (checkpoint === "fails") {
          for (const name of markers) {
            assert.deepEqual(yield* secretStore.get(name), Option.some(Uint8Array.of(1)));
          }
          return;
        }
        assert.equal((yield* fileSystem.stat(wal)).size, 0n);
        const remaining = (yield* fileSystem.readDirectory(secretsDir)).filter(
          (name) => !name.startsWith("replay-markers.sqlite"),
        );
        assert.deepStrictEqual(
          remaining.toSorted(),
          [...REAL_SECRET_NAMES.map((name) => `${name}.bin`), pending].toSorted(),
        );
      }).pipe(
        Effect.provide(
          Layer.merge(ServerSecretStore.layer, ReplayMarkerStore.layer).pipe(
            Layer.provideMerge(
              ServerConfig.layerTest(process.cwd(), { prefix: "t3-replay-markers-test-" }),
            ),
          ),
        ),
      ),
  );
});
