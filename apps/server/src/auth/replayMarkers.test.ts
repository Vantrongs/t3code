import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import { migrateLegacyMarkers } from "./replayMarkers.ts";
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
  it.effect("imports legacy markers before removing only their files", () =>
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
      const cleanup = yield* migrateLegacyMarkers(store.consume);
      for (const name of markers) assert.isFalse(yield* store.consume([name]));
      yield* cleanup;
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
