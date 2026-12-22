import * as NodeSqlite from "node:sqlite";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import { checkRequestDpopProof } from "./dpop.ts";
import { makeDpopKey } from "./dpop.testkit.ts";
import * as ReplayMarkerStore from "./ReplayMarkerStore.ts";

it.effect("distinguishes a replay from a failure to record a DPoP proof", () =>
  Effect.gen(function* () {
    const url = "http://127.0.0.1/api/auth/session";
    const request = HttpServerRequest.fromWeb(new Request(url, { headers: { host: "127.0.0.1" } }));
    const key = makeDpopKey();
    const check = () =>
      checkRequestDpopProof({
        request,
        proof: key.sign({ method: "GET", url, token: "", iat: 0 }),
      });
    const first = yield* check();
    yield* first.consume;
    expect(yield* first.consume.pipe(Effect.flip)).toMatchObject({
      _tag: "ServerAuthInvalidCredentialError",
      dpopFailureReason: "replay",
    });

    const { secretsDir } = yield* ServerConfig.ServerConfig;
    const path = yield* Path.Path;
    using db = new NodeSqlite.DatabaseSync(path.join(secretsDir, "replay-markers.sqlite"));
    db.exec("DROP TABLE replay_markers");
    const next = yield* check();
    expect((yield* next.consume.pipe(Effect.flip))._tag).toBe(
      "ServerAuthDpopReplayStateRecordError",
    );
  }).pipe(
    Effect.provide(
      ReplayMarkerStore.layer.pipe(
        Layer.provideMerge(ServerConfig.layerTest("/", { prefix: "t3-dpop-test-" })),
        Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
  ),
);
