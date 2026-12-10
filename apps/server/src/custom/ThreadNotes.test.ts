import * as NodeServices from "@effect/platform-node/NodeServices";
import { ThreadId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import * as CustomDatabase from "./CustomDatabase.ts";
import * as ThreadNotes from "./ThreadNotes.ts";

const layer = Layer.mergeAll(ThreadNotes.layer, CustomDatabase.layer).pipe(
  Layer.provideMerge(
    ServerConfig.layerTest(process.cwd(), { prefix: "t3code-thread-notes-test-" }),
  ),
  Layer.provideMerge(NodeServices.layer),
);

it.effect("keeps notes in custom.sqlite with its own migration ledger", () =>
  Effect.gen(function* () {
    const notes = yield* ThreadNotes.ThreadNotes;
    const threadId = ThreadId.make("thread-1");

    assert.isNull(yield* notes.get(threadId));
    const saved = yield* notes.set(threadId, "Waiting on review.\n\n");
    assert.strictEqual(saved?.text, "Waiting on review.");
    assert.strictEqual((yield* notes.get(threadId))?.text, "Waiting on review.");
    yield* notes.set(threadId, "Next: retest on phone.");
    assert.strictEqual((yield* notes.get(threadId))?.text, "Next: retest on phone.");
    assert.isNull(yield* notes.set(threadId, "  \n"));
    assert.isNull(yield* notes.get(threadId));

    const { stateDir } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    assert.isTrue(yield* fs.exists(path.join(stateDir, "custom.sqlite")));
    const { sql } = yield* CustomDatabase.CustomDatabase;
    const ledger = yield* sql<{ readonly name: string }>`SELECT name FROM custom_migrations`;
    assert.deepEqual(
      ledger.map((row) => row.name),
      ["ThreadNotes"],
    );
  }).pipe(Effect.provide(layer)),
);
