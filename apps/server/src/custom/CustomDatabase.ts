/**
 * Fork-only (custom/main): `custom.sqlite`, beside upstream's `statev2.sqlite`, with its own
 * migration ledger. Upstream's migrator skips ids at or below the highest recorded, so a fork
 * migration in upstream's ledger would silently skip upstream's next one.
 */
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Migrator from "effect/sql/Migrator";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";

// Append only: ids are recorded in this file's own ledger, `custom_migrations`.
const migrations: Record<string, Effect.Effect<void, unknown, SqlClient.SqlClient>> = {
  "1_ThreadNotes": Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`
      CREATE TABLE IF NOT EXISTS thread_notes (
        thread_id TEXT PRIMARY KEY,
        text TEXT NOT NULL,
        updated_at TEXT NOT NULL
      ) WITHOUT ROWID
    `;
  }),
};

export class CustomDatabase extends Context.Service<
  CustomDatabase,
  { readonly sql: SqlClient.SqlClient }
>()("t3/custom/CustomDatabase") {}

export const layer = Layer.effect(
  CustomDatabase,
  Effect.gen(function* () {
    const { stateDir } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fs.makeDirectory(stateDir, { recursive: true });
    const filename = path.join(stateDir, "custom.sqlite");
    const context = yield* Layer.build(
      NodeSqliteClient.layer({
        filename,
        spanAttributes: { "db.name": "custom.sqlite", "service.name": "t3code-server" },
      }),
    );
    const sql = Context.get(context, SqlClient.SqlClient);
    yield* Effect.gen(function* () {
      yield* sql`PRAGMA busy_timeout = 5000;`;
      yield* sql`PRAGMA journal_mode = WAL;`;
      yield* sql`PRAGMA synchronous = NORMAL;`;
      yield* Migrator.make({})({
        loader: Migrator.fromRecord(migrations),
        table: "custom_migrations",
      });
    }).pipe(Effect.provideService(SqlClient.SqlClient, sql));
    return CustomDatabase.of({ sql });
  }).pipe(Effect.withSpan("CustomDatabase.open")),
);
