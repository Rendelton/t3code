/**
 * Fork-only (custom/main): one free-text note per thread, kept in the fork's own database.
 * Notes sit outside orchestration: no events, no shell field. Clients read a note when they
 * show it, and the web UI and MCP tools write through this service.
 *
 * @module custom/ThreadNotes
 */
import { type ThreadId, type ThreadNote, ThreadNoteError } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as CustomDatabase from "./CustomDatabase.ts";

export class ThreadNotes extends Context.Service<
  ThreadNotes,
  {
    readonly get: (threadId: ThreadId) => Effect.Effect<ThreadNote | null, ThreadNoteError>;
    /** Blank text deletes the note; the result is then null. */
    readonly set: (
      threadId: ThreadId,
      text: string,
    ) => Effect.Effect<ThreadNote | null, ThreadNoteError>;
  }
>()("t3/custom/ThreadNotes") {}

const failure = (message: string) => (cause: unknown) =>
  Effect.logWarning(message, cause).pipe(
    Effect.andThen(Effect.fail(new ThreadNoteError({ message }))),
  );

const make = Effect.gen(function* () {
  const { sql } = yield* CustomDatabase.CustomDatabase;

  const get = Effect.fn("ThreadNotes.get")(function* (threadId: ThreadId) {
    const rows = yield* sql<{ readonly text: string; readonly updatedAt: string }>`
      SELECT text AS "text", updated_at AS "updatedAt"
      FROM thread_notes
      WHERE thread_id = ${threadId}
    `.pipe(Effect.catch(failure("Could not read the thread's note.")));
    const row = rows[0];
    return row === undefined ? null : { threadId, text: row.text, updatedAt: row.updatedAt };
  });

  const set = Effect.fn("ThreadNotes.set")(function* (threadId: ThreadId, text: string) {
    const trimmed = text.trimEnd();
    if (trimmed.trim() === "") {
      yield* sql`DELETE FROM thread_notes WHERE thread_id = ${threadId}`.pipe(
        Effect.catch(failure("Could not clear the thread's note.")),
      );
      return null;
    }
    const updatedAt = DateTime.formatIso(yield* DateTime.now);
    yield* sql`
      INSERT INTO thread_notes (thread_id, text, updated_at)
      VALUES (${threadId}, ${trimmed}, ${updatedAt})
      ON CONFLICT (thread_id) DO UPDATE SET text = excluded.text, updated_at = excluded.updated_at
    `.pipe(Effect.catch(failure("Could not save the thread's note.")));
    return { threadId, text: trimmed, updatedAt };
  });

  return ThreadNotes.of({ get, set });
});

export const layer = Layer.effect(ThreadNotes, make).pipe(Layer.provide(CustomDatabase.layer));
