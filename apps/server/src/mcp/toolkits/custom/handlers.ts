import { OrchestratorMcpFailure, type ThreadNote } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ThreadNotes from "../../../custom/ThreadNotes.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { readThread } from "../../threadAccess.ts";
import { CustomToolkit } from "./tools.ts";

const toResult = (threadId: ThreadNote["threadId"], note: ThreadNote | null) => ({
  threadId,
  text: note?.text ?? null,
  updatedAt: note?.updatedAt ?? null,
});

const noteFailure = (error: { readonly message: string }) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });

export const layer = McpToolAccess.toLayer(CustomToolkit, {
  t3_thread_note_read: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const { projection } = yield* readThread(input.threadId);
      const notes = yield* ThreadNotes.ThreadNotes;
      const threadId = projection.thread.id;
      return toResult(threadId, yield* notes.get(threadId).pipe(Effect.mapError(noteFailure)));
    }),
  ),
  t3_thread_note_write: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const { projection } = yield* readThread(input.threadId);
        const notes = yield* ThreadNotes.ThreadNotes;
        const threadId = projection.thread.id;
        return toResult(
          threadId,
          yield* notes.set(threadId, input.text).pipe(Effect.mapError(noteFailure)),
        );
      }),
  ),
});
