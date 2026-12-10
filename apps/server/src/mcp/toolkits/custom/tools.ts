import {
  IsoDateTime,
  OrchestratorMcpFailure,
  THREAD_NOTE_MAX_LENGTH,
  ThreadId,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { Tool, Toolkit } from "effect/ai";

import * as ThreadNotes from "../../../custom/ThreadNotes.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

// Fork-only (custom/main) tools.
const shared = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ThreadNotes.ThreadNotes,
  ],
};

const NoteResult = Schema.Struct({
  threadId: ThreadId,
  text: Schema.NullOr(Schema.String),
  updatedAt: Schema.NullOr(IsoDateTime),
});

const ThreadNoteReadTool = Tool.make("t3_thread_note_read", {
  ...shared,
  description:
    "Read the user's note on a thread: their reminder of what it is for or waiting on. Omit `threadId` for this thread.",
  parameters: Schema.Struct({ threadId: Schema.optional(ThreadId) }),
  success: NoteResult,
})
  .annotate(Tool.Title, "Read a thread note")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const ThreadNoteWriteTool = Tool.make("t3_thread_note_write", {
  ...shared,
  description:
    "Replace the user's note on a thread, only when they ask (e.g. 'put a summary in the notes'). Keep it short: the goal, where it stands, what it waits on. Read it first to keep what is there. Empty `text` clears it. Omit `threadId` for this thread.",
  parameters: Schema.Struct({
    threadId: Schema.optional(ThreadId),
    text: Schema.String.check(Schema.isMaxLength(THREAD_NOTE_MAX_LENGTH)),
  }),
  success: NoteResult,
})
  .annotate(Tool.Title, "Write a thread note")
  .annotate(Tool.Destructive, true);

export const CustomToolkit = Toolkit.make(ThreadNoteReadTool, ThreadNoteWriteTool);

/** Kept out of upstream's agent context budget so its committed totals never conflict. */
export const CUSTOM_TOOL_NAMES: ReadonlySet<string> = new Set(Object.keys(CustomToolkit.tools));
