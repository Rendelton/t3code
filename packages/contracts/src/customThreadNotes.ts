/**
 * Fork-only (custom/main): a free-text note per thread, stored outside orchestration in the
 * fork's own database so upstream syncs never touch it.
 *
 * @module customThreadNotes
 */
import * as Schema from "effect/Schema";
import * as Rpc from "effect/rpc/Rpc";

import { EnvironmentAuthorizationError } from "./auth.ts";
import { IsoDateTime, ThreadId } from "./baseSchemas.ts";

export const THREAD_NOTE_MAX_LENGTH = 10_000;

export const ThreadNote = Schema.Struct({
  threadId: ThreadId,
  text: Schema.String,
  updatedAt: IsoDateTime,
});
export type ThreadNote = typeof ThreadNote.Type;

export const ThreadNoteGetInput = Schema.Struct({ threadId: ThreadId });
export type ThreadNoteGetInput = typeof ThreadNoteGetInput.Type;

export const ThreadNoteGetResult = Schema.Struct({ note: Schema.NullOr(ThreadNote) });
export type ThreadNoteGetResult = typeof ThreadNoteGetResult.Type;

/** Blank text deletes the note. */
export const ThreadNoteSetInput = Schema.Struct({
  threadId: ThreadId,
  text: Schema.String.check(Schema.isMaxLength(THREAD_NOTE_MAX_LENGTH)),
});
export type ThreadNoteSetInput = typeof ThreadNoteSetInput.Type;

export class ThreadNoteError extends Schema.TaggedError<ThreadNoteError>()("ThreadNoteError", {
  message: Schema.String,
}) {}

export const THREAD_NOTE_WS_METHODS = {
  get: "threadNotes.get",
  set: "threadNotes.set",
} as const;

export const WsThreadNotesGetRpc = Rpc.make(THREAD_NOTE_WS_METHODS.get, {
  payload: ThreadNoteGetInput,
  success: ThreadNoteGetResult,
  error: Schema.Union([ThreadNoteError, EnvironmentAuthorizationError]),
});

export const WsThreadNotesSetRpc = Rpc.make(THREAD_NOTE_WS_METHODS.set, {
  payload: ThreadNoteSetInput,
  success: ThreadNoteGetResult,
  error: Schema.Union([ThreadNoteError, EnvironmentAuthorizationError]),
});
