import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
} from "@t3tools/client-runtime/state/runtime";
import { THREAD_NOTE_WS_METHODS } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { connectionAtomRuntime } from "~/connection/runtime";

/** Fork-only (custom/main). Read when shown; short staleness picks up agent and other-device edits. */
export const threadNoteQuery = createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
  label: "custom:thread-notes:get",
  tag: THREAD_NOTE_WS_METHODS.get,
  staleTimeMs: 5_000,
  idleTtlMs: 5 * 60_000,
});

export const threadNoteSet = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "custom:thread-notes:set",
  tag: THREAD_NOTE_WS_METHODS.set,
  onSuccess: ({ environmentId, input }, registry) =>
    Effect.sync(() =>
      registry.refresh(threadNoteQuery({ environmentId, input: { threadId: input.threadId } })),
    ),
});
