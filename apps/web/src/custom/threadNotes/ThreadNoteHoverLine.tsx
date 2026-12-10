import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { NotebookPenIcon } from "lucide-react";

import { useEnvironmentQueryData } from "~/state/query";

import { threadNoteQuery } from "./threadNotesState";

/** Fork-only (custom/main): the note's first lines, in a thread's hover card. Mounts only on hover. */
export function ThreadNoteHoverLine(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  const data = useEnvironmentQueryData(
    threadNoteQuery({ environmentId: props.environmentId, input: { threadId: props.threadId } }),
  );
  const text = data?.note?.text;
  if (!text) return null;
  return (
    <div className="flex min-w-0 items-start gap-2">
      <NotebookPenIcon aria-hidden className="mt-0.5 size-3 shrink-0 stroke-muted-foreground" />
      <div className="line-clamp-4 min-w-0 flex-1 whitespace-pre-line wrap-break-word text-foreground/75">
        {text}
      </div>
    </div>
  );
}
