/* oxlint-disable t3code/no-untranslated-copy -- Fork-only (custom/main) copy stays English so upstream's translation catalogs never conflict. */
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { formatRelativeTimeLabel } from "@t3tools/client-runtime/relative-time";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { type ScopedThreadRef, THREAD_NOTE_MAX_LENGTH } from "@t3tools/contracts";
import { T, useGT, useMessages } from "gt-react";
import { NotebookPenIcon } from "lucide-react";
import { useState } from "react";

import { Button } from "~/components/ui/button";
import {
  Dialog,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "~/components/ui/dialog";
import { Textarea } from "~/components/ui/textarea";
import { toastManager } from "~/components/ui/toast";
import { useQuietThreadShell } from "~/state/entities";
import { useNowMinute } from "~/hooks/useNowMinute";
import { useEnvironmentQuery } from "~/state/query";
import { useAtomCommand } from "~/state/use-atom-command";

import {
  closeThreadNoteDialog as close,
  useThreadNoteDialogRequest,
} from "./threadNoteDialogStore";
import { threadNoteQuery, threadNoteSet } from "./threadNotesState";

export function ThreadNoteDialogHost() {
  const threadRef = useThreadNoteDialogRequest((s) => s.threadRef);
  return threadRef ? (
    <ThreadNoteDialog key={scopedThreadKey(threadRef)} threadRef={threadRef} />
  ) : null;
}

function ThreadNoteDialog({ threadRef }: { threadRef: ScopedThreadRef }) {
  const gt = useGT();
  const m = useMessages();
  const thread = useQuietThreadShell(threadRef);
  const nowMinute = useNowMinute();
  const query = useEnvironmentQuery(
    threadNoteQuery({
      environmentId: threadRef.environmentId,
      input: { threadId: threadRef.threadId },
    }),
    m,
  );
  const save = useAtomCommand(threadNoteSet, { reportFailure: false });
  // Null until the user types, so the saved note shows once it loads.
  const [draft, setDraft] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const saved = query.data?.note ?? null;
  const loading = query.data === null && query.error === null;
  const text = draft ?? saved?.text ?? "";
  const changed = draft !== null && draft.trimEnd() !== (saved?.text ?? "");

  const submit = async () => {
    if (busy || loading || !changed) return;
    setBusy(true);
    const result = await save({
      environmentId: threadRef.environmentId,
      input: { threadId: threadRef.threadId, text },
    });
    setBusy(false);
    if (result._tag === "Failure") {
      toastManager.add({
        type: "error",
        title: "Could not save the note",
        description:
          thrownErrorMessage(squashAtomCommandFailure(result), m) ??
          gt`Check the connection and try again.`,
      });
      return;
    }
    close();
  };

  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open && !busy) close();
      }}
    >
      <DialogPopup className="sm:max-w-lg">
        <form
          className="flex min-h-0 flex-col"
          onSubmit={(event) => {
            event.preventDefault();
            void submit();
          }}
        >
          <DialogHeader>
            <DialogTitle>
              <span className="flex min-w-0 items-center gap-2">
                <NotebookPenIcon className="size-4 shrink-0" />
                <span className="truncate">{thread?.title ?? "Thread note"}</span>
              </span>
            </DialogTitle>
            <DialogDescription>
              A reminder for later: what this thread is for and what it is waiting on.
            </DialogDescription>
          </DialogHeader>
          <DialogPanel>
            <Textarea
              aria-label="Thread note"
              autoFocus
              readOnly={loading || busy}
              placeholder={loading ? gt`Loading…` : "Waiting on review; next, retest on mobile…"}
              rows={6}
              maxLength={THREAD_NOTE_MAX_LENGTH}
              value={text}
              onChange={(event) => setDraft(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
                  event.preventDefault();
                  void submit();
                }
              }}
            />
            {query.error ? (
              <p className="mt-2 text-xs text-destructive-foreground">{query.error}</p>
            ) : saved ? (
              <p className="mt-2 text-xs text-muted-foreground">
                Updated{" "}
                {formatRelativeTimeLabel(saved.updatedAt, m, Date.parse(`${nowMinute}:00.000Z`))}
              </p>
            ) : null}
          </DialogPanel>
          <DialogFooter>
            <Button type="button" variant="outline" disabled={busy} onClick={close}>
              <T>Cancel</T>
            </Button>
            <Button type="submit" disabled={busy || loading || !changed}>
              {draft !== null && draft.trim() === "" && saved ? "Clear note" : gt`Save`}
            </Button>
          </DialogFooter>
        </form>
      </DialogPopup>
    </Dialog>
  );
}
