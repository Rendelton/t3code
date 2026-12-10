import type { ScopedThreadRef } from "@t3tools/contracts";
import { create } from "zustand";

/** Fork-only (custom/main). Kept apart from the dialog so menus import no UI. */
export const useThreadNoteDialogRequest = create<{ threadRef: ScopedThreadRef | null }>(() => ({
  threadRef: null,
}));

export function openThreadNoteDialog(threadRef: ScopedThreadRef) {
  useThreadNoteDialogRequest.setState({ threadRef });
}

export function closeThreadNoteDialog() {
  useThreadNoteDialogRequest.setState({ threadRef: null });
}
