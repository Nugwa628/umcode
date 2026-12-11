import { DEFAULT_RESOLVED_KEYBINDINGS } from "@t3tools/shared/keybindings";
import { describe, expect, it, vi } from "vite-plus/test";

import { composerTargetKey, DraftId } from "../../composerDraftStore";
import { composerCommandKeyHandler } from "./composerCommandKey";

function setup(prompt: string, composerRichTextEnabled: boolean) {
  const applyPromptReplacement = vi.fn(() => true);
  const submitComposer = vi.fn();
  const input: Parameters<typeof composerCommandKeyHandler>[0] = {
    keybindings: DEFAULT_RESOLVED_KEYBINDINGS,
    getShortcutContext: () => ({
      terminalFocus: false,
      terminalOpen: false,
      previewFocus: false,
      previewOpen: false,
      isWeb: true,
      isDesktop: false,
    }),
    sendShortcut: "enter",
    composerRichTextEnabled,
    routeKind: "draft",
    phase: "ready",
    canSteer: true,
    followUpBehavior: "queue",
    isSoftwareKeyboardOpen: false,
    isLiteralPendingAnswer: false,
    readPromptHistory: () => ({ entries: [], earlier: null }),
    canRecallPromptHistory: () => false,
    pendingPromptHistoryRef: { current: null },
    promptHistoryPositionRef: { current: null },
    composerDraftTarget: DraftId.make("draft"),
    promptRef: { current: prompt },
    composerEditorRef: {
      current: {
        focus: vi.fn(),
        focusAt: vi.fn(),
        focusAtEnd: vi.fn(),
        pasteAtCodeBlockEnd: () => false,
        readSelectionRange: () => ({ start: prompt.length, end: prompt.length }),
        captureAttachmentInsertion: () => undefined,
        requestCitationComment: vi.fn(),
        readSnapshot: () => ({
          value: prompt,
          cursor: prompt.length,
          expandedCursor: prompt.length,
          contextIds: [],
        }),
        isCaretOnVisualEdge: () => false,
      },
    },
    composerMenuItemsRef: { current: [] },
    activeComposerMenuItemRef: { current: null },
    setComposerDraftPrompt: vi.fn(),
    setComposerDraftThreadContexts: vi.fn(),
    setComposerDraftEnvironmentContexts: vi.fn(),
    setComposerCursor: vi.fn(),
    setComposerTrigger: vi.fn(),
    setComposerHighlightedItemId: vi.fn(),
    dismissComposerTrigger: vi.fn(),
    nudgeComposerMenuHighlight: vi.fn(),
    onSelectComposerItem: vi.fn(),
    resolveActiveComposerTrigger: () => ({ trigger: null }),
    readComposerSnapshot: () => ({ value: prompt }),
    applyPromptReplacement,
    submitComposer,
    promptSuggestion: null,
    dismissPromptSuggestion: vi.fn(),
  };
  return {
    input,
    onKey: composerCommandKeyHandler(input),
    applyPromptReplacement,
    submitComposer,
  };
}

function keyEvent(key: string, shiftKey: boolean) {
  return { key, shiftKey, ctrlKey: false, metaKey: false, altKey: false } as KeyboardEvent;
}

describe.each([false, true])("composer list keys (rich text: %s)", (richText) => {
  it.each([
    { prompt: "1. item", key: "Enter", shift: true },
    { prompt: "1. item", key: "Tab", shift: false },
    { prompt: "  1. item", key: "Tab", shift: true },
  ])("edits lists only in rich text for $key on $prompt", ({ prompt, key, shift }) => {
    const { onKey, applyPromptReplacement, submitComposer } = setup(prompt, richText);
    onKey(key, keyEvent(key, shift));
    expect(applyPromptReplacement).toHaveBeenCalledTimes(richText ? 1 : 0);
    expect(submitComposer).not.toHaveBeenCalled();
  });
});

describe("Alt+Enter while a turn runs", () => {
  const altEnter = {
    key: "Enter",
    shiftKey: false,
    ctrlKey: false,
    metaKey: false,
    altKey: true,
  } as KeyboardEvent;

  it.each([
    { canSteer: true, canRestart: true, approvalRedirect: null, mode: "restart" },
    { canSteer: true, canRestart: false, approvalRedirect: null, mode: "queue" },
    { canSteer: true, canRestart: undefined, approvalRedirect: null, mode: "queue" },
    { canSteer: false, canRestart: true, approvalRedirect: null, mode: "restart" },
    { canSteer: false, canRestart: undefined, approvalRedirect: null, mode: "queue" },
    { canSteer: true, canRestart: true, approvalRedirect: "decline", mode: "steer" },
    { canSteer: true, canRestart: true, approvalRedirect: "feedback", mode: "steer" },
    { canSteer: false, canRestart: true, approvalRedirect: "decline", mode: "queue" },
  ] as const)(
    "dispatches $mode with canSteer $canSteer, canRestart $canRestart and approval redirect $approvalRedirect",
    ({ canSteer, canRestart, approvalRedirect, mode }) => {
      const { input, submitComposer } = setup("hello", true);
      const onKey = composerCommandKeyHandler({
        ...input,
        phase: "running",
        canSteer,
        ...(canRestart === undefined ? {} : { canRestart }),
        approvalRedirect,
      });
      expect(onKey("Enter", altEnter)).toBe(true);
      expect(submitComposer).toHaveBeenCalledTimes(1);
      expect(submitComposer).toHaveBeenCalledWith(undefined, mode, undefined);
    },
  );
});

it("keeps ArrowUp in the editor after a recalled prompt changes outside the editor", () => {
  const { input } = setup("Edited prompt", true);
  const load = vi.fn(() => Promise.resolve());
  const onKey = composerCommandKeyHandler({
    ...input,
    canRecallPromptHistory: () => true,
    readPromptHistory: () => ({ entries: [], earlier: { cursor: "older", load } }),
    promptHistoryPositionRef: {
      current: {
        targetKey: composerTargetKey(input.composerDraftTarget),
        position: { entryId: "last-loaded-prompt", recalled: "Original prompt" },
      },
    },
  });

  const handled = onKey("ArrowUp", keyEvent("ArrowUp", false));
  input.pendingPromptHistoryRef.current = null;

  expect(load).not.toHaveBeenCalled();
  expect(handled).toBe(false);
});
