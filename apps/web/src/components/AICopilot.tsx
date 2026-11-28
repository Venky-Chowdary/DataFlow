import { memo, useState, useEffect, useRef } from "react";
import { DtIcon } from "./DtIcon";
import { PanelWidthToggle } from "./ui/PanelWidthToggle";
import { PilotConfirmCard } from "./pilot/PilotConfirmCard";
import { PilotSources } from "./pilot/PilotSources";
import { useToast } from "./Toast";
import { useConfirm } from "./ui/ConfirmDialog";
import {
  copilotChat,
  fetchCopilotPrompts,
  formatPilotReachError,
  CopilotAction,
  CopilotChatMessage,
  CopilotPendingAction,
} from "../lib/api";
import { useActiveData } from "../lib/DataContext";
import { usePilotProgress } from "../lib/pilotProgress";
import {
  applyPilotSafeActions,
  buildPilotDataContext,
  isNavigableScreen,
  nextPilotResultId,
  pilotActionChipLabel,
  runPilotConfirm,
  uniquePilotPrompts,
} from "../lib/pilotChat";
import { useStudioActions } from "../lib/StudioActionsContext";
import { API_BASE, Screen } from "../lib/types";
import { renderSafeMarkdown } from "../lib/safeMarkdown";
import {
  loadRailChat,
  PilotMessage,
  saveRailChat,
} from "../lib/pilotChatStore";

interface Message extends PilotMessage {
  dataInsight?: {
    dataset: string;
    columns: number;
    rows: number;
    pii_count: number;
    quality_score: number;
  };
}

const DEFAULT_GREETING: Message = {
  role: "assistant",
  text: "I'm **Datawrap Pilot** — I can plan routes, inspect schema risk, explain mappings, and take you to the right workspace. Paste a `pf_…` validation run ID or a job ID to triage failures.",
};

interface AICopilotProps {
  onNavigate?: (screen: Screen) => void;
  variant?: "fab" | "rail";
  onClose?: () => void;
  /**
   * Rail only: the Expand panel / Restore panel width toggle beside Close,
   * driven by the rail's useResizableWidth. Omitted where the rail is not
   * resizable (below 1024px) and on the floating variant.
   */
  widthControl?: { expanded: boolean; onToggle: () => void };
}

/**
 * Memoised: the rail around it re-renders on every resize frame, and its own
 * props (setScreen, a stable close callback, a memoised widthControl) do not
 * change while dragging.
 */
export const AICopilot = memo(function AICopilot({ onNavigate, variant = "fab", onClose, widthControl }: AICopilotProps) {
  const { activeData } = useActiveData();
  const { toast } = useToast();
  const { confirm } = useConfirm();
  const { dispatchStudioAction } = useStudioActions();
  const [open, setOpen] = useState(variant === "rail");
  const [input, setInput] = useState("");
  const [loading, setLoading] = useState(false);
  // UX-42: what Pilot is doing, from the first moment, for the question in flight.
  const [asking, setAsking] = useState("");
  const progress = usePilotProgress(loading, asking);
  const [confirmingId, setConfirmingId] = useState<string | null>(null);
  const [prompts, setPrompts] = useState<string[]>([]);
  const restored = useRef(loadRailChat());
  const [sessionId] = useState(() => restored.current?.sessionId || crypto.randomUUID());
  const [lastResultId, setLastResultId] = useState<string | undefined>(
    () => restored.current?.lastResultId,
  );
  const [history, setHistory] = useState<CopilotChatMessage[]>(() => restored.current?.history ?? []);
  const [messages, setMessages] = useState<Message[]>(() => {
    const saved = restored.current?.messages;
    return saved && saved.length > 0 ? saved : [DEFAULT_GREETING];
  });
  const messagesEndRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if ((open || variant === "rail") && prompts.length === 0) {
      fetchCopilotPrompts().then((list) => setPrompts(uniquePilotPrompts(list))).catch(() => {});
    }
  }, [open, variant, prompts.length]);

  useEffect(() => {
    // Persist rail chat so close/refresh does not wipe the conversation.
    if (messages.length > 1 || history.length > 0) {
      saveRailChat({ messages, history, sessionId, lastResultId });
    }
  }, [messages, history, sessionId, lastResultId]);

  useEffect(() => {
    messagesEndRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages, loading]);

  const applyActions = (
    actions?: CopilotAction[],
    toolsUsed?: { name: string; success: boolean }[],
  ) => {
    applyPilotSafeActions(actions, onNavigate, toolsUsed);
  };

  const clearPending = (msgIndex: number, actionId: string) => {
    setMessages((prev) =>
      prev.map((m, i) =>
        i === msgIndex
          ? { ...m, pending_actions: (m.pending_actions || []).filter((p) => p.id !== actionId) }
          : m,
      ),
    );
  };

  const confirmPending = async (msgIndex: number, action: CopilotPendingAction) => {
    if (confirmingId) return;
    setConfirmingId(action.id);
    try {
      const outcome = await runPilotConfirm(action, {
        onNavigate,
        toast,
        confirm,
        dispatchStudioAction,
      });
      if (outcome === "cleared") clearPending(msgIndex, action.id);
    } catch (error) {
      toast({
        title: "Action failed",
        message: error instanceof Error ? error.message : String(error),
        tone: "error",
      });
    } finally {
      setConfirmingId(null);
    }
  };

  const send = async (text?: string) => {
    const q = (text ?? input).trim();
    if (!q || loading) return;
    setInput("");
    setMessages((m) => [...m, { role: "user", text: q }]);
    setLoading(true);
    setAsking(q);

    try {
      const pilotContext = buildPilotDataContext(activeData, {
        sessionId,
        lastResultId,
        nameFallback: "pilot-rail",
      });
      const res = await copilotChat(q, history, pilotContext);
      const newHistory: CopilotChatMessage[] = [
        ...history,
        { role: "user", content: q },
        { role: "assistant", content: res.answer },
      ];
      setHistory(newHistory.slice(-20));
      setLastResultId(
        nextPilotResultId(res.tools_used, res.data_insight?.last_result_id, lastResultId),
      );

      setMessages((m) => [
        ...m,
        {
          role: "assistant",
          text: res.answer,
          actions: res.suggested_actions,
          pending_actions: res.pending_actions,
          dataInsight: res.data_insight,
          tools_used: res.tools_used,
          suggested_prompts: res.suggested_prompts,
          sources: res.sources,
        },
      ]);
      // Stay on the Confirm card — never auto-navigate away from an approval.
      if (!(res.pending_actions && res.pending_actions.length > 0)) {
        applyActions(res.suggested_actions, res.tools_used);
      }
      if (res.suggested_prompts?.length) {
        setPrompts(uniquePilotPrompts(res.suggested_prompts));
      }
    } catch (error) {
      const detail = formatPilotReachError(error, API_BASE);
      setMessages((m) => [
        ...m,
        { role: "assistant", text: detail },
      ]);
    }
    setLoading(false);
  };

  const panel = (
    <div className="df2-copilot">
      <div className="df2-copilot-head">
        <div>
          <div style={{ fontWeight: 600, fontSize: 14 }}>Datawrap Pilot</div>
          <div style={{ fontSize: 12, color: "#64748b" }}>
            {activeData?.preflight_run_id
              ? `Run ${activeData.preflight_run_id}`
              : activeData
                ? `Context: ${activeData.filename || activeData.name}`
                : "Any data question · app actions"}
          </div>
        </div>
        <div className="df2-copilot-head-actions">
          {variant === "rail" && widthControl && (
            <PanelWidthToggle
              className="df2-copilot-width-toggle"
              expanded={widthControl.expanded}
              onToggle={widthControl.onToggle}
            />
          )}
          <button
            type="button"
            className="df2-close-btn"
            onClick={() => (variant === "rail" ? onClose?.() : setOpen(false))}
            aria-label="Close"
          >
            <DtIcon name="x" size={16} />
          </button>
        </div>
      </div>

      {activeData && (
        <div className="df2-copilot-context">
          <DtIcon name="zap" size={12} />
          {(activeData.columns?.length ?? 0).toLocaleString()} cols
          {activeData.row_count != null ? ` · ${activeData.row_count.toLocaleString()} rows` : ""}
          {activeData.preflight_run_id ? ` · ${activeData.preflight_run_id}` : ""}
          {activeData.job_id ? ` · job ${activeData.job_id}` : ""}
          {activeData.validation_status ? ` · ${activeData.validation_status}` : ""}
        </div>
      )}

      {prompts.length > 0 && messages.length <= 2 && (
        <div className="df2-copilot-suggestions">
          {prompts.slice(0, 3).map((p) => (
            <button key={p} type="button" onClick={() => send(p)}>{p}</button>
          ))}
        </div>
      )}

      <div className="df2-copilot-msgs">
        {messages.map((msg, i) => (
          <div key={i} className={`df2-copilot-msg ${msg.role}`}>
            <div dangerouslySetInnerHTML={{ __html: renderSafeMarkdown(msg.text) }} />
            <PilotSources sources={msg.sources} />
            {msg.pending_actions && msg.pending_actions.length > 0 && (
              <div className="df2-pilot-pending">
                {msg.pending_actions.map((pa) => (
                  <PilotConfirmCard
                    key={pa.id}
                    action={pa}
                    busy={confirmingId === pa.id}
                    onConfirm={() => confirmPending(i, pa)}
                    onCancel={() => clearPending(i, pa.id)}
                  />
                ))}
              </div>
            )}
            {msg.actions && msg.actions.length > 0 && !(msg.pending_actions && msg.pending_actions.length > 0) && (
              <div className="df2-copilot-actions">
                {msg.actions.map((action, j) => {
                  const screen = action.screen || action.route;
                  const label = pilotActionChipLabel(action);
                  return isNavigableScreen(screen) ? (
                    <button
                      key={j}
                      type="button"
                      className="df2-btn df2-btn-sm"
                      onClick={() => onNavigate?.(screen)}
                    >
                      {label}
                    </button>
                  ) : null;
                })}
              </div>
            )}
            {msg.role === "assistant"
              && i === messages.length - 1
              && !(msg.pending_actions && msg.pending_actions.length > 0)
              && (msg.suggested_prompts?.length || (prompts.length > 0 && messages.length > 2)) && (
              <div className="df2-copilot-suggestions" style={{ marginTop: 8 }}>
                {uniquePilotPrompts(msg.suggested_prompts?.length ? msg.suggested_prompts : prompts).slice(0, 3).map((p) => (
                  <button key={p} type="button" onClick={() => send(p)}>{p}</button>
                ))}
              </div>
            )}
          </div>
        ))}
        {loading && (
          <div className="df2-copilot-msg assistant df2-copilot-thinking" role="status" aria-live="polite">
            <span className="df2-loader-bars" aria-hidden><i /><i /><i /></span>
            <span>{progress}</span>
          </div>
        )}
        <div ref={messagesEndRef} />
      </div>

      <div className="df2-copilot-input-row">
        <input
          placeholder={
            activeData?.preflight_run_id
              ? `Ask about ${activeData.preflight_run_id} or say “strip controls”…`
              : activeData
                ? `Ask about ${activeData.name}…`
                : "Ask about jobs, pf_ run IDs, or say strip controls…"
          }
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && !e.shiftKey) {
              e.preventDefault();
              send();
            }
          }}
        />
        <button type="button" className="df2-btn df2-btn-primary" onClick={() => send()} disabled={loading}>
          <DtIcon name="transfer" size={16} />
          Send
        </button>
      </div>
    </div>
  );

  if (variant === "rail") return panel;

  return (
    <>
      <button
        type="button"
        className="df2-btn df2-btn-primary"
        style={{ position: "fixed", bottom: 24, right: 24, width: 48, height: 48, borderRadius: "50%", padding: 0 }}
        onClick={() => setOpen(!open)}
        aria-label="Datawrap Pilot"
      >
        <DtIcon name="sparkle" size={22} />
      </button>
      {open && (
        <div style={{ position: "fixed", bottom: 88, right: 24, width: 380, maxHeight: 560, zIndex: "var(--df-z-elevated)", boxShadow: "0 12px 32px rgba(15,23,42,0.15)", borderRadius: 8, overflow: "hidden", border: "1px solid #e2e8f0" }}>
          {panel}
        </div>
      )}
    </>
  );
});
