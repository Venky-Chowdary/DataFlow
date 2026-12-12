import type { PreflightResult } from "../../lib/types";

export function MixedTypeWarnings({ warnings }: { warnings: PreflightResult["warnings"] }) {
  const messages = (warnings ?? []).flatMap((warning) =>
    typeof warning === "object" && warning !== null
      && warning.id === "mixed_type_text" && typeof warning.message === "string" && warning.message.trim()
      ? [warning.message]
      : [],
  );
  if (!messages.length) return null;
  return (
    <aside className="df2-vd-mixed-warnings" aria-label="File type warnings">
      <strong>Review inferred file types</strong>
      <ul>
        {messages.map((message, index) => <li key={`${index}:${message}`}>{message}</li>)}
      </ul>
    </aside>
  );
}
