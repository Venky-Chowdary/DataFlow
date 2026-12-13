import {
  Bot, CalendarClock, CheckCircle2, Database, FileCheck2, GitCompareArrows,
  KeyRound, Layers3, ListChecks, LockKeyhole, MessageSquare, Network, Play,
  RefreshCw, Search, Server, ShieldCheck, Table2, Workflow, type LucideIcon,
} from "lucide-react";
import { ProductGlyph } from "./ProductGlyph";

type Stage = { label: string; detail: string; icon: LucideIcon };
type ProductVisual = { title: string; caption: string; stages: [Stage, Stage, Stage] };

const visuals = {
  transfer: {
    title: "From plan to verified load",
    caption: "A conceptual view of a transfer, from mapping through verification.",
    stages: [
      { label: "Map", detail: "Review the plan", icon: Table2 },
      { label: "Validate", detail: "Check before writing", icon: ShieldCheck },
      { label: "Verify", detail: "Compare the destination", icon: GitCompareArrows },
    ],
  },
  jobs: {
    title: "See the story of a run",
    caption: "A conceptual view of a job and its evidence.",
    stages: [
      { label: "Read", detail: "Source rows", icon: Database },
      { label: "Run", detail: "Landed and held", icon: Layers3 },
      { label: "Review", detail: "Trust Report", icon: FileCheck2 },
    ],
  },
  schedules: {
    title: "A plan, repeated with checks",
    caption: "A conceptual view of a scheduled transfer.",
    stages: [
      { label: "Plan", detail: "Approved transfer", icon: ListChecks },
      { label: "Schedule", detail: "Set a cadence", icon: CalendarClock },
      { label: "Run", detail: "Review each job", icon: RefreshCw },
    ],
  },
  query: {
    title: "Compare without another console",
    caption: "A conceptual view of querying saved connections.",
    stages: [
      { label: "Connect", detail: "Saved connections", icon: Database },
      { label: "Query", detail: "Read-only SQL", icon: Search },
      { label: "Compare", detail: "Source and copy", icon: GitCompareArrows },
    ],
  },
  pilot: {
    title: "Questions connected to your workspace",
    caption: "A conceptual view of Pilot working with workspace tools.",
    stages: [
      { label: "Ask", detail: "Your question", icon: MessageSquare },
      { label: "Explore", detail: "Workspace tools", icon: Bot },
      { label: "Review", detail: "See the answer", icon: FileCheck2 },
    ],
  },
  mcp: {
    title: "Agents work within your boundaries",
    caption: "A conceptual view of an agent using the MCP server.",
    stages: [
      { label: "Connect", detail: "Workspace API key", icon: KeyRound },
      { label: "Use tools", detail: "MCP server", icon: Network },
      { label: "Confirm", detail: "Review staged work", icon: LockKeyhole },
    ],
  },
  warehouse: {
    title: "A clearer path to your warehouse",
    caption: "A conceptual view of a warehouse load and its comparison.",
    stages: [
      { label: "Source", detail: "Choose your data", icon: Database },
      { label: "Load", detail: "Run the transfer", icon: Server },
      { label: "Compare", detail: "Check the destination", icon: GitCompareArrows },
    ],
  },
  sync: {
    title: "Keep a copy moving",
    caption: "A conceptual view of recurring sync jobs.",
    stages: [
      { label: "Source", detail: "Changes or cursor", icon: Database },
      { label: "Sync", detail: "Run on a cadence", icon: Workflow },
      { label: "Review", detail: "Inspect each job", icon: CheckCircle2 },
    ],
  },
  migration: {
    title: "Build confidence in a cutover",
    caption: "A conceptual view of a migration, from planning to comparison.",
    stages: [
      { label: "Plan", detail: "Review the mapping", icon: Table2 },
      { label: "Transfer", detail: "Check and write", icon: Play },
      { label: "Verify", detail: "Compare the copy", icon: GitCompareArrows },
    ],
  },
} satisfies Record<string, ProductVisual>;

export type ProductArchitectureKind = keyof typeof visuals;

export function ProductArchitecture({ kind }: { kind: ProductArchitectureKind }) {
  const { title, caption, stages } = visuals[kind];
  return (
    <figure className={`mk-product-architecture mk-product-architecture--${kind}`}>
      <header className="mk-product-architecture-head">
        <div>
          <span>Datawrap / Product architecture</span>
          <h2>{title}</h2>
        </div>
        <span className="mk-product-architecture-badge">Conceptual view</span>
      </header>
      <ol className="mk-product-architecture-stages">
        {stages.map(({ label, detail, icon: Icon }, index) => (
          <li key={label}>
            <div className="mk-product-architecture-object" aria-hidden="true">
              <div className="mk-product-architecture-platform" />
              <div className="mk-product-architecture-cube">
                {index === 1 ? <ProductGlyph kind={kind} /> : <Icon size={28} strokeWidth={1.6} />}
              </div>
              <span className="mk-product-architecture-index">0{index + 1}</span>
            </div>
            <strong>{label}</strong>
            <span>{detail}</span>
          </li>
        ))}
      </ol>
      <figcaption>{caption} The example below shows the product.</figcaption>
    </figure>
  );
}
