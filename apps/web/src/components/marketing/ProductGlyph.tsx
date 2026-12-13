import { useId, type ReactNode } from "react";
import type { ProductArchitectureKind } from "./ProductArchitecture";

const designs: Record<ProductArchitectureKind, ReactNode> = {
  transfer: (
    <>
      <path d="M24 8 37 13v10c0 8-5.3 13-13 17-7.7-4-13-9-13-17V13Z" />
      <path d="m18.5 24 3.8 3.8 7.5-8" />
    </>
  ),
  jobs: (
    <>
      <path d="m24 9 14 7-14 7-14-7 14-7ZM10 22l14 7 14-7M10 28l14 7 14-7" />
      <path d="m21 34 3 1.5 3-1.5" />
    </>
  ),
  schedules: (
    <>
      <rect x="10" y="12" width="28" height="25" rx="5" />
      <path d="M16 9v6m16-6v6M10 20h28" />
      <circle cx="25" cy="28.5" r="5" />
      <path d="M25 25.5v3l2 1.5" />
    </>
  ),
  query: (
    <>
      <ellipse cx="20" cy="13" rx="10" ry="4" />
      <path d="M10 13v13c0 2.2 4.5 4 10 4m10-17v8M10 19.5c0 2.2 4.5 4 10 4 1.7 0 3.4-.2 4.8-.5" />
      <circle cx="30" cy="30" r="6.5" /><path d="m35 35 4 4" />
    </>
  ),
  pilot: (
    <>
      <path d="M13 18a11 11 0 0 1 22 0v9a5 5 0 0 1-5 5H18a5 5 0 0 1-5-5Z" />
      <path d="M24 7v4M20 22h.1m7.8 0h.1M20 27c2 1.5 6 1.5 8 0M9 22v5m30-5v5" />
      <circle cx="24" cy="6" r="1.5" />
    </>
  ),
  mcp: (
    <>
      <rect x="16" y="17" width="16" height="14" rx="4" />
      <path d="M24 10v7m0 14v7M9 24h7m16 0h7M19 24h10" />
      <circle cx="24" cy="8" r="2" /><circle cx="24" cy="40" r="2" />
      <circle cx="7" cy="24" r="2" /><circle cx="41" cy="24" r="2" />
    </>
  ),
  warehouse: (
    <>
      <path d="m9 18 15-8 15 8v17H9V18Z" />
      <path d="M9 18h30M15 24h18M15 29h18M16 35V24m8 11V24m8 11V24" />
    </>
  ),
  sync: (
    <>
      <path d="M35 17a13 13 0 0 0-22-2l-3 3m0-7v7h7M13 31a13 13 0 0 0 22 2l3-3m0 7v-7h-7" />
      <path d="M21 19h6v10h-6zM18 22h3m6 4h3" />
    </>
  ),
  migration: (
    <>
      <ellipse cx="14" cy="14" rx="6" ry="3" /><path d="M8 14v9c0 1.7 2.7 3 6 3M20 14v9" />
      <ellipse cx="34" cy="25" rx="6" ry="3" /><path d="M28 25v9c0 1.7 2.7 3 6 3s6-1.3 6-3v-9" />
      <path d="M22 18h7m-3-3 3 3-3 3M12 32h10" />
    </>
  ),
};

/** Custom vector glyphs for the conceptual product diagrams. */
export function ProductGlyph({ kind }: { kind: ProductArchitectureKind }) {
  const gradient = `product-glyph-${useId().replace(/[^a-zA-Z0-9-]/g, "")}`;
  return (
    <svg className="mk-product-glyph" viewBox="0 0 48 48" aria-hidden="true" focusable="false">
      <defs>
        <linearGradient id={gradient} x1="0" x2="1" y1="0" y2="1">
          <stop stopColor="#0d5348" />
          <stop offset="1" stopColor="#258c73" />
        </linearGradient>
      </defs>
      <g fill="none" stroke={`url(#${gradient})`} strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
        {designs[kind]}
      </g>
      <circle cx="39" cy="9" r="2" fill="#42ae91" />
      <path d="M8 35v4m-2-2h4" fill="none" stroke="#53ae94" strokeWidth="1.5" strokeLinecap="round" />
    </svg>
  );
}
