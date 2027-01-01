import type { ReactNode } from "react";
import type { Permission } from "../api/me";

// Why something that is there is not for this person, and what to ask for. `id` is for the control that it is about.
type NeedsProps = { id?: string; permission: Permission; children: ReactNode };
export const Needs = ({ id, permission, children }: NeedsProps) => (
  <p id={id} className="needs">
    <svg viewBox="0 0 14 14" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.5">
      <rect x="2.75" y="6.25" width="8.5" height="5.5" rx="1.25" />
      <path d="M4.75 6V4.5a2.25 2.25 0 0 1 4.5 0V6" />
    </svg>
    <span>
      {children} the permission <span className="mono">{permission}</span>.
    </span>
  </p>
);
