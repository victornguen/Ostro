// What a page's subject is, as short names with their values.
import type { ReactNode } from "react";

export const Facts = ({ label, children }: { label: string; children: ReactNode }) => (
  <section aria-label={label}>
    <dl className="sheet facts">{children}</dl>
  </section>
);

export const Fact = ({ name, children, title }: { name: string; children: ReactNode; title?: string }) => (
  <div>
    <dt>{name}</dt>
    <dd title={title}>{children}</dd>
  </div>
);
