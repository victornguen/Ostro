// What a page's subject is, as short names with their values.
import type { ReactNode } from "react";

export const Facts = ({ label, children }: { label: string; children: ReactNode }) => (
  <section aria-label={label}>
    <dl className="sheet facts">{children}</dl>
  </section>
);

// `mono`: a value that is compared letter by letter, or copied.
type FactProps = { name: string; children: ReactNode; title?: string; mono?: boolean };

export const Fact = ({ name, children, title, mono }: FactProps) => (
  <div>
    <dt>{name}</dt>
    <dd className={mono ? "mono" : undefined} title={title}>
      {children}
    </dd>
  </div>
);
