import type { ReactNode } from "react";

// A line that is read out when it gets its words. For that it must be on the page before them, so it is always there.
export const Said = ({ children }: { children?: ReactNode }) => (
  <p role="status" className={children ? "summary mb-4" : "sr-only"}>
    {children}
  </p>
);
