import type { ReactNode } from "react";
import { cn } from "./ui/cn";

type SaidProps = {
  children?: ReactNode;
  // Something is not as it should be: the amber of the top bar, with its mark.
  warn?: boolean;
  // The line keeps its place while it is empty, so that nothing below it moves.
  reserved?: boolean;
};

// What became of history, read out and not shown: the page shows it in its own sentences, with their times.
export const Heard = ({ words }: { words: string }) => (
  <p role="status" className="sr-only heard">
    {words}
  </p>
);

// A line that is read out when it gets its words. For that it must be on the page before them, so it is always there.
export const Said = ({ children, warn, reserved }: SaidProps) => (
  <p
    role="status"
    className={cn(reserved ? "said" : children ? "summary mb-4" : "sr-only", warn && children && "is-warned")}
  >
    {children}
  </p>
);
