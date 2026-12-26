import { Link } from "@tanstack/react-router";
import type { ComponentProps } from "react";

type Props = Omit<ComponentProps<"a">, "href"> & {
  task: string;
  // The run whose page has the sheet, where that is not the page that the link is on.
  run?: string;
  // The link stands in a sheet that is open.
  inside?: boolean;
};

// Opens a task's sheet over the page that the link is on: the address names the task, and the page stays where it is.
export function TaskLink({ task, run, inside, onClick, ...props }: Props) {
  // Safari gives a clicked link no focus, and the sheet gives the focus back to what had it.
  const shared = {
    ...props,
    search: { task },
    onClick: (event: React.MouseEvent<HTMLAnchorElement>) => {
      event.currentTarget.focus({ preventScroll: true });
      onClick?.(event);
    },
  };
  if (run) return <Link to="/runs/$run" params={{ run }} {...shared} />;
  return (
    <Link
      to="."
      hash
      hashScrollIntoView={false}
      resetScroll={false}
      // How many steps back the page without a sheet is. Not known in a sheet that the address itself opened.
      state={({ sheet }) => (inside ? { sheet: sheet && sheet + 1 } : { sheet: 1 })}
      {...shared}
    />
  );
}
