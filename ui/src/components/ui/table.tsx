// A table that stays one for a screen reader. On a narrow page the styles lay its rows out as a list, and a browser may
// then no longer take the elements for a table: the roles say it whatever the layout.
import type { ComponentProps } from "react";

export const Table = (props: ComponentProps<"table">) => (
  // biome-ignore lint/a11y/noRedundantRoles: see above
  <table role="table" {...props} />
);

export const Head = (props: ComponentProps<"thead">) => (
  // biome-ignore lint/a11y/noRedundantRoles: see above
  <thead role="rowgroup" {...props} />
);

export const Body = (props: ComponentProps<"tbody">) => (
  // biome-ignore lint/a11y/noRedundantRoles: see above
  <tbody role="rowgroup" {...props} />
);

export const Row = (props: ComponentProps<"tr">) => (
  // biome-ignore lint/a11y/noRedundantRoles: see above
  <tr role="row" {...props} />
);

export const ColumnHead = (props: ComponentProps<"th">) => (
  // biome-ignore lint/a11y/noRedundantRoles: see above
  <th role="columnheader" scope="col" {...props} />
);

export const Cell = (props: ComponentProps<"td">) => (
  // biome-ignore lint/a11y/noRedundantRoles: see above
  <td role="cell" {...props} />
);
