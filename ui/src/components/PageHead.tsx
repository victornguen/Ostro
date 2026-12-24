import { useEffect } from "react";

// A working name: written here and in `index.html` only.
export const PRODUCT = "Ostro";

export function PageHead({ title }: { title: string }) {
  useEffect(() => {
    document.title = `${title} - ${PRODUCT}`;
  }, [title]);
  return (
    <div className="page-head">
      <h1>{title}</h1>
    </div>
  );
}
