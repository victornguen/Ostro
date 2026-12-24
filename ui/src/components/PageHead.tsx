import { useEffect } from "react";
import { PROJECT } from "../api/project";

export function PageHead({ title }: { title: string }) {
  useEffect(() => {
    document.title = `${title} - ${PROJECT}`;
  }, [title]);
  return (
    <div className="page-head">
      <h1>{title}</h1>
    </div>
  );
}
