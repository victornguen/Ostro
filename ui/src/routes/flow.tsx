import { useParams } from "@tanstack/react-router";
import { PageHead } from "../components/PageHead";

export function Flow() {
  const { flow } = useParams({ from: "/flows/$flow" });
  return <PageHead title={flow} />;
}
