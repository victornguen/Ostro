import { useParams } from "@tanstack/react-router";
import { PageHead } from "../components/PageHead";

export function Run() {
  const { run } = useParams({ from: "/runs/$run" });
  return <PageHead title={`Run ${run}`} />;
}
