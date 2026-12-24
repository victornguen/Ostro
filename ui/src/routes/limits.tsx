// Every limit: how much of it is held and by whom, and what waits for it.
import { useQuery } from "@tanstack/react-query";
import { overviewQuery } from "../api/client";
import { useSettings } from "../api/settings";
import { LimitList } from "../components/LimitList";
import { PageHead } from "../components/PageHead";
import { Unanswered } from "../components/Unanswered";

export function Limits() {
  const { data } = useQuery(overviewQuery());
  useSettings(); // How times are written.
  return (
    <>
      <PageHead title="Limits" />
      <div className="reading">{data?.head ? <LimitList limits={data.limits} detailed /> : <Unanswered />}</div>
    </>
  );
}
