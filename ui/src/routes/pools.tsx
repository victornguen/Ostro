// Every pool: the tasks ready for it, and its agents as the leader knows them.
import { useQuery } from "@tanstack/react-query";
import { overviewQuery } from "../api/client";
import { useSettings } from "../api/settings";
import { PageHead } from "../components/PageHead";
import { PoolList } from "../components/PoolList";
import { Unanswered } from "../components/Unanswered";

export function Pools() {
  const { data } = useQuery(overviewQuery());
  useSettings(); // How times are written.
  return (
    <>
      <PageHead title="Pools" />
      <div className="reading">
        {data?.head ? <PoolList pools={data.pools} head={data.head} detailed /> : <Unanswered />}
      </div>
    </>
  );
}
