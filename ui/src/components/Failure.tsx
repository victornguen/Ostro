// Why a call failed, in a dialog. A server that says no has said why. After anything else nobody knows whether the
// call was carried out: `noAnswer` says what that means here.
import { ConnectError } from "@connectrpc/connect";
import { isRefusal } from "../api/client";

export function Failure({ error, noAnswer }: { error: Error; noAnswer: string }) {
  const { rawMessage } = ConnectError.from(error);
  if (isRefusal(error)) return <p className="refusal">{rawMessage}</p>;
  return (
    <div className="refusal">
      <p>{noAnswer}</p>
      <p className="raw">{rawMessage}</p>
    </div>
  );
}
