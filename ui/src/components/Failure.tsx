// Why a call failed, in a dialog. A server that says no has said why, and `next` is what to do then. After anything else
// nobody knows whether the call was carried out, whoever said so: `safe` says what that means here.
import { ConnectError } from "@connectrpc/connect";
import { isDenied, isRefusal, serverWords } from "../api/client";

export function Failure({ error, safe, next }: { error: Error; safe: string; next?: string }) {
  const { rawMessage } = ConnectError.from(error);
  const words = serverWords(error);
  const refused = isRefusal(error) || isDenied(error);
  const more = refused ? next : words ? safe : rawMessage;
  return (
    <div className="refusal">
      <p>{refused || words ? rawMessage : `No answer from the server. ${safe}`}</p>
      {more && <p className="raw">{more}</p>}
    </div>
  );
}
