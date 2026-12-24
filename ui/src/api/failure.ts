import { type Code, ConnectError } from "@connectrpc/connect";
import { useState } from "react";

// The code of a query's latest answer, if that was an error. Kept, since a query without data forgets its error each
// time it asks again.
export function useFailure(
  { error, isSuccess }: { error: Error | null; isSuccess: boolean },
  of: string,
): Code | undefined {
  const [kept, setKept] = useState<{ of: string; code?: Code }>({ of });
  let code = kept.of === of && !isSuccess ? kept.code : undefined;
  if (error) code = ConnectError.from(error).code;
  if (kept.of !== of || kept.code !== code) setKept({ of, code });
  return code;
}
