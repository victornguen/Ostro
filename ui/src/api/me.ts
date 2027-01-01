// Who is signed in, what they may do, and the two calls that open and end a session. Where a person is sent after
// signing in is judged here too.
import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { meQuery } from "./client";
import { sentence } from "./remark";

export const useMe = () => useQuery(meQuery());

// Those that the pages go by. The server decides on every call: this only spares a person a refusal.
export type Permission = "read" | "read-data" | "run" | "operate";

// Where nobody is asked, or nothing is known of who is there, everything is offered.
export function useMay(permission: Permission): boolean {
  const { data } = useMe();
  return !data?.asks || !data.reply || data.reply.permissions.includes(permission);
}

// The first question of who is there: how long the page says nothing of it, and how long it holds the pages back.
const HOLD_MS = 300;
const GATE_MS = 10_000;

// `short`: nothing is said yet, so that a quick answer changes nothing that was read. `over`: it was answered or has
// failed, or nobody waits for it any longer.
export function useWait(): "short" | "long" | "over" {
  const { isFetched } = useMe();
  const [waited, setWaited] = useState(0);
  useEffect(() => {
    if (isFetched) return;
    const timers = [HOLD_MS, GATE_MS].map((after) => setTimeout(() => setWaited(after), after));
    return () => {
      timers.forEach(clearTimeout);
      setWaited(0);
    };
  }, [isFetched]);
  if (isFetched || waited === GATE_MS) return "over";
  return waited === HOLD_MS ? "long" : "short";
}

export const SIGN_IN = "/signin";

// The server's own rule for `next`. A browser takes `//` and `/\` for the beginning of another host, and leaves out
// control characters before it looks. This page itself, and what opens and ends a session, are nowhere to come back to,
// by whatever way the browser would get there.
export function nextPath(asked = "/"): string {
  const here = /^\/[!#-[\]-~]*$/.test(asked) && !asked.includes("//") && asked.length <= 2048;
  return here && !/^\/(signin(\/|$)|auth\/)/.test(new URL(asked, location.origin).pathname) ? asked : "/";
}

// The console's right address, in a server's refusal of a page at another one.
export function otherAddress(words: string): string | undefined {
  const [, address = ""] = /^This console is at (https?:\/\/\S+): /.exec(words) ?? [];
  return URL.canParse(address) && new URL(address).origin === address ? address : undefined;
}

// A server that got no session at all speaks of tokens, which are for programs: a browser drops its cookie when it ends.
export const endedWords = (said: string) =>
  /\bsession\b/.test(said) ? sentence(said[0].toUpperCase() + said.slice(1)) : "Your session has ended.";

// Why not, in the server's words where it gave any. Undefined: done.
async function post(path: string, more: RequestInit = {}): Promise<string | undefined> {
  try {
    // Never to another origin, nor on to another address, with what is sent.
    const answer = await fetch(path, {
      method: "POST",
      mode: "same-origin",
      redirect: "error",
      signal: AbortSignal.timeout(10_000),
      ...more,
    });
    if (answer.status === 204) return undefined;
    // What stands between may answer with a page of its own.
    const plain = answer.headers.get("content-type")?.startsWith("text/plain");
    return (plain && (await answer.text()).trim()) || `The server refused with status ${answer.status} and no reason.`;
  } catch {
    return "The server did not answer.";
  }
}

export const sendToken = (path: string, token: string) =>
  post(path, { headers: { "content-type": "application/json" }, body: JSON.stringify({ token }) });

export const endSession = () => post("/auth/logout");
