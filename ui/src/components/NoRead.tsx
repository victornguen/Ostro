import { useMutation } from "@tanstack/react-query";
import { renewMe } from "../api/client";
import type { WhoAmIReply } from "../gen/console_pb";
import { PageHead } from "./PageHead";
import { Button } from "./ui/button";

// In place of every page for somebody who may not read: who they are to this server, and what to ask whom for.
export function NoRead({ me: { name, proven, decidedBy } }: { me: WhoAmIReply }) {
  const { mutate, isPending, isSuccess, data } = useMutation({ mutationFn: renewMe });
  return (
    <>
      <PageHead title="Nothing to show" />
      <div className="sheet empty">
        <p>
          You are signed in as <strong>{name}</strong>, without the permission <span className="mono">read</span>, so
          the console has nothing to show you.
        </p>
        {decidedBy === "webhook" ? (
          <p className="mt-2">A service of this deployment decides who may do what. Ask whoever runs it.</p>
        ) : (
          <p className="mt-2">
            Ask an administrator for a role that gives it, such as <span className="mono">viewer</span>. To them you are{" "}
            <span className="mono">{`user:${proven}:${name}`}</span>.
          </p>
        )}
        <p className="mt-2">This page looks again when you come back to it.</p>
        <Button
          aria-disabled={isPending}
          className="mt-4 aria-disabled:opacity-60"
          onClick={() => isPending || mutate()}
        >
          {isPending ? "Looking" : "Look again"}
        </Button>
        <p role="status" className="mt-2">
          {isSuccess && (data ? "You still do not have it." : "No server has answered.")}
        </p>
      </div>
    </>
  );
}
