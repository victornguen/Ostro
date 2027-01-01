// Who is signed in, on the top bar: the name, and on demand what the server knows of them, and the way out.
import { Popover } from "radix-ui";
import { type ReactNode, useEffect, useRef, useState } from "react";
import { forgetMe, forgetPages } from "../api/client";
import { endSession } from "../api/me";
import { useSettings } from "../api/settings";
import type { WhoAmIReply } from "../gen/console_pb";
import { Time } from "./Time";
import { Button } from "./ui/button";

const Fact = ({ name, children }: { name: string; children: ReactNode }) => (
  <div>
    <dt>{name}</dt>
    <dd>{children}</dd>
  </div>
);

// The servers' names for it, as a person would say them.
const PROVEN: Record<string, string> = { oidc: "account", webhook: "a sign-in service" };

const words = (each: string[]) => each.join(", ") || <span className="muted">none</span>;

export function Account({ me }: { me: WhoAmIReply }) {
  useSettings(); // How times are written.
  const [leaving, setLeaving] = useState(false);
  const [failed, setFailed] = useState<string>();
  const here = useRef(true);
  useEffect(() => {
    here.current = true;
    return () => {
      here.current = false;
    };
  }, []);
  async function signOut() {
    if (leaving) return;
    setLeaving(true);
    setFailed(undefined);
    const why = await endSession();
    if (why === undefined) {
      forgetPages();
      await forgetMe();
    }
    // By then the page has given way to the one for signing in.
    if (!here.current) return;
    setLeaving(false);
    setFailed(why);
  }
  return (
    <Popover.Root onOpenChange={() => setFailed(undefined)}>
      <Popover.Trigger className="account-button" title={me.name}>
        {/* Drawn by the stylesheet: as text it would be a part of the button's name. */}
        <span className="initial" data-initial={[...me.name][0]} aria-hidden="true" />
        <span className="sr-only">Account of </span>
        <span className="name">{me.name}</span>
      </Popover.Trigger>
      <Popover.Portal>
        <Popover.Content align="end" sideOffset={8} collisionPadding={8} className="account" aria-label="Account">
          <div className="about">
            <p className="name">{me.name}</p>
            <dl>
              <Fact name="Signed in by">{PROVEN[me.proven] ?? me.proven}</Fact>
              <Fact name="Groups">{words(me.groups)}</Fact>
              {/* A service that decides knows of no roles here. */}
              {me.decidedBy !== "webhook" && <Fact name="Roles">{words(me.roles)}</Fact>}
              <Fact name="Permissions">{words(me.permissions)}</Fact>
              <Fact name="Rights from">{me.decidedBy === "webhook" ? "a service" : me.decidedBy}</Fact>
              <Fact name="Session ends">
                <Time at={me.expiresMs} />
              </Fact>
            </dl>
          </div>
          <div className="foot">
            <div role="alert">{failed && <p>You are still signed in. {failed}</p>}</div>
            <Button aria-disabled={leaving} className="aria-disabled:opacity-60" onClick={() => void signOut()}>
              {leaving ? "Signing out" : "Sign out"}
            </Button>
          </div>
        </Popover.Content>
      </Popover.Portal>
    </Popover.Root>
  );
}
