// The one page of a person who is not signed in at a server that asks who calls: the ways in that it has, or that it has
// none.
import { useRouter, useSearch } from "@tanstack/react-router";
import { type FormEvent, type ReactNode, useEffect, useId, useRef, useState } from "react";
import { forgetPages, isOut, type Me, renewMe, serverWords } from "../api/client";
import { endedWords, nextPath, otherAddress, SIGN_IN, sendToken, useMe, useWait } from "../api/me";
import { PROJECT } from "../api/project";
import { sentence } from "../api/remark";
import { useTitle } from "../components/PageHead";
import { LabelledField } from "../components/ParamField";
import { Button, buttonClass } from "../components/ui/button";
import { cn } from "../components/ui/cn";

const withNext = (path: string, next: string) => `${path}?next=${encodeURIComponent(next)}`;

// The one thing to do here: as high as the field, and larger than a button among others.
const WAY = "h-9.5 w-full text-sm";

export function SignIn() {
  const next = nextPath(useSearch({ from: SIGN_IN }).next);
  const { data: me, error, isFetched } = useMe();
  const wait = useWait();
  const router = useRouter();
  useTitle("Sign in");
  useEffect(forgetPages, []);
  // Signed in, here or in another tab, or nobody has to be.
  const inside = me !== undefined && !isOut(me);
  useEffect(() => {
    if (inside) router.history.replace(next);
  }, [inside, next, router]);
  // A question without an answer forgets why each time it is asked again.
  const [held, setHeld] = useState<Error>();
  if (error && error !== held) setHeld(error);
  const ended = useId();
  if (inside || wait === "short") return null;
  const words = serverWords(error ?? held);
  return (
    <div className="signin sheet">
      <div className="top">
        {/* It has the focus when a page has given way to this one, and is read with why. */}
        <h1 tabIndex={-1} aria-describedby={me?.ended === undefined ? undefined : ended}>
          Sign in
        </h1>
        <p>
          to the console at <b>{location.host}</b>
        </p>
      </div>
      {me?.ended !== undefined && (
        <p id={ended} className="ended is-warned">
          {endedWords(me.ended)}
        </p>
      )}
      {me ? (
        <Ways me={me} next={next} />
      ) : !isFetched ? (
        <p className="no-way">Waiting for the first answer.</p>
      ) : (
        <p role="status" className="no-way is-silent">
          {words ? sentence(`The server cannot answer: ${words}`) : "No server has answered yet."} The page keeps
          asking.
        </p>
      )}
    </div>
  );
}

const Setting = ({ name }: { name: string }) => <span className="mono">{`${PROJECT.toUpperCase()}_${name}`}</span>;

function Ways({ me: { reply }, next }: { me: Me; next: string }) {
  const path = (way: string) => reply?.ways.find((each) => each.way === way)?.path;
  const [provider, token] = [path("provider"), path("token")];
  if (!reply) {
    return (
      <NoWay>
        <p>
          <strong>This server cannot sign a person in from a browser.</strong> It asks who calls, and is older than
          browser sign-in. The command line works with a token.
        </p>
      </NoWay>
    );
  }
  if (!provider && !token) {
    return (
      <NoWay>
        <p>
          <strong>This console has no sign-in for a browser.</strong> The command line works with a token.
        </p>
        <p>
          Whoever runs this server can bring one here with the settings <Setting name="SESSION_KEY_FILE" /> and{" "}
          <Setting name="CONSOLE_URL" />.
        </p>
      </NoWay>
    );
  }
  return (
    <>
      {provider && (
        <div className="way">
          <a className={cn(buttonClass({ variant: "primary" }), WAY, "no-underline")} href={withNext(provider, next)}>
            Sign in with your account
          </a>
          <p className="hint">Through your sign-in provider, and back here.</p>
        </div>
      )}
      {provider && token && <p className="or">or</p>}
      {token && <TokenForm path={token} next={next} only={!provider} />}
    </>
  );
}

const NoWay = ({ children }: { children: ReactNode }) => <div className="no-way">{children}</div>;

// The token is read from its field, sent and forgotten: it is in no state, and the field has no name by which a form
// that the browser sent by itself would put it into the address.
function TokenForm({ path, next, only }: { path: string; next: string; only: boolean }) {
  const form = useRef<HTMLFormElement>(null);
  const [pending, setPending] = useState(false);
  const [missing, setMissing] = useState(false);
  const [refused, setRefused] = useState<string>();
  const field = () => form.current?.querySelector("input");
  async function onSubmit(event: FormEvent) {
    event.preventDefault();
    const input = field();
    if (pending || !input) return;
    setRefused(undefined);
    setMissing(!input.value.trim());
    if (!input.value.trim()) return input.focus();
    setPending(true);
    const sent = sendToken(path, input.value);
    input.value = "";
    let why = await sent;
    if (why === undefined) {
      const me = await renewMe();
      if (!me) why = "The server took the token, and did not answer who is signed in. The page keeps asking.";
      else if (isOut(me)) {
        why = "The server took the token, but this browser kept no session. It has to allow cookies for this address.";
      }
    }
    setPending(false);
    setRefused(why);
    // Gone if the page that was wanted is open by now.
    if (why !== undefined) field()?.focus();
  }
  return (
    <form ref={form} className="way" onSubmit={onSubmit} noValidate>
      <LabelledField
        label="Token"
        hint="A token from the server's tokens file. This page does not keep it."
        required
        only
        error={missing ? "Needs a token." : undefined}
      >
        {(described) => <input type="password" autoComplete="off" spellCheck={false} className="mono" {...described} />}
      </LabelledField>
      <div role="alert">{refused !== undefined && <Refused words={refused} next={next} />}</div>
      <Button
        type="submit"
        variant={only ? "primary" : "default"}
        aria-disabled={pending}
        className={cn(WAY, "mt-1.5 aria-disabled:opacity-60")}
      >
        {pending ? "Signing in" : "Sign in with a token"}
      </Button>
    </form>
  );
}

// A console opened by another of its addresses says which one signs people in: the same page there is a click away.
function Refused({ words, next }: { words: string; next: string }) {
  const address = otherAddress(words);
  if (!address) return <p className="refused">{words}</p>;
  const [before, after] = words.split(address);
  return (
    <p className="refused">
      {before}
      <a href={address + withNext(SIGN_IN, next)}>{address}</a>
      {after}
    </p>
  );
}
