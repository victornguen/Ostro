import { DropdownMenu } from "radix-ui";
import { useId } from "react";
import { nodeName } from "../api/clock";
import { CHOICES, changeSettings, type Settings, useSettings } from "../api/settings";
import type { Head } from "../gen/console_pb";
import { Button } from "./ui/button";
import { cn } from "./ui/cn";

// A setting's name, the words of its choices, and, where the name does not tell it, what it is about.
const WORDS: { [K in keyof Settings]: [string, Record<Settings[K], string>, string?] } = {
  theme: ["Theme", { system: "System", light: "Light", dark: "Dark" }],
  motion: ["Animation", { full: "Full", simple: "Simple" }],
  updates: ["Updates", { 1000: "Every 1 s", 2000: "Every 2 s", 5000: "Every 5 s", 0: "Paused" }],
  times: ["Times", { local: "Local", utc: "UTC" }],
  shortcuts: ["Shortcut keys", { on: "On", off: "Off" }, "/ finds a run by its key or number"],
};

// `head` is what the top bar reads, so that the two say the same of the leader.
export function SettingsMenu({ head }: { head?: Head }) {
  const current = useSettings();
  const id = useId();
  return (
    // Not modal: a modal menu hides the page from assistive tools while its links can still take focus.
    <DropdownMenu.Root modal={false}>
      <DropdownMenu.Trigger asChild>
        <Button variant="shell" aria-label="Settings" title="Settings">
          <svg viewBox="0 0 16 16" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.5">
            <path d="M2 5h5.5M11.5 5H14M2 11h2.5M8.5 11H14" strokeLinecap="round" />
            <circle cx="9.5" cy="5" r="2" />
            <circle cx="6.5" cy="11" r="2" />
          </svg>
        </Button>
      </DropdownMenu.Trigger>
      <DropdownMenu.Portal>
        <DropdownMenu.Content
          align="end"
          sideOffset={8}
          className={cn(
            "z-10 max-h-(--radix-dropdown-menu-content-available-height) min-w-52 overflow-y-auto p-1.5",
            "rounded-sheet border border-rule bg-over text-ink shadow-over",
          )}
        >
          {/* Where the top bar has no room for it. */}
          {head && (
            <DropdownMenu.Label className="max-w-64 px-2 pt-2 pb-1 text-ink-2 text-[0.8125rem] min-[961px]:hidden">
              {head.epoch === undefined ? (
                "No leader"
              ) : (
                <>
                  Leader <b>{nodeName(head.leader)}</b>, epoch {String(head.epoch)}
                </>
              )}
            </DropdownMenu.Label>
          )}
          {(Object.keys(CHOICES) as (keyof Settings)[]).map((name) => {
            const [title, words, about] = WORDS[name] as [string, Record<string, string>, string?];
            return (
              <DropdownMenu.RadioGroup
                key={name}
                aria-labelledby={`${id}${name}`}
                aria-describedby={about && `${id}${name}about`}
                value={String(current[name])}
                onValueChange={(picked) =>
                  changeSettings({ [name]: CHOICES[name].find((choice) => String(choice) === picked) })
                }
              >
                <DropdownMenu.Label id={`${id}${name}`} className="px-2 pt-2.5 pb-1 font-medium text-ink-3 text-xs">
                  {title}
                </DropdownMenu.Label>
                {about && (
                  <DropdownMenu.Label id={`${id}${name}about`} className="max-w-64 px-2 pb-1 text-ink-2 text-xs">
                    {about}
                  </DropdownMenu.Label>
                )}
                {CHOICES[name].map((choice) => (
                  <DropdownMenu.RadioItem
                    key={choice}
                    value={String(choice)}
                    className={cn(
                      "relative flex cursor-pointer select-none items-center rounded-small py-1 pr-3 pl-7",
                      "text-[0.8125rem] -outline-offset-2 data-[state=checked]:font-medium",
                      "data-highlighted:bg-[light-dark(var(--select),var(--raised))]",
                    )}
                  >
                    <DropdownMenu.ItemIndicator className="absolute left-2 text-accent">
                      <svg viewBox="0 0 12 12" className="size-3" aria-hidden="true" fill="none" stroke="currentColor">
                        <path
                          d="M2 6.5l2.5 2.5L10 3.5"
                          strokeWidth="1.6"
                          strokeLinecap="round"
                          strokeLinejoin="round"
                        />
                      </svg>
                    </DropdownMenu.ItemIndicator>
                    {words[String(choice)]}
                  </DropdownMenu.RadioItem>
                ))}
              </DropdownMenu.RadioGroup>
            );
          })}
        </DropdownMenu.Content>
      </DropdownMenu.Portal>
    </DropdownMenu.Root>
  );
}
