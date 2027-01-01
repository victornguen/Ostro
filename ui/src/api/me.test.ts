import { expect, test } from "vitest";
import { endedWords, nextPath, otherAddress } from "./me";

test.each(["/", "/flows/f", "/runs?flow=f&state=failed#find-run", "/runs/7?task=a%20b", "/authors", "/flows/auth/x"])(
  "%s is come back to",
  (path) => {
    expect(nextPath(path)).toBe(path);
  },
);

test.each([
  undefined,
  "",
  "flows",
  "//evil.example",
  "/flows//evil.example",
  "/\\evil.example",
  "https://evil.example/",
  "javascript:alert(1)",
  "/\t/evil.example",
  "/\n/evil.example",
  "/a\u0000b",
  "/a b",
  '/a"b',
  "/\u00e9",
  `/${"x".repeat(2048)}`,
  // The sign-in page itself would be come back to for ever.
  "/signin",
  "/signin?next=/flows",
  "/signin/",
  "/flows/../signin",
  // Nor is what opens and ends a session, by whatever way a browser gets there.
  "/auth/login",
  "/auth/logout?next=/flows",
  "/./auth/login",
  "/flows/%2e%2e/auth/logout",
])("%j leads to the first page", (asked) => {
  expect(nextPath(asked)).toBe("/");
});

test("the console's right address is read out of the server's refusal, and nothing but an address is", () => {
  const says = (address: string) => `This console is at ${address}: sign in and out there.`;
  expect(otherAddress(says("https://console.example.com"))).toBe("https://console.example.com");
  expect(otherAddress(says("http://localhost:7484"))).toBe("http://localhost:7484");
  for (const wrong of ["javascript:alert(1)", "console.example.com", "https://", "https://a.example.com/path"])
    expect(otherAddress(says(wrong)), wrong).toBeUndefined();
  expect(otherAddress("This token is not in the server's file of tokens.")).toBeUndefined();
});

test("the server's words about an ended session are told, and its words for programs are not", () => {
  expect(endedWords("the session no longer counts: sign in again")).toBe(
    "The session no longer counts: sign in again.",
  );
  expect(endedWords("no token: this server takes `authorization: Bearer TOKEN`")).toBe("Your session has ended.");
  expect(endedWords("")).toBe("Your session has ended.");
});
