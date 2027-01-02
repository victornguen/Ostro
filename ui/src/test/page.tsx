// What the tests of whole pages share. It imports the app, and so is only for a test that stands in for the transport.
import { QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { render, screen } from "@testing-library/react";
import { vi } from "vitest";
import { queryClient } from "../api/client";
import { router } from "../router";

// The router's own: the one it gets when it is mounted cannot finish a load after it is gone.
const { startTransition } = router;

// The app at an address, and with a heading given, once the page has it.
export async function mount(path: string, heading?: string) {
  // At the address before anything is drawn: the router keeps the page it drew last, and would draw that one first,
  // whose questions to the node would count as this test's.
  router.startTransition = startTransition;
  router.history.push(path);
  await router.load();
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  if (heading !== undefined) await screen.findByRole("heading", { level: 1, name: heading });
}

// jsdom cannot scroll or measure.
export function stubLayout() {
  vi.stubGlobal("scrollTo", () => {});
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
}

// jsdom has the element, but not the calls that open and close it.
export function standInForDialog() {
  HTMLDialogElement.prototype.showModal = function () {
    this.open = true;
  };
  HTMLDialogElement.prototype.close = function () {
    this.open = false;
    this.dispatchEvent(new Event("close"));
  };
}
