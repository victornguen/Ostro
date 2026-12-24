import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { loadEnv } from "vite";
import { defineConfig } from "vitest/config";
import { PROJECT } from "./src/api/project";

// A server of the local stack. It refuses a call whose Origin is not its own host, hence the header.
const server = "http://127.0.0.1:7481";

export default defineConfig(({ command, mode }) => ({
  // `VITE_FIXTURE=1 npm run dev` shows made-up data and needs no servers. Never part of a build.
  resolve: {
    alias:
      command === "serve" && mode === "development" && loadEnv(mode, ".").VITE_FIXTURE === "1"
        ? [{ find: "@connectrpc/connect-web", replacement: "/src/dev/fixture.ts" }]
        : [],
  },
  plugins: [react(), tailwindcss()],
  // The servers' content policy allows no `data:` font, and Vite would inline a small one.
  build: { assetsInlineLimit: 0 },
  server: {
    proxy: {
      [`/${PROJECT.toLowerCase()}.console.v1.Console`]: {
        target: server,
        changeOrigin: true,
        headers: { origin: server },
      },
    },
  },
  test: { environment: "jsdom", include: ["src/**/*.test.{ts,tsx}"] },
}));
