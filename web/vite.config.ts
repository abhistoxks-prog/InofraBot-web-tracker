/// <reference types="vitest/config" />
import fs from "node:fs";
import path from "node:path";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

function readLocalBootstrapKey(): string {
  if (process.env.VITE_DEV_API_KEY) return process.env.VITE_DEV_API_KEY.trim();
  try {
    const envPath = path.resolve(__dirname, "../.env");
    const raw = fs.readFileSync(envPath, "utf8");
    const match = raw.match(/^BOOTSTRAP_ADMIN_API_KEY=(.+)$/m);
    return match ? match[1].trim().replace(/^["']|["']$/g, "") : "";
  } catch {
    return "";
  }
}

const proxyTarget = process.env.VITE_API_PROXY_TARGET || "http://localhost:8000";
const devBootstrapKey = readLocalBootstrapKey();

export default defineConfig({
  plugins: [react(), tailwindcss()],
  test: {
    environment: "jsdom",
    globals: true,
    setupFiles: "./src/test/setup.ts",
  },
  server: {
    port: 5173,
    proxy: {
      "/v1": {
        target: proxyTarget,
        changeOrigin: true,
        configure: (proxy) => {
          if (!devBootstrapKey) return;
          proxy.on("proxyReq", (proxyReq) => {
            if (!proxyReq.getHeader("authorization")) {
              proxyReq.setHeader("Authorization", `Bearer ${devBootstrapKey}`);
            }
          });
        },
      },
      "/health": {
        target: proxyTarget,
        changeOrigin: true,
      },
      "/metrics": {
        target: proxyTarget,
        changeOrigin: true,
      },
    },
  },
});
