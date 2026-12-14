
import {
  createServer,
  type IncomingMessage,
  type ServerResponse
} from "node:http";

import { timingSafeEqual } from "node:crypto";
import { config } from "./config.js";
import { supabase } from "./supabase.js";
import {
  startPairingRequest,
  disconnectPairing
} from "./pairing.js";
import {
  healthSnapshot,
  resumeSavedSession,
  startHeartbeat
} from "./worker.js";

function send(
  res: ServerResponse,
  status: number,
  body: Record<string, unknown>
): void {
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff"
  });

  res.end(JSON.stringify(body));
}

function authorized(req: IncomingMessage): boolean {
  const header = req.headers.authorization || "";
  const expected = `Bearer ${config.workerApiToken}`;

  const a = Buffer.from(header);
  const b = Buffer.from(expected);

  return a.length === b.length && timingSafeEqual(a, b);
}

async function readBody(
  req: IncomingMessage
): Promise<Record<string, unknown>> {
  let raw = "";

  for await (const chunk of req) {
    raw += chunk.toString();

    if (raw.length > 16_384) {
      throw new Error("Request body too large.");
    }
  }

  const parsed: unknown = JSON.parse(raw || "{}");

  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Invalid request body.");
  }

  return parsed as Record<string, unknown>;
}

const server = createServer(async (req, res) => {
  const path = new URL(
    req.url || "/",
    "http://localhost"
  ).pathname;

  if (req.method === "GET" && path === "/health") {
    send(res, 200, healthSnapshot());
    return;
  }

  if (!authorized(req)) {
    send(res, 401, { ok: false, error: "Unauthorized." });
    return;
  }

  if (req.method !== "POST") {
    send(res, 405, { ok: false, error: "Method not allowed." });
    return;
  }

  try {
    const body = await readBody(req);

    if (path === "/v1/pairing/start") {
      const pairingId = body.pairingId;
      const method = body.method;

      if (
        typeof pairingId !== "string" ||
        !/^[0-9a-f-]{36}$/i.test(pairingId) ||
        (method !== "qr" && method !== "code")
      ) {
        send(res, 400, {
          ok: false,
          error: "Invalid pairing request."
        });
        return;
      }

      await startPairingRequest(pairingId, method);

      send(res, 202, {
        ok: true,
        pairingId,
        message: "Pairing request accepted."
      });
      return;
    }

    if (path === "/v1/pairing/disconnect") {
      await disconnectPairing(body.preserveSession === true);

      send(res, 200, {
        ok: true,
        preserved: true
      });
      return;
    }

    send(res, 404, {
      ok: false,
      error: "Endpoint not found."
    });
  } catch (error) {
    const message =
      error instanceof Error
        ? error.message
        : "Request failed.";

    const status =
      message.includes("already active") ? 409 :
      message.includes("expired") ? 410 :
      message.includes("not found") ? 404 :
      400;

    send(res, status, {
      ok: false,
      error: message
    });
  }
});

async function start(): Promise<void> {
  await startHeartbeat();

  server.listen(config.port, "0.0.0.0", () => {
    console.log(`NEXORA Worker listening on port ${config.port}`);
  });

  const { data: session } = await supabase
    .from("jarvis_session_state")
    .select("status")
    .eq("id", 1)
    .maybeSingle();

  if (session?.status === "connected") {
    await resumeSavedSession().catch(() => {
      console.error("Saved session could not be resumed.");
    });
  }
}

process.on("SIGTERM", () => {
  server.close();
});

process.on("SIGINT", () => {
  server.close();
});

start().catch((error) => {
  console.error(
    "Worker startup failed:",
    error instanceof Error ? error.message : "Unknown error."
  );

  process.exit(1);
});
