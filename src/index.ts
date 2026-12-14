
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
  startHeartbeat,
  shutdownWorker
} from "./worker.js";

function send(
  res: ServerResponse,
  status: number,
  body: Record<string, unknown>
): void {
  if (res.headersSent) return;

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

  const suppliedBuffer = Buffer.from(header);
  const expectedBuffer = Buffer.from(expected);

  return (
    suppliedBuffer.length === expectedBuffer.length &&
    timingSafeEqual(suppliedBuffer, expectedBuffer)
  );
}

async function readBody(
  req: IncomingMessage
): Promise<Record<string, unknown>> {
  let raw = "";

  for await (const chunk of req) {
    raw += chunk.toString();

    if (Buffer.byteLength(raw, "utf8") > 16_384) {
      throw new Error("Request body too large.");
    }
  }

  let parsed: unknown;

  try {
    parsed = JSON.parse(raw || "{}");
  } catch {
    throw new Error("Invalid JSON request body.");
  }

  if (
    !parsed ||
    typeof parsed !== "object" ||
    Array.isArray(parsed)
  ) {
    throw new Error("Invalid request body.");
  }

  return parsed as Record<string, unknown>;
}

function getErrorResponse(error: unknown): {
  status: number;
  message: string;
} {
  const message =
    error instanceof Error ? error.message : "";

  if (message.includes("already active")) {
    return {
      status: 409,
      message: "A WhatsApp connection is already active."
    };
  }

  if (message.includes("expired")) {
    return {
      status: 410,
      message: "The pairing request has expired."
    };
  }

  if (message.includes("not found")) {
    return {
      status: 404,
      message: "Pairing request was not found."
    };
  }

  if (
    message.includes("Invalid") ||
    message.includes("unavailable") ||
    message.includes("no longer active")
  ) {
    return {
      status: 400,
      message
    };
  }

  console.error("Worker request failed.");

  return {
    status: 500,
    message: "Internal worker error."
  };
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
    send(res, 401, {
      ok: false,
      error: "Unauthorized."
    });
    return;
  }

  if (req.method !== "POST") {
    send(res, 405, {
      ok: false,
      error: "Method not allowed."
    });
    return;
  }

  try {
    const body = await readBody(req);

    if (path === "/v1/pairing/start") {
      const pairingId = body.pairingId;
      const method = body.method;

      if (
        typeof pairingId !== "string" ||
        !/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(pairingId) ||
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
      if (body.preserveSession !== true) {
        send(res, 400, {
          ok: false,
          error: "Session preservation must be enabled."
        });
        return;
      }

      await disconnectPairing(true);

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
    const result = getErrorResponse(error);

    send(res, result.status, {
      ok: false,
      error: result.message
    });
  }
});

let stopping = false;

async function stop(signal: string): Promise<void> {
  if (stopping) return;

  stopping = true;

  console.log(`Received ${signal}. Shutting down worker.`);

  const serverClosed = new Promise<void>((resolve) => {
    server.close(() => resolve());
  });

  try {
    await shutdownWorker();
  } catch {
    console.error("Worker shutdown cleanup failed.");
  }

  await serverClosed;

  process.exit(0);
}

async function start(): Promise<void> {
  await startHeartbeat();

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);

    server.listen(config.port, "0.0.0.0", () => {
      server.removeListener("error", reject);
      console.log(
        `NEXORA Worker listening on port ${config.port}`
      );
      resolve();
    });
  });

  const { data: session, error } = await supabase
    .from("jarvis_session_state")
    .select("status")
    .eq("id", 1)
    .maybeSingle();

  if (error) {
    throw new Error("Could not read saved session state.");
  }

  if (
    session?.status === "connected" ||
    session?.status === "connecting" ||
    session?.status === "disconnected"
  ) {
    await resumeSavedSession().catch(() => {
      console.error("Saved session could not be resumed.");
    });
  }
}

process.once("SIGTERM", () => {
  void stop("SIGTERM");
});

process.once("SIGINT", () => {
  void stop("SIGINT");
});

start().catch((error) => {
  console.error(
    "Worker startup failed:",
    error instanceof Error ? error.message : "Unknown error."
  );

  process.exit(1);
});
