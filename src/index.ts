
import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";

import { timingSafeEqual } from "node:crypto";

import { config } from "./config.js";

import {
  startPairingRequest,
  disconnectPairing,
} from "./pairing.js";

import {
  resumeSavedSession,
  shutdownWorker,
  startHeartbeat,
  healthSnapshot,
} from "./worker.js";

import {
  startMovieDeliveryProcessor,
  stopMovieDeliveryProcessor,
} from "./movie-delivery.js";

import { supabase } from "./supabase.js";

const PORT = config.port;
const MAX_BODY_SIZE = 16 * 1024;

let shuttingDown = false;

type JsonObject = Record<string, unknown>;

function sendJson(
  res: ServerResponse,
  statusCode: number,
  data: JsonObject,
): void {
  if (res.headersSent || res.destroyed) return;

  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });

  res.end(JSON.stringify(data));
}

function isAuthorized(req: IncomingMessage): boolean {
  const header = req.headers.authorization;

  if (!header?.startsWith("Bearer ")) {
    return false;
  }

  const supplied = Buffer.from(header.slice(7));
  const expected = Buffer.from(config.workerApiToken);

  if (supplied.length !== expected.length) {
    return false;
  }

  return timingSafeEqual(supplied, expected);
}

async function readJsonBody(
  req: IncomingMessage,
): Promise<JsonObject> {
  const chunks: Buffer[] = [];
  let totalSize = 0;

  for await (const chunk of req) {
    const buffer = Buffer.isBuffer(chunk)
      ? chunk
      : Buffer.from(chunk);

    totalSize += buffer.length;

    if (totalSize > MAX_BODY_SIZE) {
      throw new Error("BODY_TOO_LARGE");
    }

    chunks.push(buffer);
  }

  if (totalSize === 0) {
    return {};
  }

  const parsed: unknown = JSON.parse(
    Buffer.concat(chunks).toString("utf8"),
  );

  if (
    typeof parsed !== "object" ||
    parsed === null ||
    Array.isArray(parsed)
  ) {
    throw new Error("INVALID_BODY");
  }

  return parsed as JsonObject;
}

function isValidUuid(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
      value,
    )
  );
}

async function handleStatusRequest(
  res: ServerResponse,
): Promise<void> {
  const snapshot = healthSnapshot();

  const { data: session, error } = await supabase
    .from("jarvis_session_state")
    .select(
      "status,connected_at,last_saved_at,updated_at",
    )
    .eq("id", 1)
    .maybeSingle();

  if (error) {
    console.error(
      "Could not retrieve session status:",
      error.message,
    );

    sendJson(res, 503, {
      success: false,
      error: "Could not retrieve session status",
    });

    return;
  }

  const sessionStatus =
    typeof session?.status === "string"
      ? session.status
      : "unknown";

  const connected =
    sessionStatus === "connected" &&
    snapshot.socket_active === true;

  sendJson(res, 200, {
    success: true,
    service: "NEXORA WhatsApp Worker",

    worker: {
      status: snapshot.status,
      active_mode: snapshot.active_mode,
      socket_active: snapshot.socket_active,
      heartbeat_at: snapshot.heartbeat_at,
    },

    whatsapp: {
      connected,
      session_status: sessionStatus,
      connected_at: session?.connected_at ?? null,
      last_saved_at: session?.last_saved_at ?? null,
      updated_at: session?.updated_at ?? null,
    },

    timestamp: new Date().toISOString(),
  });
}

async function handleRequest(
  req: IncomingMessage,
  res: ServerResponse,
): Promise<void> {
  const method = req.method || "GET";

  const pathname = new URL(
    req.url || "/",
    `http://${req.headers.host || "localhost"}`,
  ).pathname;

  // Public health endpoint
  if (method === "GET" && pathname === "/health") {
    sendJson(res, 200, {
      success: true,
      service: "NEXORA WhatsApp Worker",
      status: shuttingDown ? "shutting_down" : "running",
      timestamp: new Date().toISOString(),
    });

    return;
  }

  if (shuttingDown) {
    sendJson(res, 503, {
      success: false,
      error: "Worker is shutting down",
    });

    return;
  }

  // API authentication
  if (!isAuthorized(req)) {
    sendJson(res, 401, {
      success: false,
      error: "Unauthorized",
    });

    return;
  }

  // Authenticated worker status endpoint
  if (method === "GET" && pathname === "/status") {
    await handleStatusRequest(res);
    return;
  }

  if (method !== "POST") {
    sendJson(res, 405, {
      success: false,
      error: "Method not allowed",
    });

    return;
  }

  // Start pairing
  if (pathname === "/pairing/start") {
    const body = await readJsonBody(req);

    if (!isValidUuid(body.pairingId)) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid pairingId",
      });

      return;
    }

    if (body.method !== "qr" && body.method !== "code") {
      sendJson(res, 400, {
        success: false,
        error: "Method must be qr or code",
      });

      return;
    }

    await startPairingRequest(
      body.pairingId,
      body.method,
    );

    sendJson(res, 200, {
      success: true,
      message: "Pairing request accepted",
    });

    return;
  }

  // Disconnect while preserving saved authentication
  if (pathname === "/pairing/disconnect") {
    const body = await readJsonBody(req);

    if (body.preserveSession !== true) {
      sendJson(res, 400, {
        success: false,
        error: "preserveSession must be true",
      });

      return;
    }

    await disconnectPairing(true);

    sendJson(res, 200, {
      success: true,
      message: "Worker disconnected. Saved session preserved.",
    });

    return;
  }

  sendJson(res, 404, {
    success: false,
    error: "Endpoint not found",
  });
}

const server = createServer((req, res) => {
  void handleRequest(req, res).catch((error: unknown) => {
    const message =
      error instanceof Error ? error.message : "";

    if (message === "BODY_TOO_LARGE") {
      sendJson(res, 413, {
        success: false,
        error: "Request body too large",
      });

      return;
    }

    if (
      error instanceof SyntaxError ||
      message === "INVALID_BODY"
    ) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid JSON request",
      });

      return;
    }

    console.error(
      "Request processing failed:",
      message,
    );

    sendJson(res, 500, {
      success: false,
      error: "Internal server error",
    });
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`NEXORA Worker listening on port ${PORT}`);

  void (async () => {
    try {
      // Start worker heartbeat
      await startHeartbeat();

      console.log("Worker heartbeat started.");

      // Recover only previously active sessions
      const { data: session, error } = await supabase
        .from("jarvis_session_state")
        .select("status")
        .eq("id", 1)
        .maybeSingle();

      if (error) {
        throw error;
      }

      if (
        session?.status === "connected" ||
        session?.status === "connecting"
      ) {
        console.log("Resuming saved WhatsApp session...");

        await resumeSavedSession();
      } else {
        console.log("No active session to resume.");
      }
    } catch (error) {
      console.error(
        "Worker startup initialization failed:",
        error instanceof Error
          ? error.message
          : "Unknown error",
      );
    }

    // Start the movie queue processor.
    // It waits until WhatsApp is connected before claiming tasks.
    try {
      startMovieDeliveryProcessor();
    } catch (error) {
      console.error(
        "Movie delivery processor startup failed:",
        error instanceof Error
          ? error.message
          : "Unknown error",
      );
    }
  })();
});

async function gracefulShutdown(
  signal: string,
): Promise<void> {
  if (shuttingDown) return;

  shuttingDown = true;

  console.log(`Received ${signal}. Shutting down...`);

  // Stop accepting new movie delivery tasks.
  stopMovieDeliveryProcessor();

  const closePromise = new Promise<void>((resolve) => {
    server.close(() => resolve());
  });

  server.closeIdleConnections();

  try {
    await shutdownWorker();

    console.log("Worker shutdown completed.");
  } catch (error) {
    console.error(
      "Worker shutdown failed:",
      error instanceof Error
        ? error.message
        : "Unknown error",
    );
  }

  await closePromise;

  process.exit(0);
}

process.on("SIGTERM", () => {
  void gracefulShutdown("SIGTERM");
});

process.on("SIGINT", () => {
  void gracefulShutdown("SIGINT");
});
