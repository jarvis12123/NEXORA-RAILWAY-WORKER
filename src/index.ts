
import {
  createServer,
  type IncomingMessage,
  type ServerResponse
} from "node:http";

import { timingSafeEqual } from "node:crypto";

import { config } from "./config.js";

import {
  startPairingRequest,
  disconnectPairing
} from "./pairing.js";

import {
  shutdownWorker,
  startHeartbeat,
  healthSnapshot
} from "./worker.js";

import {
  forgetSavedSession
} from "./session.js";

import { supabase } from "./supabase.js";

const PORT = config.port;
const MAX_BODY_SIZE = 16 * 1024;

let shuttingDown = false;

type JsonObject = Record<string, unknown>;

function sendJson(
  res: ServerResponse,
  statusCode: number,
  data: JsonObject
): void {
  if (res.headersSent || res.destroyed) {
    return;
  }

  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff"
  });

  res.end(JSON.stringify(data));
}

function isAuthorized(
  req: IncomingMessage
): boolean {
  const header = req.headers.authorization;

  if (!header?.startsWith("Bearer ")) {
    return false;
  }

  const supplied = Buffer.from(
    header.slice(7)
  );

  const expected = Buffer.from(
    config.workerApiToken
  );

  if (supplied.length !== expected.length) {
    return false;
  }

  return timingSafeEqual(
    supplied,
    expected
  );
}

async function readJsonBody(
  req: IncomingMessage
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
    Buffer.concat(chunks).toString("utf8")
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

function isValidUuid(
  value: unknown
): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(value)
  );
}

function isValidSessionId(
  value: unknown
): value is string {
  return (
    typeof value === "string" &&
    value.length >= 8 &&
    value.length <= 128 &&
    /^[a-zA-Z0-9_-]+$/.test(value)
  );
}

async function handleStatusRequest(
  res: ServerResponse,
  url: URL
): Promise<void> {
  const botId = url.searchParams.get("botId");
  const sessionId = url.searchParams.get("sessionId");

  if (
    !isValidUuid(botId) ||
    !isValidSessionId(sessionId)
  ) {
    sendJson(res, 400, {
      success: false,
      error: "Valid botId and sessionId are required."
    });

    return;
  }

  const snapshot = healthSnapshot();

  const { data: session, error } =
    await supabase
      .from("jarvis_bot_session_state")
      .select(
        "bot_id,session_id,status,account_jid,connected_at,last_saved_at,updated_at"
      )
      .eq("bot_id", botId)
      .eq("session_id", sessionId)
      .maybeSingle();

  if (error) {
    console.error(
      "Could not retrieve bot session status:",
      error.message
    );

    sendJson(res, 503, {
      success: false,
      error: "Could not retrieve session status."
    });

    return;
  }

  if (!session) {
    sendJson(res, 404, {
      success: false,
      error: "Bot session was not found."
    });

    return;
  }

  sendJson(res, 200, {
    success: true,
    service: "NEXORA WhatsApp Worker",

    worker: {
      status: snapshot.status,
      active_mode: snapshot.active_mode,
      socket_active: snapshot.socket_active,
      active_sessions: snapshot.active_sessions,
      starting_sessions: snapshot.starting_sessions,
      max_active_sessions: snapshot.max_active_sessions,
      heartbeat_at: snapshot.heartbeat_at
    },

    whatsapp: {
      session_status: session.status,
      account_jid: session.account_jid,
      connected_at: session.connected_at,
      last_saved_at: session.last_saved_at,
      updated_at: session.updated_at
    },

    timestamp: new Date().toISOString()
  });
}

async function handleRequest(
  req: IncomingMessage,
  res: ServerResponse
): Promise<void> {
  const method = req.method || "GET";

  const url = new URL(
    req.url || "/",
    `http://${req.headers.host || "localhost"}`
  );

  const pathname = url.pathname;

  // Public health endpoint.
  if (
    method === "GET" &&
    pathname === "/health"
  ) {
    const snapshot = healthSnapshot();

    sendJson(res, 200, {
      success: true,
      service: "NEXORA WhatsApp Worker",
      status: shuttingDown
        ? "shutting_down"
        : "running",
      active_sessions: snapshot.active_sessions,
      heartbeat_at: snapshot.heartbeat_at,
      timestamp: new Date().toISOString()
    });

    return;
  }

  if (shuttingDown) {
    sendJson(res, 503, {
      success: false,
      error: "Worker is shutting down."
    });

    return;
  }

  // All private endpoints require the Worker API token.
  if (!isAuthorized(req)) {
    sendJson(res, 401, {
      success: false,
      error: "Unauthorized."
    });

    return;
  }

  // Session status endpoint.
  if (
    method === "GET" &&
    pathname === "/status"
  ) {
    await handleStatusRequest(res, url);
    return;
  }

  if (method !== "POST") {
    sendJson(res, 405, {
      success: false,
      error: "Method not allowed."
    });

    return;
  }

  // Start QR or Pair Code pairing.
  if (pathname === "/pairing/start") {
    const body = await readJsonBody(req);

    if (!isValidUuid(body.botId)) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid botId."
      });

      return;
    }

    if (!isValidSessionId(body.sessionId)) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid sessionId."
      });

      return;
    }

    if (!isValidUuid(body.pairingId)) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid pairingId."
      });

      return;
    }

    if (
      body.method !== "qr" &&
      body.method !== "code"
    ) {
      sendJson(res, 400, {
        success: false,
        error: "Method must be qr or code."
      });

      return;
    }

    await startPairingRequest(
      body.botId,
      body.sessionId,
      body.pairingId,
      body.method
    );

    sendJson(res, 200, {
      success: true,
      message: "Pairing request accepted."
    });

    return;
  }

  // Cancel temporary pairing.
  // Saved WhatsApp authentication is preserved.
  if (pathname === "/pairing/disconnect") {
    const body = await readJsonBody(req);

    if (!isValidUuid(body.botId)) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid botId."
      });

      return;
    }

    if (!isValidSessionId(body.sessionId)) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid sessionId."
      });

      return;
    }

    if (body.preserveSession !== true) {
      sendJson(res, 400, {
        success: false,
        error: "preserveSession must be true."
      });

      return;
    }

    await disconnectPairing(
      body.botId,
      body.sessionId,
      true
    );

    sendJson(res, 200, {
      success: true,
      message:
        "Pairing socket disconnected. Saved session preserved."
    });

    return;
  }

  // Forget saved WhatsApp session.
  // This endpoint is protected by Worker API authentication.
  if (pathname === "/session/forget") {
    const body = await readJsonBody(req);

    if (!isValidUuid(body.botId)) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid botId."
      });

      return;
    }

    if (!isValidSessionId(body.sessionId)) {
      sendJson(res, 400, {
        success: false,
        error: "Invalid sessionId."
      });

      return;
    }

    await forgetSavedSession(
      body.botId,
      body.sessionId
    );

    sendJson(res, 200, {
      success: true,
      status: "logged_out",
      message:
        "Saved WhatsApp credentials removed."
    });

    return;
  }

  sendJson(res, 404, {
    success: false,
    error: "Endpoint not found."
  });
}

const server = createServer((req, res) => {
  void handleRequest(req, res).catch(
    (error: unknown) => {
      const message =
        error instanceof Error
          ? error.message
          : "";

      if (message === "BODY_TOO_LARGE") {
        sendJson(res, 413, {
          success: false,
          error: "Request body too large."
        });

        return;
      }

      if (
        error instanceof SyntaxError ||
        message === "INVALID_BODY"
      ) {
        sendJson(res, 400, {
          success: false,
          error: "Invalid JSON request."
        });

        return;
      }

      const expectedErrors = [
        "Invalid bot, session, or pairing identifier.",
        "Invalid pairing method.",
        "Invalid pairing identifiers.",
        "Bot instance was not found.",
        "This Bot is not available for pairing.",
        "Bot session was not found.",
        "This session is already connected.",
        "This session already has a pairing operation in progress.",
        "Pairing request was not found.",
        "Pairing request is no longer available. Create a new request.",
        "Pairing method does not match the request.",
        "Pairing expiry is unavailable.",
        "Pairing request has expired.",
        "Encrypted phone number is unavailable.",
        "Stored phone number is invalid.",
        "Pairing request was already claimed or is no longer active.",
        "Invalid bot or session identifier.",
        "Invalid bot ID.",
        "Invalid session ID.",
        "Session preservation must be explicitly enabled.",
        "Pairing startup is still in progress. Please retry.",
        "A pairing process already exists for this session.",
        "Worker pairing capacity reached. Please retry later.",
        "This session already contains registered credentials. Create a fresh session to pair again.",
        "Worker is shutting down.",
        "Could not verify the Bot session.",
        "Could not remove saved WhatsApp credentials.",
        "Could not update the WhatsApp session status.",
        "Could not clear the old pairing information."
      ];

      if (
        error instanceof Error &&
        expectedErrors.includes(message)
      ) {
        sendJson(res, 409, {
          success: false,
          error: message
        });

        return;
      }

      console.error(
        "Request processing failed:",
        message
      );

      sendJson(res, 500, {
        success: false,
        error: "Internal server error."
      });
    }
  );
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(
    `NEXORA Worker listening on port ${PORT}`
  );

  void startHeartbeat()
    .then(() => {
      console.log(
        "Worker heartbeat started."
      );

      console.log(
        "Pairing-only mode enabled. Saved sessions will not be resumed by this Worker."
      );
    })
    .catch((error: unknown) => {
      console.error(
        "Worker heartbeat startup failed:",
        error instanceof Error
          ? error.message
          : "Unknown error"
      );
    });
});

async function gracefulShutdown(
  signal: string
): Promise<void> {
  if (shuttingDown) {
    return;
  }

  shuttingDown = true;

  console.log(
    `Received ${signal}. Shutting down...`
  );

  const closePromise = new Promise<void>(
    (resolve) => {
      server.close(() => resolve());
    }
  );

  server.closeIdleConnections();

  try {
    await shutdownWorker();

    console.log(
      "Worker shutdown completed."
    );
  } catch (error) {
    console.error(
      "Worker shutdown failed:",
      error instanceof Error
        ? error.message
        : "Unknown error"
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
