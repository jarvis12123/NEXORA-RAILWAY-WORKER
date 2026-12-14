
import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";

import {
  randomUUID,
  timingSafeEqual,
  createDecipheriv,
} from "node:crypto";

import { env } from "./config/env.js";
import { requireSupabase, supabase } from "./database/supabase.js";

import {
  getLatestQr,
  getWhatsAppStatus,
  requestWhatsAppPairingCode,
  startWhatsApp,
  stopWhatsApp,
  getChatSyncSocket,
} from "./bot/connection.js";

import { safeSendText } from "./bot/safety.js";

const PORT = Number(process.env.PORT || 3000);
const TOKEN = process.env.WORKER_API_TOKEN || "";
const INSTANCE_ID = process.env.RAILWAY_REPLICA_ID || randomUUID();

const HEARTBEAT_MS = 20_000;
const PAIRING_TTL_MS = 2 * 60_000;

let activePairingId: string | null = null;
let pairingLoop: Promise<void> | null = null;
let shuttingDown = false;
let disconnecting = false;

type PairingRow = {
  pairing_id: string;
  status: string;
  requested_method: "qr" | "code";
  phone_ciphertext: string | null;
  phone_iv: string | null;
  phone_auth_tag: string | null;
};

function safeEqual(a: string, b: string): boolean {
  const left = Buffer.from(a);
  const right = Buffer.from(b);

  return (
    left.length === right.length &&
    timingSafeEqual(left, right)
  );
}

function authorized(req: IncomingMessage): boolean {
  if (!TOKEN) return false;

  const header = req.headers.authorization || "";

  return safeEqual(header, `Bearer ${TOKEN}`);
}

function json(
  res: ServerResponse,
  status: number,
  body: unknown,
): void {
  if (res.headersSent || res.destroyed) return;

  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store",
    "x-content-type-options": "nosniff",
  });

  res.end(JSON.stringify(body));
}

async function readBody(
  req: IncomingMessage,
): Promise<Record<string, unknown>> {
  let raw = "";

  for await (const chunk of req) {
    raw += chunk.toString();

    if (raw.length > 16_384) {
      throw new Error("Request body too large.");
    }
  }

  if (!raw) return {};

  let parsed: unknown;

  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error("Invalid JSON body.");
  }

  if (
    !parsed ||
    typeof parsed !== "object" ||
    Array.isArray(parsed)
  ) {
    throw new Error("Invalid JSON body.");
  }

  return parsed as Record<string, unknown>;
}

function decryptPhone(row: PairingRow): string {
  if (
    !row.phone_ciphertext ||
    !row.phone_iv ||
    !row.phone_auth_tag
  ) {
    throw new Error("Encrypted phone number is missing.");
  }

  const secret = env.sessionSecret;

  const key = /^[a-f0-9]{64}$/i.test(secret)
    ? Buffer.from(secret, "hex")
    : Buffer.from(secret, "base64");

  if (key.length !== 32) {
    throw new Error("SESSION_SECRET must be a 32-byte key.");
  }

  const iv = Buffer.from(row.phone_iv, "base64");
  const authTag = Buffer.from(row.phone_auth_tag, "base64");
  const ciphertext = Buffer.from(row.phone_ciphertext, "base64");

  if (iv.length !== 12 || authTag.length !== 16) {
    throw new Error("Invalid encrypted phone data.");
  }

  const decipher = createDecipheriv(
    "aes-256-gcm",
    key,
    iv,
  );

  decipher.setAuthTag(authTag);

  return Buffer.concat([
    decipher.update(ciphertext),
    decipher.final(),
  ]).toString("utf8");
}

async function updatePairing(
  pairingId: string,
  patch: Record<string, unknown>,
): Promise<void> {
  const { data, error } = await requireSupabase()
    .from("jarvis_pairing_state")
    .update({
      ...patch,
      updated_at: new Date().toISOString(),
    })
    .eq("id", 1)
    .eq("pairing_id", pairingId)
    .select("pairing_id")
    .maybeSingle();

  if (error) {
    throw new Error("Pairing state update failed.");
  }

  if (!data) {
    throw new Error("Pairing request was replaced or expired.");
  }
}

async function persistSession(
  status: "connecting" | "connected" | "disconnected" | "error",
  jid: string | null = null,
): Promise<void> {
  const now = new Date().toISOString();

  const patch: Record<string, unknown> = {
    id: 1,
    session_id: env.sessionId,
    status,
    account_jid: jid,
    updated_at: now,
    last_saved_at: now,
  };

  if (status === "connected") {
    patch.connected_at = now;
  }

  const { error } = await requireSupabase()
    .from("jarvis_session_state")
    .upsert(patch, { onConflict: "id" });

  if (error) {
    throw new Error("Session state save failed.");
  }
}

async function pingSupabase(): Promise<number> {
  const started = Date.now();

  const { error } = await requireSupabase()
    .from("jarvis_session_state")
    .select("id")
    .eq("id", 1)
    .maybeSingle();

  if (error) {
    throw new Error("Supabase health check failed.");
  }

  return Date.now() - started;
}

function ownAccount(
  jid: string,
): { jid: string; number: string; user: string } | null {
  const match =
    /^(\d{8,16})(?::\d+)?@s\.whatsapp\.net$/.exec(jid.trim());

  if (!match?.[1]) {
    return null;
  }

  const user = match[1];

  return {
    jid: `${user}@s.whatsapp.net`,
    number: `+${user}`,
    user,
  };
}

/**
 * At-most-once confirmation.
 *
 * A unique pairing_id claim is saved before sending.
 * Failed sends are not automatically retried.
 */
async function sendLinkedConfirmation(
  pairingId: string,
  accountJid: string,
): Promise<void> {
  const account = ownAccount(accountJid);
  const status = getWhatsAppStatus();

  if (
    !account ||
    !status.connected ||
    !supabase
  ) {
    console.warn(
      "[Confirmation] Skipped: linked JID is not a verified individual account.",
    );
    return;
  }

  const { error: claimError } = await requireSupabase()
    .from("jarvis_pairing_notifications")
    .insert({
      pairing_id: pairingId,
      status: "sending",
      created_at: new Date().toISOString(),
    });

  if (claimError) {
    if ((claimError as { code?: string }).code === "23505") {
      console.info(
        "[Confirmation] Already claimed; duplicate skipped.",
      );
      return;
    }

    throw new Error("Could not claim confirmation notification.");
  }

  try {
    const ping = await pingSupabase();

    const message = [
      "乂 *J.A.R.V.I.S. - BOT V1*",
      "",
      `┌ ◦ *Number* : \`${account.number}\``,
      "│ ◦ *Status* : `Connected`",
      "│ ◦ *Supabase* : `Connected`",
      `│ ◦ *Ping* : \`${ping}ms\``,
      `└ ◦ *Jid* : *${account.user}*`,
      "",
      "> 𝙿𝙾𝚆𝙴𝚁𝙴𝙳 𝙱𝚈  𝑁𝐸𝑋𝑂𝑅𝐴 𝐷𝑒𝑣. </>",
    ].join("\n");

    const socket = getChatSyncSocket();

    if (
      !socket ||
      socket.user?.id !== accountJid
    ) {
      throw new Error(
        "Verified linked socket is no longer available.",
      );
    }

    // Send only to the same verified individual account.
    await safeSendText(socket, account.jid, message);

    const { error } = await requireSupabase()
      .from("jarvis_pairing_notifications")
      .update({
        status: "sent",
        sent_at: new Date().toISOString(),
        error_message: null,
      })
      .eq("pairing_id", pairingId);

    if (error) {
      throw new Error("Notification status update failed.");
    }

    console.info("[Confirmation] Sent successfully.");
  } catch (error: unknown) {
    const message =
      error instanceof Error
        ? error.message
        : "Unknown send error";

    await requireSupabase()
      .from("jarvis_pairing_notifications")
      .update({
        status: "failed",
        error_message: message.slice(0, 500),
      })
      .eq("pairing_id", pairingId);

    console.error(
      "[Confirmation] Failed; automatic retry suppressed:",
      message,
    );
  }
}

async function initializeStableSessionId(): Promise<void> {
  const db = requireSupabase();

  const { data, error } = await db
    .from("jarvis_session_state")
    .select("session_id")
    .eq("id", 1)
    .maybeSingle();

  if (error) {
    throw new Error("Could not read session ID.");
  }

  const stableId =
    data?.session_id ||
    env.sessionId ||
    "jarvis-primary";

  env.sessionId = stableId;

  const { error: saveError } = await db
    .from("jarvis_session_state")
    .upsert(
      {
        id: 1,
        session_id: stableId,
        status: "connecting",
        updated_at: new Date().toISOString(),
      },
      { onConflict: "id" },
    );

  if (saveError) {
    throw new Error("Could not persist stable session ID.");
  }

  console.info("[Worker] Stable session ID initialized.");
}

async function updateWorkerControl(
  mode: "pairing" | "connected" | "maintenance",
  pairingId: string | null,
): Promise<void> {
  const now = new Date().toISOString();

  const { error } = await requireSupabase()
    .from("jarvis_worker_control")
    .upsert(
      {
        id: 1,
        worker_instance_id: INSTANCE_ID,
        active_mode: mode,
        active_pairing_id: pairingId,
        heartbeat_at: now,
        updated_at: now,
      },
      { onConflict: "id" },
    );

  if (error) {
    throw new Error("Worker control update failed.");
  }
}

async function runPairing(row: PairingRow): Promise<void> {
  const pairingId = row.pairing_id;

  activePairingId = pairingId;

  try {
    await updateWorkerControl("pairing", pairingId);
    await persistSession("connecting");

    if (row.requested_method === "code") {
      const phone = decryptPhone(row);

      if (!/^[1-9]\d{7,14}$/.test(phone)) {
        throw new Error("Encrypted phone number is invalid.");
      }

      const code = await requestWhatsAppPairingCode(phone);

      await updatePairing(pairingId, {
        status: "code",
        pairing_code: code,
        qr_data: null,
      });
    } else {
      await startWhatsApp();
    }

    const deadline = Date.now() + PAIRING_TTL_MS;
    let lastQr = "";

    while (
      Date.now() < deadline &&
      !shuttingDown
    ) {
      const { data: latest, error } = await requireSupabase()
        .from("jarvis_pairing_state")
        .select("pairing_id,status")
        .eq("id", 1)
        .maybeSingle();

      if (error) {
        throw new Error("Pairing poll failed.");
      }

      if (
        !latest ||
        latest.pairing_id !== pairingId
      ) {
        throw new Error("Pairing request was replaced.");
      }

      const status = getWhatsAppStatus();

      if (status.connected && status.account) {
        await persistSession("connected", status.account);

        await updatePairing(pairingId, {
          status: "connected",
          qr_data: null,
          pairing_code: null,
          account_jid: status.account,
          phone_ciphertext: null,
          phone_iv: null,
          phone_auth_tag: null,
          error_message: null,
        });

        await updateWorkerControl("connected", null);

        await sendLinkedConfirmation(
          pairingId,
          status.account,
        );

        return;
      }

      const qr = getLatestQr();

      if (
        row.requested_method === "qr" &&
        qr &&
        qr !== lastQr
      ) {
        lastQr = qr;

        await updatePairing(pairingId, {
          status: "qr",
          qr_data: qr,
          pairing_code: null,
        });
      }

      if (
        status.state === "logged_out" ||
        status.state === "closed"
      ) {
        throw new Error(
          `WhatsApp connection ended (${status.state}).`,
        );
      }

      await updateWorkerControl("pairing", pairingId);

      await new Promise<void>((resolve) =>
        setTimeout(resolve, 1_000),
      );
    }

    throw new Error(
      "Pairing request expired. Generate a new QR or Pair Code.",
    );
  } catch (error: unknown) {
    const message =
      error instanceof Error
        ? error.message
        : "Pairing failed.";

    await updatePairing(pairingId, {
      status: "failed",
      error_message: message.slice(0, 500),
      qr_data: null,
      pairing_code: null,
      phone_ciphertext: null,
      phone_iv: null,
      phone_auth_tag: null,
    }).catch(() => undefined);

    await persistSession("error").catch(() => undefined);

    await updateWorkerControl(
      "maintenance",
      null,
    ).catch(() => undefined);

    console.error("[Pairing] Failed:", message);
  } finally {
    activePairingId = null;
    pairingLoop = null;
  }
}

async function handleStart(
  req: IncomingMessage,
  res: ServerResponse,
): Promise<void> {
  const body = await readBody(req);

  const pairingId =
    typeof body.pairingId === "string"
      ? body.pairingId
      : "";

  const method = body.method;

  if (
    !/^[0-9a-f-]{36}$/i.test(pairingId) ||
    (method !== "qr" && method !== "code")
  ) {
    json(res, 400, {
      error: "A valid pairingId and method qr|code are required.",
    });
    return;
  }

  if (
    pairingLoop ||
    disconnecting ||
    shuttingDown
  ) {
    json(res, 409, {
      error: "Another pairing or disconnect operation is active.",
    });
    return;
  }

  const { data: row, error } = await requireSupabase()
    .from("jarvis_pairing_state")
    .select(
      "pairing_id,status,requested_method,phone_ciphertext,phone_iv,phone_auth_tag,expires_at",
    )
    .eq("id", 1)
    .single();

  if (
    error ||
    !row ||
    row.pairing_id !== pairingId ||
    row.requested_method !== method ||
    row.status !== "starting"
  ) {
    json(res, 409, {
      error: "Pairing request not found or no longer current.",
    });
    return;
  }

  if (
    row.expires_at &&
    new Date(row.expires_at).getTime() <= Date.now()
  ) {
    json(res, 410, {
      error: "Pairing request has expired.",
    });
    return;
  }

  // Reserve the operation synchronously before starting async work.
  const operation = runPairing(row as PairingRow);
  pairingLoop = operation;

  json(res, 202, {
    ok: true,
    pairingId,
    accepted: true,
  });

  void operation.catch((error: unknown) => {
    console.error(
      "[Worker] Pairing loop error:",
      error instanceof Error ? error.message : error,
    );
  });
}

async function handleDisconnect(
  res: ServerResponse,
): Promise<void> {
  if (disconnecting || shuttingDown) {
    json(res, 409, {
      error: "A worker operation is already in progress.",
    });
    return;
  }

  disconnecting = true;

  try {
    await stopWhatsApp();

    await persistSession("disconnected").catch(() => undefined);

    await updateWorkerControl("maintenance", null);

    activePairingId = null;

    json(res, 200, {
      ok: true,
      preservedSession: true,
    });
  } finally {
    disconnecting = false;
  }
}

const server = createServer(
  async (req: IncomingMessage, res: ServerResponse) => {
    try {
      if (
        req.method === "GET" &&
        req.url === "/health"
      ) {
        json(res, 200, {
          ok: true,
          service: "nexora-railway-worker",
          instance: INSTANCE_ID,
          shuttingDown,
        });
        return;
      }

      if (!authorized(req)) {
        json(res, 401, { error: "Unauthorized" });
        return;
      }

      if (
        req.method === "POST" &&
        req.url === "/v1/pairing/start"
      ) {
        await handleStart(req, res);
        return;
      }

      if (
        req.method === "POST" &&
        req.url === "/v1/pairing/disconnect"
      ) {
        await handleDisconnect(res);
        return;
      }

      json(res, 404, { error: "Not found" });
    } catch (error: unknown) {
      const message =
        error instanceof Error
          ? error.message
          : "Internal worker error";

      console.error("[HTTP] Request failed:", message);

      json(res, 500, {
        error: "Internal worker error",
      });
    }
  },
);

async function main(): Promise<void> {
  if (!TOKEN) {
    throw new Error("WORKER_API_TOKEN is required.");
  }

  if (!supabase) {
    throw new Error(
      "SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required.",
    );
  }

  if (
    !Number.isInteger(PORT) ||
    PORT < 1 ||
    PORT > 65535
  ) {
    throw new Error("Invalid PORT.");
  }

  await initializeStableSessionId();

  await updateWorkerControl("maintenance", null);

  const heartbeat = setInterval(() => {
    void updateWorkerControl(
      activePairingId
        ? "pairing"
        : getWhatsAppStatus().connected
          ? "connected"
          : "maintenance",
      activePairingId,
    ).catch((error: unknown) =>
      console.error(
        "[Worker] Heartbeat failed:",
        error instanceof Error ? error.message : error,
      ),
    );
  }, HEARTBEAT_MS);

  heartbeat.unref();

  server.listen(PORT, "0.0.0.0", () => {
    console.info(
      `[Worker] HTTP API listening on ${PORT}.`,
    );
  });

  // Reconnect the existing saved session.
  void startWhatsApp().catch((error: unknown) =>
    console.error(
      "[Worker] WhatsApp startup failed:",
      error instanceof Error ? error.message : error,
    ),
  );
}

async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return;

  shuttingDown = true;

  console.info(
    `[Worker] ${signal}; shutting down safely.`,
  );

  server.close();

  await stopWhatsApp().catch((error: unknown) =>
    console.error("[Worker] Stop failed:", error),
  );

  await persistSession("disconnected").catch(
    () => undefined,
  );

  await updateWorkerControl(
    "maintenance",
    null,
  ).catch(() => undefined);

  process.exit(0);
}

process.on("SIGTERM", () => {
  void shutdown("SIGTERM");
});

process.on("SIGINT", () => {
  void shutdown("SIGINT");
});

main().catch((error: unknown) => {
  console.error(
    "[Worker] Startup failed:",
    error instanceof Error
      ? error.stack || error.message
      : error,
  );

  process.exit(1);
});
