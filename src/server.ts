import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { randomUUID, timingSafeEqual } from "node:crypto";
import { createDecipheriv } from "node:crypto";
import { env } from "./config/env";
import { requireSupabase, supabase } from "./database/supabase";
import {
  getLatestQr,
  getWhatsAppStatus,
  requestWhatsAppPairingCode,
  startWhatsApp,
  stopWhatsApp,
} from "./bot/connection";
import { safeSendText } from "./bot/safety";

const PORT = Number(process.env.PORT || 3000);
const TOKEN = process.env.WORKER_API_TOKEN || "";
const INSTANCE_ID = process.env.RAILWAY_REPLICA_ID || randomUUID();
const HEARTBEAT_MS = 20_000;
const PAIRING_TTL_MS = 2 * 60_000;
let activePairingId: string | null = null;
let pairingLoop: Promise<void> | null = null;
let shuttingDown = false;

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
  return left.length === right.length && timingSafeEqual(left, right);
}

function authorized(req: IncomingMessage): boolean {
  if (!TOKEN) return false;
  const header = req.headers.authorization || "";
  return safeEqual(header, `Bearer ${TOKEN}`);
}

function json(res: ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store",
    "x-content-type-options": "nosniff",
  });
  res.end(JSON.stringify(body));
}

async function readBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  let raw = "";
  for await (const chunk of req) {
    raw += chunk.toString();
    if (raw.length > 16_384) throw new Error("Request body too large.");
  }
  if (!raw) return {};
  const parsed: unknown = JSON.parse(raw);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Invalid JSON body.");
  }
  return parsed as Record<string, unknown>;
}

function decryptPhone(row: PairingRow): string {
  if (!row.phone_ciphertext || !row.phone_iv || !row.phone_auth_tag) return "";
  const secret = env.sessionSecret;
  const key = /^[a-f0-9]{64}$/i.test(secret)
    ? Buffer.from(secret, "hex")
    : Buffer.from(secret, "base64");
  if (key.length !== 32) throw new Error("SESSION_SECRET must be a 32-byte key.");
  const decipher = createDecipheriv("aes-256-gcm", key, Buffer.from(row.phone_iv, "base64"));
  decipher.setAuthTag(Buffer.from(row.phone_auth_tag, "base64"));
  return Buffer.concat([
    decipher.update(Buffer.from(row.phone_ciphertext, "base64")),
    decipher.final(),
  ]).toString("utf8");
}

async function updatePairing(pairingId: string, patch: Record<string, unknown>) {
  const { data, error } = await requireSupabase()
    .from("jarvis_pairing_state")
    .update({ ...patch, updated_at: new Date().toISOString() })
    .eq("id", 1)
    .eq("pairing_id", pairingId)
    .select("pairing_id")
    .maybeSingle();
  if (error) throw new Error(`Pairing state update failed: ${error.message}`);
  if (!data) throw new Error("Pairing request was replaced or expired.");
}

async function persistSession(status: "connecting" | "connected" | "disconnected" | "error", jid: string | null = null) {
  const now = new Date().toISOString();
  const patch: Record<string, unknown> = {
    id: 1,
    session_id: env.sessionId,
    status,
    account_jid: jid,
    updated_at: now,
    last_saved_at: now,
  };
  if (status === "connected") patch.connected_at = now;
  const { error } = await requireSupabase()
    .from("jarvis_session_state")
    .upsert(patch, { onConflict: "id" });
  if (error) throw new Error(`Session state save failed: ${error.message}`);
}

async function pingSupabase(): Promise<number> {
  const started = Date.now();
  const { error } = await requireSupabase()
    .from("jarvis_session_state")
    .select("id")
    .eq("id", 1)
    .maybeSingle();
  if (error) throw new Error(`Supabase health check failed: ${error.message}`);
  return Date.now() - started;
}

function ownAccount(jid: string): { jid: string; number: string; user: string } | null {
  const match = /^(\d{8,16})(?::\d+)?@s\.whatsapp\.net$/.exec(jid.trim());
  if (!match) return null;
  return { jid: `${match[1]}@s.whatsapp.net`, number: `+${match[1]}`, user: match[1] };
}

/**
 * At-most-once notification. A unique pairing_id claim is persisted before sending,
 * so restarts cannot send duplicate confirmation messages. A failed send is recorded
 * and is not automatically retried to avoid duplicates.
 */
async function sendLinkedConfirmation(pairingId: string, accountJid: string): Promise<void> {
  const account = ownAccount(accountJid);
  const status = getWhatsAppStatus();
  if (!account || !status.connected || !supabase) {
    console.warn("[Confirmation] Skipped: linked JID is not a verified individual account.");
    return;
  }

  const { error: claimError } = await requireSupabase()
    .from("jarvis_pairing_notifications")
    .insert({ pairing_id: pairingId, status: "sending", created_at: new Date().toISOString() });

  if (claimError) {
    if ((claimError as { code?: string }).code === "23505") {
      console.info("[Confirmation] Already claimed for this pairing; skipping duplicate.");
      return;
    }
    throw new Error(`Could not claim confirmation notification: ${claimError.message}`);
  }

  try {
    const ping = await pingSupabase();
    const text = [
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

    // The only recipient is the same verified individual account that just linked.
    const { getChatSyncSocket } = await import("./bot/connection");
    const socket = getChatSyncSocket();
    if (!socket || socket.user?.id !== accountJid) {
      throw new Error("Verified linked socket is no longer available.");
    }
    await safeSendText(socket, account.jid, text);

    const { error } = await requireSupabase()
      .from("jarvis_pairing_notifications")
      .update({ status: "sent", sent_at: new Date().toISOString(), error_message: null })
      .eq("pairing_id", pairingId);
    if (error) throw new Error(`Notification sent but status update failed: ${error.message}`);
  } catch (error) {
    const message = error instanceof Error ? error.message : "Unknown send error";
    await requireSupabase()
      .from("jarvis_pairing_notifications")
      .update({ status: "failed", error_message: message.slice(0, 500) })
      .eq("pairing_id", pairingId);
    console.error("[Confirmation] Send failed; automatic retry suppressed to prevent duplicates:", message);
  }
}

async function initializeStableSessionId(): Promise<void> {
  const db = requireSupabase();
  const { data, error } = await db
    .from("jarvis_session_state")
    .select("session_id")
    .eq("id", 1)
    .maybeSingle();
  if (error) throw new Error(`Could not read session ID: ${error.message}`);

  const stableId = data?.session_id || env.sessionId || "jarvis-primary";
  env.sessionId = stableId;

  const { error: saveError } = await db
    .from("jarvis_session_state")
    .upsert({
      id: 1,
      session_id: stableId,
      status: "connecting",
      updated_at: new Date().toISOString(),
    }, { onConflict: "id" });
  if (saveError) throw new Error(`Could not persist stable session ID: ${saveError.message}`);
  console.info("[Worker] Stable session ID initialized.");
}

async function updateWorkerControl(mode: "pairing" | "connected" | "maintenance", pairingId: string | null) {
  const { error } = await requireSupabase()
    .from("jarvis_worker_control")
    .upsert({
      id: 1,
      worker_instance_id: INSTANCE_ID,
      active_mode: mode,
      active_pairing_id: pairingId,
      heartbeat_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
    }, { onConflict: "id" });
  if (error) throw new Error(`Worker control update failed: ${error.message}`);
}

async function runPairing(row: PairingRow): Promise<void> {
  const pairingId = row.pairing_id;
  activePairingId = pairingId;
  await updateWorkerControl("pairing", pairingId);
  await persistSession("connecting");

  try {
    if (row.requested_method === "code") {
      const phone = decryptPhone(row);
      if (!/^[1-9]\d{7,14}$/.test(phone)) throw new Error("The encrypted phone number is invalid.");
      const code = await requestWhatsAppPairingCode(phone);
      await updatePairing(pairingId, { status: "code", pairing_code: code, qr_data: null });
    } else {
      await startWhatsApp();
    }

    const deadline = Date.now() + PAIRING_TTL_MS;
    let lastQr = "";
    while (Date.now() < deadline && !shuttingDown) {
      const { data: latest, error } = await requireSupabase()
        .from("jarvis_pairing_state")
        .select("pairing_id,status")
        .eq("id", 1)
        .maybeSingle();
      if (error) throw new Error(`Pairing poll failed: ${error.message}`);
      if (!latest || latest.pairing_id !== pairingId) throw new Error("Pairing request was replaced.");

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
        await sendLinkedConfirmation(pairingId, status.account);
        return;
      }

      const qr = getLatestQr();
      if (row.requested_method === "qr" && qr && qr !== lastQr) {
        lastQr = qr;
        await updatePairing(pairingId, { status: "qr", qr_data: qr, pairing_code: null });
      }

      if (status.state === "logged_out" || status.state === "closed") {
        throw new Error(`WhatsApp connection ended (${status.state}).`);
      }
      await updateWorkerControl("pairing", pairingId);
      await new Promise(resolve => setTimeout(resolve, 1_000));
    }
    throw new Error("Pairing request expired. Please generate a new QR or Pair Code.");
  } catch (error) {
    const message = error instanceof Error ? error.message : "Pairing failed.";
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
    await updateWorkerControl("maintenance", null).catch(() => undefined);
    console.error("[Pairing] Failed:", message);
  } finally {
    activePairingId = null;
    pairingLoop = null;
  }
}

async function handleStart(req: IncomingMessage, res: ServerResponse) {
  const body = await readBody(req);
  const pairingId = typeof body.pairingId === "string" ? body.pairingId : "";
  const method = body.method;
  if (!/^[0-9a-f-]{36}$/i.test(pairingId) || (method !== "qr" && method !== "code")) {
    json(res, 400, { error: "A valid pairingId and method qr|code are required." });
    return;
  }
  if (pairingLoop) {
    json(res, 409, { error: "Another pairing request is already active." });
    return;
  }

  const { data: row, error } = await requireSupabase()
    .from("jarvis_pairing_state")
    .select("pairing_id,status,requested_method,phone_ciphertext,phone_iv,phone_auth_tag")
    .eq("id", 1)
    .single();
  if (error || !row || row.pairing_id !== pairingId || row.requested_method !== method) {
    json(res, 409, { error: "Pairing request not found or no longer current." });
    return;
  }

  pairingLoop = runPairing(row as PairingRow);
  json(res, 202, { ok: true, pairingId, accepted: true });
}

async function handleDisconnect(res: ServerResponse) {
  await stopWhatsApp(); // flushes encrypted auth; does not delete it
  await persistSession("disconnected").catch(() => undefined);
  await updateWorkerControl("maintenance", null);
  activePairingId = null;
  json(res, 200, { ok: true, preservedSession: true });
}

const server = createServer(async (req, res) => {
  try {
    if (req.method === "GET" && req.url === "/health") {
      json(res, 200, { ok: true, service: "jarvis-worker", instance: INSTANCE_ID });
      return;
    }
    if (!authorized(req)) {
      json(res, 401, { error: "Unauthorized" });
      return;
    }
    if (req.method === "POST" && req.url === "/v1/pairing/start") {
      await handleStart(req, res);
      return;
    }
    if (req.method === "POST" && req.url === "/v1/pairing/disconnect") {
      await handleDisconnect(res);
      return;
    }
    json(res, 404, { error: "Not found" });
  } catch (error) {
    json(res, 500, { error: error instanceof Error ? error.message : "Internal worker error" });
  }
});

async function main() {
  if (!TOKEN) throw new Error("WORKER_API_TOKEN is required.");
  if (!supabase) throw new Error("SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required.");
  await initializeStableSessionId();
  await updateWorkerControl("maintenance", null);
  setInterval(() => {
    void updateWorkerControl(
      activePairingId ? "pairing" : (getWhatsAppStatus().connected ? "connected" : "maintenance"),
      activePairingId,
    ).catch(error => console.error("[Worker] Heartbeat failed:", error instanceof Error ? error.message : error));
  }, HEARTBEAT_MS).unref();

  server.listen(PORT, "0.0.0.0", () => {
    console.info(`[Worker] HTTP API listening on ${PORT}.`);
  });

  // Rehydrate the existing WhatsApp session after the HTTP API is ready.
  void startWhatsApp().catch(error => console.error("[Worker] WhatsApp startup failed:", error instanceof Error ? error.message : error));
}

async function shutdown(signal: string) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.info(`[Worker] ${signal}; shutting down safely.`);
  server.close();
  await stopWhatsApp().catch(error => console.error("[Worker] Stop failed:", error));
  await persistSession("disconnected").catch(() => undefined);
  process.exit(0);
}
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));

main().catch(error => {
  console.error("[Worker] Startup failed:", error instanceof Error ? error.stack || error.message : error);
  process.exit(1);
});
