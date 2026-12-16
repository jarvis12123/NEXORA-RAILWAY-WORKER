
import makeWASocket, {
  DisconnectReason
} from "@whiskeysockets/baileys";

import type {
  AuthenticationState
} from "@whiskeysockets/baileys";

import { performance } from "node:perf_hooks";

import { config } from "./config.js";
import { supabase } from "./supabase.js";
import { createSupabaseAuthState } from "./auth-store.js";

type PairMethod = "qr" | "code";

type ActiveSocket = {
  socket: ReturnType<typeof makeWASocket>;
  botId: string;
  sessionId: string;
  pairingId: string;
  method: PairMethod;
  phone: string | null;
  expiresAt: number;
  wasConnected: boolean;
  manualStop: boolean;
  pairingCodeRequested: boolean;
  confirmationSent: boolean;
  qrTimeoutStarted: boolean;
};

let active: ActiveSocket | null = null;
let expiryTimer: ReturnType<typeof setTimeout> | null = null;
let heartbeatTimer: ReturnType<typeof setInterval> | null = null;

let startInProgress = false;
let shuttingDown = false;

let activeMode: "pairing" | "connected" | "maintenance" =
  "maintenance";

function validUuid(value: string): boolean {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(value);
}

function clearExpiryTimer(): void {
  if (expiryTimer) {
    clearTimeout(expiryTimer);
    expiryTimer = null;
  }
}

function clearTimers(): void {
  clearExpiryTimer();
}

async function updatePairing(
  current: Pick<ActiveSocket, "botId" | "pairingId">,
  values: Record<string, unknown>
): Promise<void> {
  const { error } = await supabase
    .from("jarvis_bot_pairing_requests")
    .update({
      ...values,
      updated_at: new Date().toISOString()
    })
    .eq("bot_id", current.botId)
    .eq("pairing_id", current.pairingId);

  if (error) {
    throw new Error("Pairing state update failed.");
  }
}

async function updateSession(
  current: Pick<ActiveSocket, "botId" | "sessionId">,
  values: Record<string, unknown>
): Promise<void> {
  const { error } = await supabase
    .from("jarvis_bot_session_state")
    .update({
      ...values,
      updated_at: new Date().toISOString()
    })
    .eq("bot_id", current.botId)
    .eq("session_id", current.sessionId);

  if (error) {
    throw new Error("Bot session state update failed.");
  }
}

async function updateControl(): Promise<void> {
  // Control information is intentionally kept in memory here.
  // Do not write to the legacy single-user control table.
}

function statusCode(error: unknown): number | undefined {
  if (!error || typeof error !== "object") {
    return undefined;
  }

  const output = (error as {
    output?: { statusCode?: number };
  }).output;

  return output?.statusCode;
}

async function markFailed(
  current: ActiveSocket,
  message: string
): Promise<void> {
  await updatePairing(current, {
    status: "failed",
    error_message: message,
    qr_data: null,
    pairing_code: null
  }).catch(() => undefined);

  await updateSession(current, {
    status: "error"
  }).catch(() => undefined);

  activeMode = "maintenance";
  await updateControl();
}

function getVerifiedSelfJid(
  accountJid: string | null
): string | null {
  if (
    !accountJid ||
    !accountJid.endsWith("@s.whatsapp.net")
  ) {
    return null;
  }

  const localPart = accountJid
    .slice(0, -"@s.whatsapp.net".length)
    .split(":")[0];

  if (!/^\d{8,15}$/.test(localPart)) {
    return null;
  }

  return `${localPart}@s.whatsapp.net`;
}

async function sendSelfConfirmation(
  current: ActiveSocket,
  accountJid: string | null
): Promise<void> {
  if (
    current.confirmationSent ||
    !current.wasConnected
  ) {
    return;
  }

  const selfJid = getVerifiedSelfJid(accountJid);

  if (!selfJid) {
    console.error("Self-confirmation skipped: invalid account JID.");
    return;
  }

  current.confirmationSent = true;

  const { error: claimError } = await supabase
    .from("jarvis_pairing_notifications")
    .insert({
      pairing_id: current.pairingId,
      status: "sending"
    });

  if (claimError) {
    console.error("Pairing notification could not be claimed.");
    return;
  }

  try {
    const startedAt = performance.now();

    const { error: pingError } = await supabase
      .from("jarvis_bot_session_state")
      .select("session_id")
      .eq("bot_id", current.botId)
      .eq("session_id", current.sessionId)
      .single();

    const pingMs = Math.max(
      0,
      Math.round(performance.now() - startedAt)
    );

    if (pingError) {
      throw new Error("Supabase connectivity check failed.");
    }

    const message = [
      "NEXORA CONNECTION CONFIRMATION",
      "",
      "Status: Connected",
      `Account: ${selfJid}`,
      "Supabase: Connected",
      `Supabase response: ${pingMs} ms`,
      "",
      "Your WhatsApp account has been linked successfully.",
      "",
      "Powered by NEXORA Dev"
    ].join("\n");

    await current.socket.sendMessage(selfJid, {
      text: message
    });

    await supabase
      .from("jarvis_pairing_notifications")
      .update({
        status: "sent",
        sent_at: new Date().toISOString(),
        error_message: null
      })
      .eq("pairing_id", current.pairingId);
  } catch {
    await supabase
      .from("jarvis_pairing_notifications")
      .update({
        status: "failed",
        error_message: "Confirmation delivery failed."
      })
      .eq("pairing_id", current.pairingId)
      .catch(() => undefined);

    console.error("Self-confirmation delivery failed.");
  }
}

/**
 * Logs only message metadata.
 * Does not log message text or sender identifiers.
 */
function registerMessageListener(
  current: ActiveSocket
): void {
  current.socket.ev.on("messages.upsert", ({ messages, type }) => {
    if (
      type !== "notify" ||
      active !== current ||
      current.manualStop ||
      !current.wasConnected
    ) {
      return;
    }

    for (const message of messages) {
      if (
        message.key.fromMe ||
        !message.key.remoteJid ||
        message.key.remoteJid === "status@broadcast"
      ) {
        continue;
      }

      console.log(
        "Incoming WhatsApp message received.",
        JSON.stringify({
          chatType: message.key.remoteJid.endsWith("@g.us")
            ? "group"
            : "private",
          hasContent: Boolean(message.message),
          timestamp: message.messageTimestamp
            ? Number(message.messageTimestamp)
            : null
        })
      );
    }
  });
}

function stopSocket(
  current: ActiveSocket,
  reason: string
): void {
  if (current.manualStop) {
    return;
  }

  current.manualStop = true;

  if (active === current) {
    active = null;
  }

  clearExpiryTimer();

  try {
    current.socket.end(new Error(reason));
  } catch {
    console.error("Could not close WhatsApp socket cleanly.");
  }
}

function expirePairing(current: ActiveSocket): void {
  if (
    active !== current ||
    current.wasConnected ||
    current.manualStop
  ) {
    return;
  }

  stopSocket(current, "Pairing request expired.");

  void updatePairing(current, {
    status: "failed",
    error_message: "Pairing request expired. Please try again.",
    qr_data: null,
    pairing_code: null
  }).catch(() => undefined);

  void updateSession(current, {
    status: "disconnected"
  }).catch(() => undefined);

  activeMode = "maintenance";
  void updateControl();
}

async function connectSocket(
  botId: string,
  sessionId: string,
  pairingId: string,
  method: PairMethod,
  phone: string | null,
  expiresAt: number
): Promise<void> {
  if (shuttingDown) {
    throw new Error("Worker is shutting down.");
  }

  if (active || startInProgress) {
    throw new Error("A WhatsApp pairing is already active.");
  }

  if (
    !validUuid(botId) ||
    !validUuid(pairingId) ||
    typeof sessionId !== "string" ||
    sessionId.length < 8 ||
    sessionId.length > 128
  ) {
    throw new Error("Invalid pairing identifiers.");
  }

  if (
    method !== "qr" &&
    method !== "code"
  ) {
    throw new Error("Invalid pairing method.");
  }

  if (
    !Number.isFinite(expiresAt) ||
    expiresAt <= Date.now()
  ) {
    throw new Error("Pairing request has expired.");
  }

  startInProgress = true;

  const identity = {
    botId,
    sessionId,
    pairingId
  };

  try {
    const { state, saveCreds } =
      await createSupabaseAuthState(botId, sessionId);

    if (state.creds.registered) {
      throw new Error(
        "This session already contains registered credentials. Create a fresh session to pair again."
      );
    }

    await updateSession(identity, {
      status: "connecting"
    });

    activeMode = "pairing";
    await updateControl();

    const socket = makeWASocket({
      auth: state,
      markOnlineOnConnect: false,
      syncFullHistory: false
    });

    const current: ActiveSocket = {
      socket,
      botId,
      sessionId,
      pairingId,
      method,
      phone,
      expiresAt,
      wasConnected: false,
      manualStop: false,
      pairingCodeRequested: false,
      confirmationSent: false,
      qrTimeoutStarted: false
    };

    active = current;

    let credentialSaveQueue: Promise<void> =
      Promise.resolve();

    let credentialSaveFailed = false;

    socket.ev.on("creds.update", () => {
      credentialSaveQueue = credentialSaveQueue.then(
        async () => {
          try {
            await saveCreds();
          } catch {
            credentialSaveFailed = true;
            console.error("Authentication persistence failed.");
          }
        }
      );
    });

    registerMessageListener(current);

    socket.ev.on("connection.update", (update) => {
      void (async () => {
        if (
          update.qr &&
          !current.wasConnected &&
          !current.manualStop
        ) {
          if (method === "qr") {
            if (!current.qrTimeoutStarted) {
              current.qrTimeoutStarted = true;

              expiryTimer = setTimeout(() => {
                expirePairing(current);
              }, Math.min(
                20_000,
                Math.max(1, expiresAt - Date.now())
              ));

              expiryTimer.unref();
            }

            await updatePairing(current, {
              status: "qr",
              qr_data: update.qr,
              pairing_code: null,
              error_message: null
            });
          }

          if (
            method === "code" &&
            phone &&
            !current.pairingCodeRequested
          ) {
            current.pairingCodeRequested = true;

            try {
              const code = await socket.requestPairingCode(phone);

              if (
                current.manualStop ||
                active !== current
              ) {
                return;
              }

              await updatePairing(current, {
                status: "code",
                qr_data: null,
                pairing_code: code,
                error_message: null
              });
            } catch {
              await markFailed(
                current,
                "WhatsApp could not issue a pairing code. Please try again."
              );

              stopSocket(current, "Pairing code request failed.");
            }
          }
        }

        if (
          update.connection === "open" &&
          !current.wasConnected &&
          !current.manualStop
        ) {
          clearExpiryTimer();

          // Persist credentials and wait for all queued updates.
          try {
            await saveCreds();
            await credentialSaveQueue;
          } catch {
            credentialSaveFailed = true;
          }

          if (credentialSaveFailed) {
            stopSocket(
              current,
              "Authentication persistence failed."
            );

            await markFailed(
              current,
              "Could not securely save the complete WhatsApp session."
            );

            return;
          }

          current.wasConnected = true;

          const accountJid =
            socket.user?.id ||
            state.creds.me?.id ||
            null;

          const now = new Date().toISOString();

          await updateSession(current, {
            status: "connected",
            account_jid: accountJid,
            connected_at: now,
            last_saved_at: now
          });

          await updatePairing(current, {
            status: "connected",
            account_jid: accountJid,
            qr_data: null,
            pairing_code: null,
            error_message: null
          });

          activeMode = "connected";
          await updateControl();

          await sendSelfConfirmation(
            current,
            accountJid
          );

          // Wait until all credential updates are stored before closing.
          await credentialSaveQueue;

          if (credentialSaveFailed) {
            await markFailed(
              current,
              "Authentication state could not be fully saved."
            );

            stopSocket(
              current,
              "Authentication persistence failed."
            );

            return;
          }

          // Railway is a pairing bootstrapper only.
          // The Main Bot owns the long-lived WhatsApp connection.
          stopSocket(
            current,
            "Pairing completed; encrypted session saved."
          );

          activeMode = "maintenance";
          await updateControl();

          console.log(
            "Pairing completed. Session saved; pairing socket closed."
          );
        }

        if (update.connection === "close") {
          if (active === current) {
            active = null;
          }

          clearExpiryTimer();

          if (current.manualStop || shuttingDown) {
            activeMode = "maintenance";
            await updateControl();
            return;
          }

          const code = statusCode(
            update.lastDisconnect?.error
          );

          if (current.wasConnected) {
            await updateSession(current, {
              status: "connected"
            });

            activeMode = "maintenance";
            await updateControl();

            console.log(
              "Pairing socket closed. Saved session remains available."
            );

            return;
          }

          if (code === DisconnectReason.loggedOut) {
            await updateSession(current, {
              status: "logged_out"
            });

            await updatePairing(current, {
              status: "failed",
              error_message: "WhatsApp reported a logged-out session.",
              qr_data: null,
              pairing_code: null
            }).catch(() => undefined);

            activeMode = "maintenance";
            await updateControl();
            return;
          }

          await markFailed(
            current,
            "WhatsApp connection closed before pairing completed."
          );
        }
      })().catch(() => {
        console.error("WhatsApp connection state update failed.");
      });
    });

    const remaining = expiresAt - Date.now();

    if (remaining <= 0) {
      stopSocket(current, "Pairing request expired.");
      await updatePairing(current, {
        status: "failed",
        error_message: "Pairing request expired.",
        qr_data: null,
        pairing_code: null
      });
      await updateSession(current, {
        status: "disconnected"
      });
      return;
    }

    expiryTimer = setTimeout(() => {
      expirePairing(current);
    }, remaining);

    expiryTimer.unref();
  } catch (error) {
    if (active && active.botId === botId) {
      stopSocket(active, "Pairing startup failed.");
    }

    throw error;
  } finally {
    startInProgress = false;
  }
}

export async function startSocket(
  botId: string,
  sessionId: string,
  pairingId: string,
  method: PairMethod,
  phone: string | null,
  expiresAt: number
): Promise<void> {
  await connectSocket(
    botId,
    sessionId,
    pairingId,
    method,
    phone,
    expiresAt
  );

  if (!active && activeMode !== "maintenance") {
    throw new Error("Could not start WhatsApp pairing.");
  }
}

export async function disconnectSocket(
  botId: string,
  sessionId: string
): Promise<void> {
  const current = active;

  if (!current) {
    return;
  }

  if (
    current.botId !== botId ||
    current.sessionId !== sessionId
  ) {
    throw new Error("Active socket does not belong to this session.");
  }

  const wasConnected = current.wasConnected;

  stopSocket(current, "Pairing socket manually stopped.");

  if (!wasConnected) {
    await updateSession(current, {
      status: "disconnected"
    });
  }

  activeMode = "maintenance";
  await updateControl();
}

export async function startHeartbeat(): Promise<void> {
  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
  }

  heartbeatTimer = setInterval(() => {
    void updateControl().catch(() => {
      console.error("Worker heartbeat update failed.");
    });
  }, 15_000);

  heartbeatTimer.unref();

  await updateControl();
}

export async function shutdownWorker(): Promise<void> {
  if (shuttingDown) {
    return;
  }

  shuttingDown = true;

  clearTimers();

  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }

  const current = active;

  if (current) {
    // Do not overwrite a successfully saved session status.
    stopSocket(current, "Worker shutting down.");

    if (!current.wasConnected) {
      await updateSession(current, {
        status: "disconnected"
      }).catch(() => undefined);
    }
  }

  activeMode = "maintenance";
  await updateControl();
}

export function healthSnapshot() {
  return {
    status: "healthy",
    worker_instance_id: config.workerInstanceId,
    active_mode: activeMode,
    socket_active: Boolean(active),
    heartbeat_at: new Date().toISOString()
  };
}

export function isWhatsAppReady(): boolean {
  return Boolean(
    active &&
    active.wasConnected &&
    !active.manualStop
  );
}

/**
 * Retained for compatibility with the existing Movie Center module.
 * The pairing worker intentionally closes its WhatsApp socket after pairing.
 * Long-lived document delivery must be handled by the Main Bot.
 */
export async function sendMovieDocument(
  recipientJid: string,
  fileUrl: string,
  fileName: string,
  quality: string
): Promise<void> {
  const current = active;

  if (
    !current ||
    !current.wasConnected ||
    current.manualStop
  ) {
    throw new Error(
      "The pairing worker has no active long-lived WhatsApp connection. Use the Main Bot for document delivery."
    );
  }

  if (
    !recipientJid.endsWith("@s.whatsapp.net") &&
    !recipientJid.endsWith("@g.us")
  ) {
    throw new Error("Invalid WhatsApp recipient.");
  }

  let parsedUrl: URL;
  let endpoint: URL;

  try {
    parsedUrl = new URL(fileUrl);
    endpoint = new URL(config.awsEndpoint);
  } catch {
    throw new Error("Invalid movie file URL.");
  }

  const allowedHosts = new Set([
    endpoint.hostname.toLowerCase(),
    `${config.awsBucketName}.${endpoint.hostname}`.toLowerCase()
  ]);

  if (
    parsedUrl.protocol !== "https:" ||
    parsedUrl.username ||
    parsedUrl.password ||
    parsedUrl.port ||
    !allowedHosts.has(parsedUrl.hostname.toLowerCase())
  ) {
    throw new Error("Untrusted movie file URL.");
  }

  const safeName = fileName
    .replace(/[\\/]/g, "_")
    .replace(/[^\p{L}\p{N}._ -]/gu, "")
    .trim()
    .slice(0, 180);

  if (!safeName) {
    throw new Error("Invalid movie file name.");
  }

  await current.socket.sendMessage(recipientJid, {
    document: {
      url: parsedUrl.toString()
    },
    mimetype: "video/mp4",
    fileName: safeName,
    caption: [
      "J.A.R.V.I.S. MOVIE CENTER",
      "",
      `Quality: ${quality}`,
      "",
      "Powered by NEXORA"
    ].join("\n")
  });
}
