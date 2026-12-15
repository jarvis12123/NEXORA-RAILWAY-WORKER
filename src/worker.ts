
import makeWASocket, {
  DisconnectReason
} from "@whiskeysockets/baileys";

import type { AuthenticationState } from "@whiskeysockets/baileys";
import { performance } from "node:perf_hooks";

import { config } from "./config.js";
import { supabase } from "./supabase.js";
import { createSupabaseAuthState } from "./auth-store.js";

type PairMethod = "qr" | "code";

type ActiveSocket = {
  socket: ReturnType<typeof makeWASocket>;
  pairingId: string | null;
  method: PairMethod;
  phone: string | null;
  expiresAt: number | null;
  wasConnected: boolean;
  manualStop: boolean;
  pairingCodeRequested: boolean;
  confirmationSent: boolean;
  qrTimeoutStarted: boolean;
};

let active: ActiveSocket | null = null;
let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
let expiryTimer: ReturnType<typeof setTimeout> | null = null;
let heartbeatTimer: ReturnType<typeof setInterval> | null = null;

let startInProgress = false;
let shuttingDown = false;

let activeMode: "pairing" | "connected" | "maintenance" =
  "maintenance";

async function updatePairing(
  pairingId: string,
  values: Record<string, unknown>
): Promise<void> {
  const { error } = await supabase
    .from("jarvis_pairing_state")
    .update({
      ...values,
      updated_at: new Date().toISOString()
    })
    .eq("id", 1)
    .eq("pairing_id", pairingId);

  if (error) {
    throw new Error("Pairing state update failed.");
  }
}

async function updateSession(
  values: Record<string, unknown>
): Promise<void> {
  const { error } = await supabase
    .from("jarvis_session_state")
    .update({
      ...values,
      updated_at: new Date().toISOString()
    })
    .eq("id", 1);

  if (error) {
    throw new Error("Session state update failed.");
  }
}

async function updateControl(): Promise<void> {
  const { error } = await supabase
    .from("jarvis_worker_control")
    .upsert(
      {
        id: 1,
        worker_instance_id: config.workerInstanceId,
        active_mode: activeMode,
        active_pairing_id: active?.pairingId ?? null,
        heartbeat_at: new Date().toISOString(),
        updated_at: new Date().toISOString()
      },
      { onConflict: "id" }
    );

  if (error) {
    throw new Error("Worker control update failed.");
  }
}

function statusCode(error: unknown): number | undefined {
  if (!error || typeof error !== "object") return undefined;

  const output = (error as {
    output?: { statusCode?: number };
  }).output;

  return output?.statusCode;
}

function clearReconnectTimer(): void {
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
}

function clearExpiryTimer(): void {
  if (expiryTimer) {
    clearTimeout(expiryTimer);
    expiryTimer = null;
  }
}

function clearTimers(): void {
  clearReconnectTimer();
  clearExpiryTimer();
}

async function markFailed(
  pairingId: string | null,
  message: string
): Promise<void> {
  if (pairingId) {
    await updatePairing(pairingId, {
      status: "failed",
      error_message: message,
      qr_data: null,
      pairing_code: null
    }).catch(() => undefined);
  }

  await updateSession({
    status: "error"
  }).catch(() => undefined);

  activeMode = "maintenance";
  await updateControl().catch(() => undefined);
}

function getVerifiedSelfJid(
  accountJid: string | null
): string | null {
  if (!accountJid || !accountJid.endsWith("@s.whatsapp.net")) {
    return null;
  }

  const localPart = accountJid
    .slice(0, -"@s.whatsapp.net".length)
    .split(":")[0];

  if (!localPart || !/^\d{8,15}$/.test(localPart)) {
    return null;
  }

  return `${localPart}@s.whatsapp.net`;
}

async function sendSelfConfirmation(
  current: ActiveSocket,
  accountJid: string | null
): Promise<void> {
  if (
    !current.pairingId ||
    current.confirmationSent ||
    !current.wasConnected
  ) {
    return;
  }

  const selfJid = getVerifiedSelfJid(accountJid);

  if (!selfJid) {
    console.error(
      "Self-confirmation skipped: account JID is not a verified individual JID."
    );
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
    console.error(
      "Self-confirmation was already claimed or could not be claimed."
    );
    return;
  }

  try {
    const startedAt = performance.now();

    const { error: pingError } = await supabase
      .from("jarvis_session_state")
      .select("id")
      .eq("id", 1)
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

    const { error: updateError } = await supabase
      .from("jarvis_pairing_notifications")
      .update({
        status: "sent",
        sent_at: new Date().toISOString(),
        error_message: null
      })
      .eq("pairing_id", current.pairingId);

    if (updateError) {
      console.error(
        "Confirmation sent, but notification status could not be updated."
      );
    }
  } catch {
    try {
      const { error } = await supabase
        .from("jarvis_pairing_notifications")
        .update({
          status: "failed",
          error_message: "Confirmation delivery failed."
        })
        .eq("pairing_id", current.pairingId);

      if (error) {
        console.error("Could not update notification status.");
      }
    } catch {
      console.error("Could not update notification status.");
    }

    console.error("Self-confirmation delivery failed.");
  }
}

/**
 * Incoming WhatsApp message listener.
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
      if (message.key.fromMe) {
        continue;
      }

      const remoteJid = message.key.remoteJid;

      if (!remoteJid || remoteJid === "status@broadcast") {
        continue;
      }

      const isGroup = remoteJid.endsWith("@g.us");
      const hasContent = Boolean(message.message);

      console.log(
        "Incoming WhatsApp message received.",
        JSON.stringify({
          chatType: isGroup ? "group" : "private",
          hasContent,
          timestamp: message.messageTimestamp
            ? Number(message.messageTimestamp)
            : null
        })
      );
    }
  });
}

/**
 * Stop only the pending QR pairing.
 * Saved authentication credentials are never deleted here.
 */
function expireQrPairing(
  current: ActiveSocket,
  pairingId: string
): void {
  if (
    active !== current ||
    current.wasConnected ||
    current.manualStop
  ) {
    return;
  }

  current.manualStop = true;

  clearExpiryTimer();
  clearReconnectTimer();

  current.socket.end(
    new Error("QR pairing expired after 20 seconds.")
  );

  if (active === current) {
    active = null;
  }

  void updatePairing(pairingId, {
    status: "failed",
    error_message:
      "QR code expired after 20 seconds. Please generate a new QR code.",
    qr_data: null,
    pairing_code: null
  }).catch(() => undefined);

  void updateSession({
    status: "disconnected"
  }).catch(() => undefined);

  activeMode = "maintenance";

  void updateControl().catch(() => undefined);
}

async function connectSocket(
  pairingId: string | null,
  method: PairMethod,
  phone: string | null,
  expiresAt: number | null,
  resumeOnly = false
): Promise<boolean> {
  if (shuttingDown) {
    throw new Error("Worker is shutting down.");
  }

  if (active || startInProgress) {
    throw new Error("A WhatsApp socket is already active.");
  }

  startInProgress = true;

  try {
    const { state, saveCreds } =
      await createSupabaseAuthState();

    if (resumeOnly && !state.creds.registered) {
      return false;
    }

    if (
      expiresAt !== null &&
      expiresAt <= Date.now() &&
      !resumeOnly
    ) {
      throw new Error("Pairing request has expired.");
    }

    await updateSession({
      status: "connecting"
    });

    activeMode = resumeOnly ? "maintenance" : "pairing";
    await updateControl();

    const socket = makeWASocket({
      auth: state,
      markOnlineOnConnect: false,
      syncFullHistory: false
    });

    const current: ActiveSocket = {
      socket,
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

    socket.ev.on("creds.update", () => {
      void saveCreds().catch(() => {
        console.error("Could not persist updated authentication.");
      });
    });

    registerMessageListener(current);

    socket.ev.on("connection.update", (update) => {
      void (async () => {
        if (
          update.qr &&
          !state.creds.registered &&
          !current.wasConnected
        ) {
          if (method === "qr" && pairingId) {
            if (!current.qrTimeoutStarted) {
              current.qrTimeoutStarted = true;

              clearExpiryTimer();

              expiryTimer = setTimeout(() => {
                expireQrPairing(current, pairingId);
              }, 20_000);

              expiryTimer.unref();
            }

            await updatePairing(pairingId, {
              status: "qr",
              qr_data: update.qr,
              pairing_code: null,
              error_message: null
            });

            if (current.manualStop || active !== current) {
              if (current.manualStop) {
                await updatePairing(pairingId, {
                  status: "failed",
                  error_message:
                    "QR code expired after 20 seconds. Please generate a new QR code.",
                  qr_data: null,
                  pairing_code: null
                }).catch(() => undefined);
              }

              return;
            }
          }

          if (
            method === "code" &&
            pairingId &&
            phone &&
            !current.pairingCodeRequested
          ) {
            current.pairingCodeRequested = true;

            try {
              const code = await socket.requestPairingCode(phone);

              if (current.manualStop || active !== current) {
                return;
              }

              await updatePairing(pairingId, {
                status: "code",
                qr_data: null,
                pairing_code: code,
                error_message: null
              });
            } catch {
              await markFailed(
                pairingId,
                "WhatsApp could not issue a pairing code. Please try again later."
              );

              current.manualStop = true;
              socket.end(new Error("Pairing code request failed."));

              if (active === current) active = null;
            }
          }
        }

        if (update.connection === "open") {
          current.wasConnected = true;

          clearExpiryTimer();

          await saveCreds();

          const accountJid =
            socket.user?.id ||
            state.creds.me?.id ||
            null;

          await updateSession({
            status: "connected",
            account_jid: accountJid,
            connected_at: new Date().toISOString()
          });

          if (pairingId) {
            await updatePairing(pairingId, {
              status: "connected",
              account_jid: accountJid,
              qr_data: null,
              pairing_code: null,
              error_message: null
            });
          }

          activeMode = "connected";
          await updateControl();

          await sendSelfConfirmation(
            current,
            accountJid
          );

          console.log("WhatsApp connection is ready.");
        }

        if (update.connection === "close") {
          if (active === current) {
            active = null;
          }

          clearExpiryTimer();

          if (current.manualStop || shuttingDown) {
            return;
          }

          const code = statusCode(
            update.lastDisconnect?.error
          );

          if (code === DisconnectReason.loggedOut) {
            await updateSession({
              status: "logged_out"
            });

            activeMode = "maintenance";
            await updateControl();
            return;
          }

          if (code === DisconnectReason.connectionReplaced) {
            await updateSession({
              status: "disconnected"
            });

            activeMode = "maintenance";
            await updateControl();
            return;
          }

          if (!current.wasConnected && !state.creds.registered) {
            await markFailed(
              pairingId,
              "WhatsApp connection closed before pairing completed."
            );
            return;
          }

          await updateSession({
            status: "disconnected"
          });

          activeMode = "maintenance";
          await updateControl();

          clearReconnectTimer();

          const delay =
            code === DisconnectReason.restartRequired ? 0 : 3000;

          reconnectTimer = setTimeout(() => {
            reconnectTimer = null;

            if (shuttingDown || active || startInProgress) {
              return;
            }

            void connectSocket(
              current.pairingId,
              current.method,
              current.phone,
              null,
              true
            ).catch(() => {
              activeMode = "maintenance";
              void updateSession({ status: "error" }).catch(() => undefined);
              void updateControl().catch(() => undefined);
            });
          }, delay);

          reconnectTimer.unref();
        }
      })().catch(() => {
        console.error("WhatsApp connection state update failed.");
      });
    });

    if (
      method === "code" &&
      pairingId &&
      expiresAt !== null
    ) {
      const remaining = expiresAt - Date.now();

      if (remaining <= 0) {
        current.manualStop = true;
        socket.end(new Error("Pairing request expired."));

        if (active === current) active = null;

        await updatePairing(pairingId, {
          status: "failed",
          error_message: "Pairing request expired.",
          qr_data: null,
          pairing_code: null
        });

        await updateSession({ status: "disconnected" });

        activeMode = "maintenance";
        await updateControl();

        return false;
      }

      expiryTimer = setTimeout(() => {
        if (
          active !== current ||
          current.wasConnected ||
          current.manualStop
        ) {
          return;
        }

        current.manualStop = true;
        socket.end(new Error("Pairing request expired."));

        if (active === current) active = null;

        void updatePairing(pairingId, {
          status: "failed",
          error_message: "Pairing request expired.",
          qr_data: null,
          pairing_code: null
        }).catch(() => undefined);

        void updateSession({
          status: "disconnected"
        }).catch(() => undefined);

        activeMode = "maintenance";

        void updateControl().catch(() => undefined);
      }, remaining);

      expiryTimer.unref();
    }

    return true;
  } finally {
    startInProgress = false;
  }
}

export async function startSocket(
  pairingId: string,
  method: PairMethod,
  phone: string | null,
  expiresAt: number
): Promise<void> {
  if (
    active ||
    startInProgress ||
    reconnectTimer ||
    shuttingDown
  ) {
    throw new Error("A WhatsApp socket is already active.");
  }

  const started = await connectSocket(
    pairingId,
    method,
    phone,
    expiresAt
  );

  if (!started) {
    throw new Error("Could not start WhatsApp pairing.");
  }
}

export async function disconnectSocket(): Promise<void> {
  clearTimers();

  const current = active;
  active = null;

  if (current) {
    current.manualStop = true;
    current.socket.end(new Error("Manual disconnect."));
  }

  await updateSession({
    status: "disconnected"
  });

  activeMode = "maintenance";
  await updateControl();
}

export async function resumeSavedSession(): Promise<void> {
  if (
    active ||
    startInProgress ||
    reconnectTimer ||
    shuttingDown
  ) {
    return;
  }

  await connectSocket(
    null,
    "qr",
    null,
    null,
    true
  );
}

export async function startHeartbeat(): Promise<void> {
  await updateControl();

  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
  }

  heartbeatTimer = setInterval(() => {
    void updateControl().catch(() => {
      console.error("Worker heartbeat update failed.");
    });
  }, 15_000);

  heartbeatTimer.unref();
}

export async function shutdownWorker(): Promise<void> {
  if (shuttingDown) return;

  shuttingDown = true;

  clearTimers();

  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }

  const current = active;
  active = null;

  if (current) {
    current.manualStop = true;
    current.socket.end(new Error("Worker shutting down."));
  }

  activeMode = "maintenance";

  await updateSession({
    status: "disconnected"
  }).catch(() => undefined);

  await updateControl().catch(() => undefined);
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
 * Send a movie document using a temporary private HTTPS URL.
 * The URL must belong to the configured Railway Bucket endpoint.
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
    throw new Error("WhatsApp is not connected.");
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
