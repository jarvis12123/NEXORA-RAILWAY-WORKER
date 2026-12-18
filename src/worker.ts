
import makeWASocket, {
  DisconnectReason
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

  expiryTimer: ReturnType<typeof setTimeout> | null;

  saveCreds: () => Promise<void>;
  credentialSaveQueue: Promise<void>;
  credentialSaveFailed: boolean;
};

type WorkerMode =
  | "pairing"
  | "connected"
  | "maintenance";

const MAX_ACTIVE_PAIRING_SOCKETS = 5;
const MAX_RESTART_ATTEMPTS = 2;
const RESTART_DELAY_MS = 500;

const sockets = new Map<string, ActiveSocket>();
const startingSessions = new Set<string>();

let heartbeatTimer:
  | ReturnType<typeof setInterval>
  | null = null;

let shuttingDown = false;
let lastHeartbeatAt: string | null = null;

function sessionKey(
  botId: string,
  sessionId: string
): string {
  return `${botId}:${sessionId}`;
}

function validUuid(value: string): boolean {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
    value
  );
}

function validSessionId(value: string): boolean {
  return (
    typeof value === "string" &&
    value.length >= 8 &&
    value.length <= 128 &&
    /^[a-zA-Z0-9_-]+$/.test(value)
  );
}

function currentMode(): WorkerMode {
  if (
    sockets.size > 0 ||
    startingSessions.size > 0
  ) {
    return "pairing";
  }

  return "maintenance";
}

function clearSessionTimer(
  current: ActiveSocket
): void {
  if (current.expiryTimer) {
    clearTimeout(current.expiryTimer);
    current.expiryTimer = null;
  }
}

async function updatePairing(
  current: Pick<
    ActiveSocket,
    "botId" | "pairingId"
  >,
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
    throw new Error(
      "Pairing state update failed."
    );
  }
}

async function updateSession(
  current: Pick<
    ActiveSocket,
    "botId" | "sessionId"
  >,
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
    throw new Error(
      "Bot session state update failed."
    );
  }
}

/**
 * Railway Pairing Worker heartbeat.
 *
 * Uses only jarvis_worker_control.
 * Does not modify Main Bot worker lease tables.
 */
async function updateControl(): Promise<void> {
  const mode = currentMode();

  const activePairingId =
    sockets.size === 1
      ? Array.from(sockets.values())[0]
          ?.pairingId ?? null
      : null;

  const now = new Date().toISOString();

  const { error } = await supabase
    .from("jarvis_worker_control")
    .upsert(
      {
        id: 1,
        worker_instance_id:
          config.workerInstanceId,
        active_mode: mode,
        active_pairing_id: activePairingId,
        heartbeat_at: now,
        updated_at: now
      },
      {
        onConflict: "id"
      }
    );

  if (error) {
    throw new Error(
      "Worker heartbeat persistence failed."
    );
  }

  lastHeartbeatAt = now;
}

function getDisconnectStatusCode(
  error: unknown
): number | undefined {
  if (
    !error ||
    typeof error !== "object"
  ) {
    return undefined;
  }

  const output = (
    error as {
      output?: {
        statusCode?: number;
      };
    }
  ).output;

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

  await updateControl().catch(() => undefined);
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
    .slice(
      0,
      -"@s.whatsapp.net".length
    )
    .split(":")[0] ?? "";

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

  const selfJid =
    getVerifiedSelfJid(accountJid);

  if (!selfJid) {
    console.error(
      "Self-confirmation skipped: invalid account JID."
    );

    return;
  }

  current.confirmationSent = true;

  const { error: claimError } =
    await supabase
      .from("jarvis_pairing_notifications")
      .insert({
        pairing_id: current.pairingId,
        status: "sending"
      });

  if (claimError) {
    console.error(
      "Pairing notification could not be claimed."
    );

    return;
  }

  try {
    const startedAt = performance.now();

    const { error: pingError } =
      await supabase
        .from("jarvis_bot_session_state")
        .select("session_id")
        .eq("bot_id", current.botId)
        .eq("session_id", current.sessionId)
        .single();

    const pingMs = Math.max(
      0,
      Math.round(
        performance.now() - startedAt
      )
    );

    if (pingError) {
      throw new Error(
        "Supabase connectivity check failed."
      );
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

    await current.socket.sendMessage(
      selfJid,
      {
        text: message
      }
    );

    const { error: notificationError } =
      await supabase
        .from("jarvis_pairing_notifications")
        .update({
          status: "sent",
          sent_at: new Date().toISOString(),
          error_message: null
        })
        .eq(
          "pairing_id",
          current.pairingId
        );

    if (notificationError) {
      console.error(
        "Could not update notification delivery status."
      );
    }
  } catch {
    await supabase
      .from("jarvis_pairing_notifications")
      .update({
        status: "failed",
        error_message:
          "Confirmation delivery failed."
      })
      .eq(
        "pairing_id",
        current.pairingId
      )
      .then(
        () => undefined,
        () => undefined
      );

    console.error(
      "Self-confirmation delivery failed."
    );
  }
}

/**
 * Message listener is isolated by Bot + session.
 * Message contents and personal identifiers are not logged.
 */
function registerMessageListener(
  current: ActiveSocket
): void {
  current.socket.ev.on(
    "messages.upsert",
    ({ messages, type }) => {
      const key = sessionKey(
        current.botId,
        current.sessionId
      );

      if (
        type !== "notify" ||
        sockets.get(key) !== current ||
        current.manualStop ||
        !current.wasConnected
      ) {
        return;
      }

      for (const message of messages) {
        if (
          message.key.fromMe ||
          !message.key.remoteJid ||
          message.key.remoteJid ===
            "status@broadcast"
        ) {
          continue;
        }

        console.log(
          "Incoming WhatsApp message received.",
          JSON.stringify({
            chatType:
              message.key.remoteJid.endsWith("@g.us")
                ? "group"
                : "private",

            hasContent: Boolean(
              message.message
            ),

            timestamp:
              message.messageTimestamp
                ? Number(
                    message.messageTimestamp
                  )
                : null
          })
        );
      }
    }
  );
}

/**
 * Stop only the selected session.
 */
function stopSocket(
  current: ActiveSocket,
  reason: string
): void {
  if (current.manualStop) {
    return;
  }

  current.manualStop = true;

  const key = sessionKey(
    current.botId,
    current.sessionId
  );

  if (sockets.get(key) === current) {
    sockets.delete(key);
  }

  clearSessionTimer(current);

  try {
    current.socket.end(
      new Error(reason)
    );
  } catch {
    console.error(
      "Could not close WhatsApp socket cleanly."
    );
  }

  void updateControl().catch(() => {
    console.error(
      "Worker control update failed."
    );
  });
}

/**
 * Expire only the matching pairing session.
 */
function expirePairing(
  current: ActiveSocket
): void {
  const key = sessionKey(
    current.botId,
    current.sessionId
  );

  if (
    sockets.get(key) !== current ||
    current.wasConnected ||
    current.manualStop
  ) {
    return;
  }

  stopSocket(
    current,
    "Pairing request expired."
  );

  void updatePairing(current, {
    status: "expired",
    error_message:
      "Pairing request expired. Please try again.",
    qr_data: null,
    pairing_code: null
  }).catch(() => undefined);

  void updateSession(current, {
    status: "disconnected"
  }).catch(() => undefined);
}

async function flushCredentials(
  current: ActiveSocket
): Promise<void> {
  await current.credentialSaveQueue;

  if (current.credentialSaveFailed) {
    throw new Error(
      "Authentication persistence failed."
    );
  }
}

/**
 * Restart the temporary socket after WhatsApp requests it.
 *
 * This is a controlled recovery path. Registered credentials
 * are accepted only when reconnecting after restartRequired.
 */
function schedulePairingRestart(
  current: ActiveSocket,
  allowRegistered: boolean,
  restartCount: number
): void {
  const key = sessionKey(
    current.botId,
    current.sessionId
  );

  if (
    current.manualStop ||
    sockets.get(key) !== current ||
    shuttingDown
  ) {
    return;
  }

  if (restartCount >= MAX_RESTART_ATTEMPTS) {
    void markFailed(
      current,
      "WhatsApp restart limit reached. Please start a new pairing attempt."
    );

    stopSocket(
      current,
      "Pairing restart limit reached."
    );

    return;
  }

  stopSocket(
    current,
    "WhatsApp requested a pairing restart."
  );

  const timer = setTimeout(() => {
    if (shuttingDown) {
      return;
    }

    void connectSocket(
      current.botId,
      current.sessionId,
      current.pairingId,
      current.method,
      current.phone,
      current.expiresAt,
      allowRegistered,
      restartCount + 1
    ).catch(async () => {
      await updatePairing(
        current,
        {
          status: "failed",
          error_message:
            "WhatsApp session reconnect failed. Please start a new pairing attempt.",
          qr_data: null,
          pairing_code: null
        }
      ).catch(() => undefined);

      await updateSession(
        current,
        {
          status: "error"
        }
      ).catch(() => undefined);

      console.error(
        "WhatsApp pairing reconnect failed."
      );
    });
  }, RESTART_DELAY_MS);

  timer.unref();
}

async function connectSocket(
  botId: string,
  sessionId: string,
  pairingId: string,
  method: PairMethod,
  phone: string | null,
  expiresAt: number,
  allowRegistered = false,
  restartCount = 0
): Promise<void> {
  if (shuttingDown) {
    throw new Error(
      "Worker is shutting down."
    );
  }

  if (
    !validUuid(botId) ||
    !validUuid(pairingId) ||
    !validSessionId(sessionId)
  ) {
    throw new Error(
      "Invalid pairing identifiers."
    );
  }

  if (
    method !== "qr" &&
    method !== "code"
  ) {
    throw new Error(
      "Invalid pairing method."
    );
  }

  if (
    !Number.isFinite(expiresAt) ||
    expiresAt <= Date.now()
  ) {
    throw new Error(
      "Pairing request has expired."
    );
  }

  const key = sessionKey(
    botId,
    sessionId
  );

  if (
    sockets.has(key) ||
    startingSessions.has(key)
  ) {
    throw new Error(
      "A pairing process already exists for this session."
    );
  }

  if (
    sockets.size + startingSessions.size >=
    MAX_ACTIVE_PAIRING_SOCKETS
  ) {
    throw new Error(
      "Worker pairing capacity reached. Please retry later."
    );
  }

  startingSessions.add(key);

  const identity = {
    botId,
    sessionId,
    pairingId
  };

  let current: ActiveSocket | null = null;

  try {
    const {
      state,
      saveCreds
    } = await createSupabaseAuthState(
      botId,
      sessionId
    );

    /**
     * Registered credentials are blocked during normal pairing.
     * They are accepted only by the restart recovery path.
     */
    if (
      state.creds.registered &&
      !allowRegistered
    ) {
      throw new Error(
        "This session already contains registered credentials. Create a fresh session to pair again."
      );
    }

    if (shuttingDown) {
      throw new Error(
        "Worker is shutting down."
      );
    }

    await updateSession(identity, {
      status: "connecting"
    });

    const socket = makeWASocket({
      auth: state,
      markOnlineOnConnect: false,
      syncFullHistory: false
    });

    current = {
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
      qrTimeoutStarted: false,

      expiryTimer: null,

      saveCreds,

      credentialSaveQueue:
        Promise.resolve(),

      credentialSaveFailed: false
    };

    sockets.set(key, current);

    socket.ev.on(
      "creds.update",
      () => {
        if (
          !current ||
          current.manualStop
        ) {
          return;
        }

        current.credentialSaveQueue =
          current.credentialSaveQueue.then(
            async () => {
              try {
                await current!.saveCreds();
              } catch {
                current!.credentialSaveFailed =
                  true;

                console.error(
                  "Authentication persistence failed."
                );
              }
            }
          );
      }
    );

    registerMessageListener(current);

    socket.ev.on(
      "connection.update",
      (update) => {
        if (!current) {
          return;
        }

        void (async () => {
          const active = current!;

          if (
            active.manualStop ||
            sockets.get(key) !== active
          ) {
            return;
          }

          /**
           * QR pairing.
           */
          if (
            update.qr &&
            !active.wasConnected
          ) {
            if (method === "qr") {
              if (!active.qrTimeoutStarted) {
                active.qrTimeoutStarted = true;

                active.expiryTimer =
                  setTimeout(
                    () => expirePairing(active),
                    Math.min(
                      20_000,
                      Math.max(
                        1,
                        expiresAt - Date.now()
                      )
                    )
                  );

                active.expiryTimer.unref();
              }

              await updatePairing(active, {
                status: "qr",
                qr_data: update.qr,
                pairing_code: null,
                error_message: null
              });
            }

            /**
             * Pairing code request.
             *
             * Do not request a second code when recovering
             * an already registered WhatsApp session.
             */
            if (
              method === "code" &&
              phone &&
              !active.pairingCodeRequested &&
              !allowRegistered
            ) {
              active.pairingCodeRequested = true;

              try {
                const code =
                  await socket.requestPairingCode(
                    phone
                  );

                if (
                  active.manualStop ||
                  sockets.get(key) !== active
                ) {
                  return;
                }

                await updatePairing(active, {
                  status: "code",
                  qr_data: null,
                  pairing_code: code,
                  error_message: null
                });
              } catch {
                await markFailed(
                  active,
                  "WhatsApp could not issue a pairing code. Please try again."
                );

                stopSocket(
                  active,
                  "Pairing code request failed."
                );
              }
            }
          }

          /**
           * Connection opened.
           */
          if (
            update.connection === "open" &&
            !active.wasConnected
          ) {
            clearSessionTimer(active);

            try {
              // Persist current credentials first.
              await active.saveCreds();

              // Wait for all queued credential updates.
              await flushCredentials(active);
            } catch {
              stopSocket(
                active,
                "Authentication persistence failed."
              );

              await markFailed(
                active,
                "Could not securely save the complete WhatsApp session."
              );

              return;
            }

            if (
              active.manualStop ||
              sockets.get(key) !== active
            ) {
              return;
            }

            const accountJid =
              socket.user?.id ||
              state.creds.me?.id ||
              null;

            const now =
              new Date().toISOString();

            /**
             * Save session status first.
             */
            try {
              await updateSession(active, {
                status: "connected",
                account_jid: accountJid,
                connected_at: now,
                last_saved_at: now
              });

              /**
               * Then mark pairing successful.
               */
              await updatePairing(active, {
                status: "connected",
                account_jid: accountJid,
                qr_data: null,
                pairing_code: null,
                error_message: null
              });
            } catch {
              stopSocket(
                active,
                "Session confirmation persistence failed."
              );

              await markFailed(
                active,
                "WhatsApp credentials were saved, but session status could not be confirmed."
              );

              return;
            }

            active.wasConnected = true;

            await sendSelfConfirmation(
              active,
              accountJid
            );

            try {
              await flushCredentials(active);
            } catch {
              await markFailed(
                active,
                "Authentication state could not be fully saved."
              );

              stopSocket(
                active,
                "Authentication persistence failed."
              );

              return;
            }

            /**
             * Pairing Worker is temporary.
             * Main Bot owns the long-running connection.
             */
            stopSocket(
              active,
              "Pairing completed; encrypted session saved."
            );

            console.log(
              "Pairing completed. Session saved; pairing socket closed."
            );
          }

          /**
           * Connection closed.
           */
          if (
            update.connection === "close"
          ) {
            clearSessionTimer(active);

            if (
              active.manualStop ||
              shuttingDown
            ) {
              return;
            }

            const code =
              getDisconnectStatusCode(
                update.lastDisconnect?.error
              );

            /**
             * WhatsApp restart recovery.
             *
             * restartRequired is not automatically a pairing
             * failure. Save credentials, then reconnect using
             * the same Bot + session + pairing identity.
             */
            if (
              code ===
              DisconnectReason.restartRequired
            ) {
              try {
                await flushCredentials(active);

                if (
                  active.manualStop ||
                  sockets.get(key) !== active
                ) {
                  return;
                }

                const registered =
                  Boolean(state.creds.registered);

                console.log(
                  "WhatsApp requested a restart. Credentials saved; reconnect scheduled."
                );

                schedulePairingRestart(
                  active,
                  registered,
                  restartCount
                );

              } catch {
                await markFailed(
                  active,
                  "WhatsApp credentials could not be securely saved during restart."
                );

                stopSocket(
                  active,
                  "Pairing restart credential save failed."
                );
              }

              return;
            }

            if (active.wasConnected) {
              // Preserve successful saved session.
              await updateSession(
                active,
                {
                  status: "connected"
                }
              ).catch(() => undefined);

              return;
            }

            if (
              code === DisconnectReason.loggedOut
            ) {
              await updateSession(
                active,
                {
                  status: "logged_out"
                }
              ).catch(() => undefined);

              await updatePairing(
                active,
                {
                  status: "failed",
                  error_message:
                    "WhatsApp reported a logged-out session.",
                  qr_data: null,
                  pairing_code: null
                }
              ).catch(() => undefined);

              stopSocket(
                active,
                "WhatsApp session logged out."
              );

              return;
            }

            await markFailed(
              active,
              "WhatsApp connection closed before pairing completed."
            );

            stopSocket(
              active,
              "Pairing connection closed."
            );
          }
        })().catch(() => {
          console.error(
            "WhatsApp connection state update failed."
          );
        });
      }
    );

    const remaining =
      expiresAt - Date.now();

    if (remaining <= 0) {
      expirePairing(current);
      return;
    }

    current.expiryTimer = setTimeout(
      () => expirePairing(current!),
      remaining
    );

    current.expiryTimer.unref();

    await updateControl();

  } catch (error) {
    if (current) {
      stopSocket(
        current,
        "Pairing startup failed."
      );
    }

    throw error;

  } finally {
    startingSessions.delete(key);

    await updateControl().catch(() => {
      console.error(
        "Worker control update failed."
      );
    });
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
}

/**
 * Disconnect one session only.
 */
export async function disconnectSocket(
  botId: string,
  sessionId: string
): Promise<string | null> {
  const key = sessionKey(
    botId,
    sessionId
  );

  const current = sockets.get(key);

  if (!current) {
    if (startingSessions.has(key)) {
      throw new Error(
        "Pairing startup is still in progress. Please retry."
      );
    }

    return null;
  }

  const pairingId = current.pairingId;

  const wasConnected =
    current.wasConnected;

  stopSocket(
    current,
    "Pairing socket manually stopped."
  );

  if (!wasConnected) {
    await updateSession(
      current,
      {
        status: "disconnected"
      }
    );
  }

  await updateControl();

  return pairingId;
}

/**
 * Start persistent Worker heartbeat.
 */
export async function startHeartbeat(): Promise<void> {
  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }

  await updateControl();

  heartbeatTimer = setInterval(() => {
    void updateControl().catch(() => {
      console.error(
        "Worker heartbeat update failed."
      );
    });
  }, 15_000);

  heartbeatTimer.unref();
}

/**
 * Graceful shutdown for every active pairing socket.
 */
export async function shutdownWorker(): Promise<void> {
  if (shuttingDown) {
    return;
  }

  shuttingDown = true;

  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }

  const currentSockets =
    Array.from(sockets.values());

  for (const current of currentSockets) {
    const wasConnected =
      current.wasConnected;

    stopSocket(
      current,
      "Worker shutting down."
    );

    if (!wasConnected) {
      await updateSession(
        current,
        {
          status: "disconnected"
        }
      ).catch(() => undefined);
    }
  }

  await updateControl().catch(() => {
    console.error(
      "Final Worker heartbeat update failed."
    );
  });
}

/**
 * Public worker health snapshot.
 */
export function healthSnapshot() {
  return {
    status: "healthy",

    worker_instance_id:
      config.workerInstanceId,

    active_mode: currentMode(),

    socket_active:
      sockets.size > 0,

    active_sessions:
      sockets.size,

    starting_sessions:
      startingSessions.size,

    max_active_sessions:
      MAX_ACTIVE_PAIRING_SOCKETS,

    heartbeat_at:
      lastHeartbeatAt
  };
}

export function isWhatsAppReady(): boolean {
  for (const current of sockets.values()) {
    if (
      current.wasConnected &&
      !current.manualStop
    ) {
      return true;
    }
  }

  return false;
}

/**
 * Movie Center compatibility.
 * Long-running movie delivery belongs in Main Bot.
 */
export async function sendMovieDocument(
  recipientJid: string,
  fileUrl: string,
  fileName: string,
  quality: string
): Promise<void> {
  const current = Array.from(
    sockets.values()
  ).find(
    (item) =>
      item.wasConnected &&
      !item.manualStop
  );

  if (!current) {
    throw new Error(
      "The pairing worker has no active long-lived WhatsApp connection. Use the Main Bot for document delivery."
    );
  }

  if (
    !recipientJid.endsWith(
      "@s.whatsapp.net"
    ) &&
    !recipientJid.endsWith("@g.us")
  ) {
    throw new Error(
      "Invalid WhatsApp recipient."
    );
  }

  let parsedUrl: URL;
  let endpoint: URL;

  try {
    parsedUrl = new URL(fileUrl);
    endpoint = new URL(config.awsEndpoint);
  } catch {
    throw new Error(
      "Invalid movie file URL."
    );
  }

  const allowedHosts = new Set([
    endpoint.hostname.toLowerCase(),

    `${config.awsBucketName}.${endpoint.hostname}`
      .toLowerCase()
  ]);

  if (
    parsedUrl.protocol !== "https:" ||
    parsedUrl.username ||
    parsedUrl.password ||
    parsedUrl.port ||
    !allowedHosts.has(
      parsedUrl.hostname.toLowerCase()
    )
  ) {
    throw new Error(
      "Untrusted movie file URL."
    );
  }

  const safeName = fileName
    .replace(/[\\/]/g, "_")
    .replace(/[^\p{L}\p{N}._ -]/gu, "")
    .trim()
    .slice(0, 180);

  if (!safeName) {
    throw new Error(
      "Invalid movie file name."
    );
  }

  await current.socket.sendMessage(
    recipientJid,
    {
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
    }
  );
}
