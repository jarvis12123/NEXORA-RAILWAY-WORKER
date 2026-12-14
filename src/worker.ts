
import makeWASocket, {
  DisconnectReason
} from "@whiskeysockets/baileys";

import type { AuthenticationState } from "@whiskeysockets/baileys";
import { config } from "./config.js";
import { supabase } from "./supabase.js";
import { createSupabaseAuthState } from "./auth-store.js";

type PairMethod = "qr" | "code";

type ActiveSocket = {
  socket: ReturnType<typeof makeWASocket>;
  pairingId: string | null;
  method: PairMethod;
  phone: string | null;
  wasConnected: boolean;
  manualStop: boolean;
};

let active: ActiveSocket | null = null;
let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
let expiryTimer: ReturnType<typeof setTimeout> | null = null;
let activeMode: "pairing" | "connected" | "maintenance" = "maintenance";
let heartbeatTimer: ReturnType<typeof setInterval> | null = null;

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

  if (error) throw new Error("Pairing state update failed.");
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

  if (error) throw new Error("Session state update failed.");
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

  if (error) throw new Error("Worker control update failed.");
}

function statusCode(error: unknown): number | undefined {
  if (!error || typeof error !== "object") return undefined;

  const output = (error as {
    output?: { statusCode?: number }
  }).output;

  return output?.statusCode;
}

function clearTimers(): void {
  if (reconnectTimer) clearTimeout(reconnectTimer);
  if (expiryTimer) clearTimeout(expiryTimer);

  reconnectTimer = null;
  expiryTimer = null;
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

async function connectSocket(
  pairingId: string | null,
  method: PairMethod,
  phone: string | null
): Promise<void> {
  if (active) {
    throw new Error("A WhatsApp socket is already active.");
  }

  const { state, saveCreds } = await createSupabaseAuthState();

  await updateSession({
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
    pairingId,
    method,
    phone,
    wasConnected: false,
    manualStop: false
  };

  active = current;

  socket.ev.on("creds.update", () => {
    void saveCreds().catch(() => {
      console.error("Could not persist updated authentication.");
    });
  });

  socket.ev.on("connection.update", (update) => {
    void (async () => {
      if (update.qr && !state.creds.registered) {
        if (method === "qr" && pairingId) {
          await updatePairing(pairingId, {
            status: "qr",
            qr_data: update.qr,
            pairing_code: null,
            error_message: null
          });
        }

        if (
          method === "code" &&
          pairingId &&
          phone &&
          !current.wasConnected
        ) {
          try {
            const code = await socket.requestPairingCode(phone);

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
          }
        }
      }

      if (update.connection === "open") {
        current.wasConnected = true;

        if (expiryTimer) clearTimeout(expiryTimer);
        expiryTimer = null;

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
      }

      if (update.connection === "close") {
        if (active === current) active = null;

        if (current.manualStop) return;

        const code = statusCode(update.lastDisconnect?.error);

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

        const delay =
          code === DisconnectReason.restartRequired ? 0 : 3000;

        reconnectTimer = setTimeout(() => {
          reconnectTimer = null;

          void connectSocket(
            current.pairingId,
            current.method,
            current.phone
          ).catch(() => {
            activeMode = "maintenance";
            void updateSession({ status: "error" });
            void updateControl();
          });
        }, delay);
      }
    })().catch(() => {
      console.error("WhatsApp connection state update failed.");
    });
  });

  if (pairingId) {
    expiryTimer = setTimeout(() => {
      if (active !== current || current.wasConnected) return;

      current.manualStop = true;
      socket.end(new Error("Pairing request expired."));

      if (active === current) active = null;

      activeMode = "maintenance";

      void updateSession({ status: "disconnected" });
      void updateControl();
    }, 120_000);
  }
}

export async function startSocket(
  pairingId: string,
  method: PairMethod,
  phone: string | null
): Promise<void> {
  if (active || reconnectTimer) {
    throw new Error("A WhatsApp socket is already active.");
  }

  await connectSocket(pairingId, method, phone);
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
  if (active || reconnectTimer) return;

  const { state } = await createSupabaseAuthState();

  if (!state.creds.registered) return;

  await connectSocket(null, "qr", null);
}

export async function startHeartbeat(): Promise<void> {
  await updateControl();

  if (heartbeatTimer) clearInterval(heartbeatTimer);

  heartbeatTimer = setInterval(() => {
    void updateControl().catch(() => {
      console.error("Worker heartbeat update failed.");
    });
  }, 15_000);

  heartbeatTimer.unref();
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
