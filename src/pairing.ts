import { supabase } from "./supabase.js";
import { decrypt } from "./crypto.js";
import {
  startSocket,
  disconnectSocket
} from "./worker.js";

export type PairMethod = "qr" | "code";

type PairingRequest = {
  pairing_id: string;
  bot_id: string;
  status: string;
  requested_method: PairMethod;
  expires_at: string | null;
  phone_ciphertext: string | null;
  phone_iv: string | null;
  phone_auth_tag: string | null;
};

function isUuid(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(value)
  );
}

function validateSessionId(
  value: unknown
): value is string {
  return (
    typeof value === "string" &&
    value.length >= 8 &&
    value.length <= 128 &&
    /^[a-zA-Z0-9_-]+$/.test(value)
  );
}

async function setPairingFailed(
  botId: string,
  pairingId: string,
  message: string
): Promise<void> {
  await supabase
    .from("jarvis_bot_pairing_requests")
    .update({
      status: "failed",
      qr_data: null,
      pairing_code: null,
      error_message: message,
      updated_at: new Date().toISOString()
    })
    .eq("bot_id", botId)
    .eq("pairing_id", pairingId)
    .eq("status", "starting");
}

async function setSessionErrorIfConnecting(
  botId: string,
  sessionId: string
): Promise<void> {
  await supabase
    .from("jarvis_bot_session_state")
    .update({
      status: "error",
      updated_at: new Date().toISOString()
    })
    .eq("bot_id", botId)
    .eq("session_id", sessionId)
    .eq("status", "connecting");
}

export async function startPairingRequest(
  botId: string,
  sessionId: string,
  pairingId: string,
  method: PairMethod
): Promise<void> {
  if (
    !isUuid(botId) ||
    !isUuid(pairingId) ||
    !validateSessionId(sessionId)
  ) {
    throw new Error(
      "Invalid bot, session, or pairing identifier."
    );
  }

  if (method !== "qr" && method !== "code") {
    throw new Error("Invalid pairing method.");
  }

  // Verify Bot instance.
  const { data: bot, error: botError } =
    await supabase
      .from("jarvis_bot_instances")
      .select("id,uid,status")
      .eq("id", botId)
      .maybeSingle();

  if (botError || !bot) {
    throw new Error("Bot instance was not found.");
  }

  if (
    bot.status === "stopped" ||
    bot.status === "error"
  ) {
    throw new Error(
      "This Bot is not available for pairing."
    );
  }

  // Verify session ownership.
  const { data: session, error: sessionError } =
    await supabase
      .from("jarvis_bot_session_state")
      .select("bot_id,session_id,status")
      .eq("bot_id", botId)
      .eq("session_id", sessionId)
      .maybeSingle();

  if (sessionError || !session) {
    throw new Error("Bot session was not found.");
  }

  if (session.status === "connected") {
    throw new Error(
      "This session is already connected."
    );
  }

  if (session.status === "connecting") {
    throw new Error(
      "This session already has a pairing operation in progress."
    );
  }

  // Read exact pairing request.
  const { data, error } = await supabase
    .from("jarvis_bot_pairing_requests")
    .select(
      "pairing_id,bot_id,status,requested_method,expires_at,phone_ciphertext,phone_iv,phone_auth_tag"
    )
    .eq("pairing_id", pairingId)
    .eq("bot_id", botId)
    .maybeSingle();

  if (error || !data) {
    throw new Error(
      "Pairing request was not found."
    );
  }

  const pairing = data as PairingRequest;

  if (pairing.status !== "queued") {
    throw new Error(
      "Pairing request is no longer available. Create a new request."
    );
  }

  if (pairing.requested_method !== method) {
    throw new Error(
      "Pairing method does not match the request."
    );
  }

  if (!pairing.expires_at) {
    throw new Error(
      "Pairing expiry is unavailable."
    );
  }

  const expiresAt = new Date(
    pairing.expires_at
  ).getTime();

  if (
    !Number.isFinite(expiresAt) ||
    expiresAt <= Date.now()
  ) {
    throw new Error(
      "Pairing request has expired."
    );
  }

  let phone: string | null = null;

  if (method === "code") {
    if (
      !pairing.phone_ciphertext ||
      !pairing.phone_iv ||
      !pairing.phone_auth_tag
    ) {
      throw new Error(
        "Encrypted phone number is unavailable."
      );
    }

    phone = decrypt({
      ciphertext: pairing.phone_ciphertext,
      iv: pairing.phone_iv,
      auth_tag: pairing.phone_auth_tag
    });

    if (!/^[1-9]\d{9,14}$/.test(phone)) {
      throw new Error(
        "Stored phone number is invalid."
      );
    }
  }

  // Atomically claim queued -> starting.
  const { data: claimed, error: claimError } =
    await supabase
      .from("jarvis_bot_pairing_requests")
      .update({
        status: "starting",
        error_message: null,
        updated_at: new Date().toISOString()
      })
      .eq("bot_id", botId)
      .eq("pairing_id", pairingId)
      .eq("status", "queued")
      .select("pairing_id")
      .maybeSingle();

  if (claimError || !claimed) {
    throw new Error(
      "Pairing request was already claimed or is no longer active."
    );
  }

  try {
    await startSocket(
      botId,
      sessionId,
      pairingId,
      method,
      phone,
      expiresAt
    );
  } catch (error) {
    await setPairingFailed(
      botId,
      pairingId,
      "Pairing worker could not start this request."
    );

    // Only mark a session that actually entered
    // the connecting state. Do not overwrite
    // an existing registered session.
    await setSessionErrorIfConnecting(
      botId,
      sessionId
    );

    throw error;
  }
}

export async function disconnectPairing(
  botId: string,
  sessionId: string,
  preserveSession: boolean
): Promise<void> {
  if (
    !isUuid(botId) ||
    !validateSessionId(sessionId)
  ) {
    throw new Error(
      "Invalid bot or session identifier."
    );
  }

  if (preserveSession !== true) {
    throw new Error(
      "Session preservation must be explicitly enabled."
    );
  }

  const { data: session, error: sessionError } =
    await supabase
      .from("jarvis_bot_session_state")
      .select("bot_id,session_id")
      .eq("bot_id", botId)
      .eq("session_id", sessionId)
      .maybeSingle();

  if (sessionError || !session) {
    throw new Error("Bot session was not found.");
  }

  const pairingId = await disconnectSocket(
    botId,
    sessionId
  );

  // No active pairing socket means there is
  // no active pairing request to disconnect.
  // Saved session data remains untouched.
  if (!pairingId) {
    return;
  }

  const { error: updateError } = await supabase
    .from("jarvis_bot_pairing_requests")
    .update({
      status: "disconnected",
      qr_data: null,
      pairing_code: null,
      updated_at: new Date().toISOString()
    })
    .eq("bot_id", botId)
    .eq("pairing_id", pairingId)
    .in("status", [
      "queued",
      "starting",
      "qr",
      "code"
    ]);

  if (updateError) {
    throw new Error(
      "Could not update the pairing state."
    );
  }
}
