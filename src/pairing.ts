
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

type BotSession = {
  bot_id: string;
  session_id: string;
  status: string;
};

function isUuid(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
      value
    )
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

function validatePhone(value: string): boolean {
  return /^[1-9]\d{9,14}$/.test(value);
}

function isPairingRequest(
  value: unknown
): value is PairingRequest {
  if (typeof value !== "object" || value === null) {
    return false;
  }

  if (
    !("pairing_id" in value) ||
    !("bot_id" in value) ||
    !("status" in value) ||
    !("requested_method" in value) ||
    !("expires_at" in value) ||
    !("phone_ciphertext" in value) ||
    !("phone_iv" in value) ||
    !("phone_auth_tag" in value)
  ) {
    return false;
  }

  return (
    typeof value.pairing_id === "string" &&
    typeof value.bot_id === "string" &&
    typeof value.status === "string" &&
    (
      value.requested_method === "qr" ||
      value.requested_method === "code"
    ) &&
    (
      typeof value.expires_at === "string" ||
      value.expires_at === null
    ) &&
    (
      typeof value.phone_ciphertext === "string" ||
      value.phone_ciphertext === null
    ) &&
    (
      typeof value.phone_iv === "string" ||
      value.phone_iv === null
    ) &&
    (
      typeof value.phone_auth_tag === "string" ||
      value.phone_auth_tag === null
    )
  );
}

function isBotSession(
  value: unknown
): value is BotSession {
  if (typeof value !== "object" || value === null) {
    return false;
  }

  if (
    !("bot_id" in value) ||
    !("session_id" in value) ||
    !("status" in value)
  ) {
    return false;
  }

  return (
    typeof value.bot_id === "string" &&
    typeof value.session_id === "string" &&
    typeof value.status === "string"
  );
}

/**
 * Mark only the selected pairing request as failed.
 *
 * The shared session status is intentionally untouched.
 */
async function setPairingFailed(
  botId: string,
  pairingId: string,
  message: string
): Promise<void> {
  const { error } = await supabase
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
    .in("status", [
      "starting",
      "qr",
      "code"
    ]);

  if (error) {
    console.error(
      "Could not update failed pairing request:",
      error.message
    );
  }
}

/**
 * Start a new QR or Pair Code operation.
 *
 * The Pair Website creates the Bot, session and queued
 * pairing request before calling this function.
 */
export async function startPairingRequest(
  botId: string,
  sessionId: string,
  pairingId: string,
  method: PairMethod
): Promise<void> {
  // 1. Validate identifiers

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

  // 2. Verify Bot instance

  const {
    data: bot,
    error: botError
  } = await supabase
    .from("jarvis_bot_instances")
    .select("id,uid,status")
    .eq("id", botId)
    .maybeSingle();

  if (botError) {
    console.error(
      "Bot lookup failed:",
      botError.message
    );

    throw new Error(
      "Could not verify the Bot instance."
    );
  }

  if (!bot) {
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

  // 3. Verify session

  const {
    data: sessionData,
    error: sessionError
  } = await supabase
    .from("jarvis_bot_session_state")
    .select("bot_id,session_id,status")
    .eq("bot_id", botId)
    .eq("session_id", sessionId)
    .maybeSingle();

  if (sessionError) {
    console.error(
      "Session lookup failed:",
      sessionError.message
    );

    throw new Error(
      "Could not verify the Bot session."
    );
  }

  if (!isBotSession(sessionData)) {
    throw new Error(
      "Bot session was not found or has invalid data."
    );
  }

  const session = sessionData;

  if (
    session.bot_id !== botId ||
    session.session_id !== sessionId
  ) {
    throw new Error(
      "Bot session identity does not match."
    );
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

  // 4. Retrieve exact pairing request

  const {
    data: pairingData,
    error: pairingError
  } = await supabase
    .from("jarvis_bot_pairing_requests")
    .select(
      [
        "pairing_id",
        "bot_id",
        "status",
        "requested_method",
        "expires_at",
        "phone_ciphertext",
        "phone_iv",
        "phone_auth_tag"
      ].join(",")
    )
    .eq("pairing_id", pairingId)
    .eq("bot_id", botId)
    .maybeSingle();

  if (pairingError) {
    console.error(
      "Pairing request lookup failed:",
      pairingError.message
    );

    throw new Error(
      "Could not retrieve the pairing request."
    );
  }

  if (!isPairingRequest(pairingData)) {
    throw new Error(
      "Pairing request was not found or has invalid data."
    );
  }

  const pairing = pairingData;

  if (
    pairing.pairing_id !== pairingId ||
    pairing.bot_id !== botId
  ) {
    throw new Error(
      "Pairing request identity does not match."
    );
  }

  // 5. Verify pairing request status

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

  // 6. Verify expiration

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

  // 7. Decrypt Pair Code phone number when required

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

    try {
      phone = decrypt({
        ciphertext: pairing.phone_ciphertext,
        iv: pairing.phone_iv,
        auth_tag: pairing.phone_auth_tag
      });
    } catch {
      throw new Error(
        "Could not decrypt the pairing phone number."
      );
    }

    if (!validatePhone(phone)) {
      throw new Error(
        "Stored phone number is invalid."
      );
    }
  }

  // 8. Atomically claim the pairing request

  const {
    data: claimed,
    error: claimError
  } = await supabase
    .from("jarvis_bot_pairing_requests")
    .update({
      status: "starting",
      error_message: null,
      qr_data: null,
      pairing_code: null,
      updated_at: new Date().toISOString()
    })
    .eq("bot_id", botId)
    .eq("pairing_id", pairingId)
    .eq("status", "queued")
    .select("pairing_id")
    .maybeSingle();

  if (claimError) {
    console.error(
      "Pairing claim failed:",
      claimError.message
    );

    throw new Error(
      "Could not claim the pairing request."
    );
  }

  if (!claimed) {
    throw new Error(
      "Pairing request was already claimed or is no longer active."
    );
  }

  // 9. Start Railway Worker pairing socket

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

    throw error;
  }
}

/**
 * Disconnect only a temporary pairing socket.
 *
 * preserveSession must always be true.
 * Existing WhatsApp authentication records are preserved.
 */
export async function disconnectPairing(
  botId: string,
  sessionId: string,
  preserveSession: boolean
): Promise<void> {
  // 1. Validate identifiers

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

  // 2. Verify session exists

  const {
    data: sessionData,
    error: sessionError
  } = await supabase
    .from("jarvis_bot_session_state")
    .select("bot_id,session_id,status")
    .eq("bot_id", botId)
    .eq("session_id", sessionId)
    .maybeSingle();

  if (sessionError) {
    console.error(
      "Session lookup failed:",
      sessionError.message
    );

    throw new Error(
      "Could not verify the Bot session."
    );
  }

  if (!isBotSession(sessionData)) {
    throw new Error(
      "Bot session was not found or has invalid data."
    );
  }

  const session = sessionData;

  if (
    session.bot_id !== botId ||
    session.session_id !== sessionId
  ) {
    throw new Error(
      "Bot session identity does not match."
    );
  }

  // Never disconnect an already connected session.

  if (session.status === "connected") {
    throw new Error(
      "This WhatsApp session is already connected. Its saved session cannot be disconnected through the pairing cancellation endpoint."
    );
  }

  // 3. Stop only the selected temporary socket

  const pairingId = await disconnectSocket(
    botId,
    sessionId
  );

  if (!pairingId) {
    return;
  }

  // 4. Update matching pairing request

  const {
    error: updateError
  } = await supabase
    .from("jarvis_bot_pairing_requests")
    .update({
      status: "disconnected",
      qr_data: null,
      pairing_code: null,
      error_message: null,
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
    console.error(
      "Pairing disconnect state update failed:",
      updateError.message
    );

    throw new Error(
      "Could not update the pairing state."
    );
  }

  // The Worker owns the temporary session lifecycle.
  // Authentication records remain untouched.
}
