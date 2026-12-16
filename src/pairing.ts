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

function validateSessionId(value: unknown): value is string {
  return (
    typeof value === "string" &&
    value.length >= 8 &&
    value.length <= 128 &&
    /^[a-zA-Z0-9_-]+$/.test(value)
  );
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
    throw new Error("Invalid bot, session, or pairing identifier.");
  }

  if (method !== "qr" && method !== "code") {
    throw new Error("Invalid pairing method.");
  }

  // Verify the Bot instance exists.
  const { data: bot, error: botError } = await supabase
    .from("jarvis_bot_instances")
    .select("id,uid,status")
    .eq("id", botId)
    .maybeSingle();

  if (botError || !bot) {
    throw new Error("Bot instance was not found.");
  }

  // Verify that the session belongs to this Bot.
  const { data: session, error: sessionError } = await supabase
    .from("jarvis_bot_session_state")
    .select("bot_id,session_id,status")
    .eq("bot_id", botId)
    .eq("session_id", sessionId)
    .maybeSingle();

  if (sessionError || !session) {
    throw new Error("Bot session was not found.");
  }

  // Pairing request must belong to the same Bot.
  const { data, error } = await supabase
    .from("jarvis_bot_pairing_requests")
    .select(
      "pairing_id,bot_id,status,requested_method,expires_at,phone_ciphertext,phone_iv,phone_auth_tag"
    )
    .eq("pairing_id", pairingId)
    .eq("bot_id", botId)
    .maybeSingle();

  if (error || !data) {
    throw new Error("Pairing request was not found.");
  }

  const pairing = data as PairingRequest;

  if (
    pairing.status !== "queued" &&
    pairing.status !== "starting"
  ) {
    throw new Error("Pairing request is no longer active.");
  }

  if (pairing.requested_method !== method) {
    throw new Error("Pairing method does not match the request.");
  }

  if (!pairing.expires_at) {
    throw new Error("Pairing expiry is unavailable.");
  }

  const expiresAt = new Date(pairing.expires_at).getTime();

  if (
    !Number.isFinite(expiresAt) ||
    expiresAt <= Date.now()
  ) {
    throw new Error("Pairing request has expired.");
  }

  let phone: string | null = null;

  if (method === "code") {
    if (
      !pairing.phone_ciphertext ||
      !pairing.phone_iv ||
      !pairing.phone_auth_tag
    ) {
      throw new Error("Encrypted phone number is unavailable.");
    }

    phone = decrypt({
      ciphertext: pairing.phone_ciphertext,
      iv: pairing.phone_iv,
      auth_tag: pairing.phone_auth_tag
    });

    if (!/^[1-9]\d{9,14}$/.test(phone)) {
      throw new Error("Stored phone number is invalid.");
    }
  }

  const { error: updateError } = await supabase
    .from("jarvis_bot_pairing_requests")
    .update({
      status: "starting",
      updated_at: new Date().toISOString()
    })
    .eq("pairing_id", pairingId)
    .eq("bot_id", botId);

  if (updateError) {
    throw new Error("Could not activate pairing request.");
  }

  await startSocket(
    botId,
    sessionId,
    pairingId,
    method,
    phone,
    expiresAt
  );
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
    throw new Error("Invalid bot or session identifier.");
  }

  if (preserveSession !== true) {
    throw new Error(
      "Session preservation must be explicitly enabled."
    );
  }

  const { data: session, error: sessionError } = await supabase
    .from("jarvis_bot_session_state")
    .select("bot_id,session_id")
    .eq("bot_id", botId)
    .eq("session_id", sessionId)
    .maybeSingle();

  if (sessionError || !session) {
    throw new Error("Bot session was not found.");
  }

  await disconnectSocket(botId, sessionId);

  const { data: pairing, error: pairingError } = await supabase
    .from("jarvis_bot_pairing_requests")
    .select("pairing_id,status")
    .eq("bot_id", botId)
    .in("status", ["queued", "starting", "qr", "code"])
    .order("created_at", { ascending: false })
    .limit(1)
    .maybeSingle();

  if (pairingError) {
    throw new Error("Could not read pairing state.");
  }

  if (pairing?.pairing_id) {
    const { error: updateError } = await supabase
      .from("jarvis_bot_pairing_requests")
      .update({
        status: "disconnected",
        qr_data: null,
        pairing_code: null,
        updated_at: new Date().toISOString()
      })
      .eq("bot_id", botId)
      .eq("pairing_id", pairing.pairing_id);

    if (updateError) {
      throw new Error("Could not update pairing state.");
    }
  }
}
