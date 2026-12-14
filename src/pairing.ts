
import { supabase } from "./supabase.js";
import { decrypt } from "./crypto.js";

import {
  startSocket,
  disconnectSocket
} from "./worker.js";

type PairMethod = "qr" | "code";

export async function startPairingRequest(
  pairingId: string,
  method: PairMethod
): Promise<void> {
  const { data, error } = await supabase
    .from("jarvis_pairing_state")
    .select(
      "pairing_id,status,requested_method,expires_at,phone_ciphertext,phone_iv,phone_auth_tag"
    )
    .eq("id", 1)
    .eq("pairing_id", pairingId)
    .maybeSingle();

  if (error || !data) {
    throw new Error("Pairing request was not found.");
  }

  if (
    data.status !== "starting" ||
    data.requested_method !== method
  ) {
    throw new Error("Pairing request is no longer active.");
  }

  if (!data.expires_at) {
    throw new Error("Pairing expiry is unavailable.");
  }

  const expiresAt = new Date(data.expires_at).getTime();

  if (
    !Number.isFinite(expiresAt) ||
    expiresAt <= Date.now()
  ) {
    throw new Error("Pairing request has expired.");
  }

  let phone: string | null = null;

  if (method === "code") {
    if (
      !data.phone_ciphertext ||
      !data.phone_iv ||
      !data.phone_auth_tag
    ) {
      throw new Error("Encrypted phone number is unavailable.");
    }

    phone = decrypt({
      ciphertext: data.phone_ciphertext,
      iv: data.phone_iv,
      auth_tag: data.phone_auth_tag
    });

    if (!/^[1-9]\d{9,14}$/.test(phone)) {
      throw new Error("Stored phone number is invalid.");
    }
  }

  await startSocket(
    pairingId,
    method,
    phone,
    expiresAt
  );
}

export async function disconnectPairing(
  preserveSession: boolean
): Promise<void> {
  if (preserveSession !== true) {
    throw new Error("Session preservation must be enabled.");
  }

  await disconnectSocket();

  const { data, error } = await supabase
    .from("jarvis_pairing_state")
    .select("pairing_id,status")
    .eq("id", 1)
    .maybeSingle();

  if (error) {
    throw new Error("Could not read pairing state.");
  }

  if (
    data?.pairing_id &&
    ["starting", "qr", "code", "connected"].includes(data.status)
  ) {
    const { error: updateError } = await supabase
      .from("jarvis_pairing_state")
      .update({
        status: "disconnected",
        qr_data: null,
        pairing_code: null,
        updated_at: new Date().toISOString()
      })
      .eq("id", 1)
      .eq("pairing_id", data.pairing_id);

    if (updateError) {
      throw new Error("Could not update pairing state.");
    }
  }
}
