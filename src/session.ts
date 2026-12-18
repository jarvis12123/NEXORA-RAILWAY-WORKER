
import { supabase } from "./supabase.js";
import { disconnectSocket } from "./worker.js";

function validateIds(botId: string, sessionId: string): void {
  const uuidPattern =
    /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

  if (!uuidPattern.test(botId)) {
    throw new Error("Invalid bot ID.");
  }

  if (
    typeof sessionId !== "string" ||
    sessionId.length < 8 ||
    sessionId.length > 128 ||
    !/^[a-zA-Z0-9_-]+$/.test(sessionId)
  ) {
    throw new Error("Invalid session ID.");
  }
}

export async function forgetSavedSession(
  botId: string,
  sessionId: string
): Promise<void> {
  validateIds(botId, sessionId);

  const { data: session, error: lookupError } =
    await supabase
      .from("jarvis_bot_session_state")
      .select("bot_id,session_id,status")
      .eq("bot_id", botId)
      .eq("session_id", sessionId)
      .maybeSingle();

  if (lookupError || !session) {
    throw new Error("Bot session was not found.");
  }

  // Stop an active pairing socket, if one exists.
  await disconnectSocket(botId, sessionId);

  // Remove encrypted WhatsApp authentication records.
  const { error: authError } = await supabase
    .from("jarvis_bot_auth_state")
    .delete()
    .eq("bot_id", botId)
    .eq("session_id", sessionId);

  if (authError) {
    throw new Error(
      "Could not remove saved WhatsApp credentials."
    );
  }

  const now = new Date().toISOString();

  // Keep the session row so the Bot can pair again.
  const { error: sessionError } = await supabase
    .from("jarvis_bot_session_state")
    .update({
      status: "disconnected",
      account_jid: null,
      connected_at: null,
      last_saved_at: null,
      updated_at: now
    })
    .eq("bot_id", botId)
    .eq("session_id", sessionId);

  if (sessionError) {
    throw new Error(
      "Could not update the WhatsApp session status."
    );
  }

  // Clear any old QR / Pair Code information.
  const { error: pairingError } = await supabase
    .from("jarvis_bot_pairing_requests")
    .update({
      status: "logged_out",
      qr_data: null,
      pairing_code: null,
      account_jid: null,
      error_message: null,
      updated_at: now
    })
    .eq("bot_id", botId)
    .in("status", [
      "queued",
      "starting",
      "qr",
      "code",
      "connected"
    ]);

  if (pairingError) {
    throw new Error(
      "Could not clear the old pairing information."
    );
  }
}
