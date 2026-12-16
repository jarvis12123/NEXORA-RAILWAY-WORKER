import {
  BufferJSON,
  initAuthCreds,
  proto,
  type AuthenticationState,
  type SignalDataTypeMap
} from "@whiskeysockets/baileys";

import { supabase } from "./supabase.js";
import { encrypt, decrypt } from "./crypto.js";

type EncryptedRecord = {
  ciphertext: string;
  iv: string;
  auth_tag: string;
};

function serialize(value: unknown): string {
  return JSON.stringify(value, BufferJSON.replacer);
}

function deserialize<T>(value: string): T {
  return JSON.parse(value, BufferJSON.reviver) as T;
}

function validateIds(botId: string, sessionId: string): void {
  const uuidPattern =
    /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

  if (!uuidPattern.test(botId)) {
    throw new Error("Invalid bot ID.");
  }

  if (
    typeof sessionId !== "string" ||
    sessionId.length < 8 ||
    sessionId.length > 128
  ) {
    throw new Error("Invalid session ID.");
  }
}

async function readRecord(
  botId: string,
  sessionId: string,
  recordType: "creds" | "key",
  keyType: string,
  keyId: string
): Promise<unknown | null> {
  const { data, error } = await supabase
    .from("jarvis_bot_auth_state")
    .select("ciphertext,iv,auth_tag")
    .eq("bot_id", botId)
    .eq("session_id", sessionId)
    .eq("record_type", recordType)
    .eq("key_type", keyType)
    .eq("key_id", keyId)
    .maybeSingle();

  if (error) {
    throw new Error("Authentication record read failed.");
  }

  if (!data) {
    return null;
  }

  const encrypted: EncryptedRecord = {
    ciphertext: data.ciphertext,
    iv: data.iv,
    auth_tag: data.auth_tag
  };

  return deserialize(decrypt(encrypted));
}

async function writeRecord(
  botId: string,
  sessionId: string,
  recordType: "creds" | "key",
  keyType: string,
  keyId: string,
  value: unknown
): Promise<void> {
  const encrypted = encrypt(serialize(value));

  const { error } = await supabase
    .from("jarvis_bot_auth_state")
    .upsert(
      {
        bot_id: botId,
        session_id: sessionId,
        record_type: recordType,
        key_type: keyType,
        key_id: keyId,
        ciphertext: encrypted.ciphertext,
        iv: encrypted.iv,
        auth_tag: encrypted.auth_tag,
        updated_at: new Date().toISOString()
      },
      {
        onConflict:
          "bot_id,session_id,record_type,key_type,key_id"
      }
    );

  if (error) {
    throw new Error("Authentication record save failed.");
  }
}

export async function createSupabaseAuthState(
  botId: string,
  sessionId: string
): Promise<{
  state: AuthenticationState;
  saveCreds: () => Promise<void>;
}> {
  validateIds(botId, sessionId);

  // Confirm that this session belongs to the requested bot.
  const { data: session, error: sessionError } =
    await supabase
      .from("jarvis_bot_session_state")
      .select("bot_id,session_id")
      .eq("bot_id", botId)
      .eq("session_id", sessionId)
      .maybeSingle();

  if (sessionError || !session) {
    throw new Error(
      "The requested bot session was not found."
    );
  }

  const savedCreds = await readRecord(
    botId,
    sessionId,
    "creds",
    "creds",
    "main"
  );

  const creds = savedCreds
    ? savedCreds as AuthenticationState["creds"]
    : initAuthCreds();

  const keys: AuthenticationState["keys"] = {
    get: async <T extends keyof SignalDataTypeMap>(
      type: T,
      ids: string[]
    ) => {
      const result: {
        [id: string]: SignalDataTypeMap[T]
      } = {};

      if (ids.length === 0) {
        return result;
      }

      const { data, error } = await supabase
        .from("jarvis_bot_auth_state")
        .select("key_id,ciphertext,iv,auth_tag")
        .eq("bot_id", botId)
        .eq("session_id", sessionId)
        .eq("record_type", "key")
        .eq("key_type", String(type))
        .in("key_id", ids);

      if (error) {
        throw new Error("Signal key read failed.");
      }

      for (const row of data ?? []) {
        let value = deserialize<unknown>(
          decrypt({
            ciphertext: row.ciphertext,
            iv: row.iv,
            auth_tag: row.auth_tag
          })
        );

        if (
          type === "app-state-sync-key" &&
          value
        ) {
          value =
            proto.Message.AppStateSyncKeyData.fromObject(
              value as Record<string, never>
            );
        }

        result[row.key_id] =
          value as SignalDataTypeMap[T];
      }

      return result;
    },

    set: async (data) => {
      for (const [type, entries] of Object.entries(data)) {
        if (!entries) {
          continue;
        }

        for (const [keyId, value] of Object.entries(entries)) {
          if (value === null || value === undefined) {
            const { error } = await supabase
              .from("jarvis_bot_auth_state")
              .delete()
              .eq("bot_id", botId)
              .eq("session_id", sessionId)
              .eq("record_type", "key")
              .eq("key_type", type)
              .eq("key_id", keyId);

            if (error) {
              throw new Error("Signal key deletion failed.");
            }

            continue;
          }

          await writeRecord(
            botId,
            sessionId,
            "key",
            type,
            keyId,
            value
          );
        }
      }
    },

    listIds: async function* <
      T extends keyof SignalDataTypeMap
    >(type: T): AsyncGenerator<string> {
      const { data, error } = await supabase
        .from("jarvis_bot_auth_state")
        .select("key_id")
        .eq("bot_id", botId)
        .eq("session_id", sessionId)
        .eq("record_type", "key")
        .eq("key_type", String(type));

      if (error) {
        throw new Error("Signal key listing failed.");
      }

      for (const row of data ?? []) {
        yield row.key_id;
      }
    }
  };

  const state: AuthenticationState = {
    creds,
    keys
  };

  const saveCreds = async (): Promise<void> => {
    await writeRecord(
      botId,
      sessionId,
      "creds",
      "creds",
      "main",
      state.creds
    );

    const now = new Date().toISOString();

    const { error } = await supabase
      .from("jarvis_bot_session_state")
      .update({
        last_saved_at: now,
        updated_at: now
      })
      .eq("bot_id", botId)
      .eq("session_id", sessionId);

    if (error) {
      throw new Error("Session timestamp update failed.");
    }
  };

  return {
    state,
    saveCreds
  };
}
