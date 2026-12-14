
import {
  BufferJSON,
  initAuthCreds,
  proto,
  type AuthenticationState
} from "@whiskeysockets/baileys";

import { supabase } from "./supabase.js";
import { encrypt, decrypt } from "./crypto.js";

type AuthRow = {
  record_type: string;
  key_type: string;
  key_id: string;
  ciphertext: string;
  iv: string;
  auth_tag: string;
};

async function getSessionId(): Promise<string> {
  const { data, error } = await supabase
    .from("jarvis_session_state")
    .select("session_id")
    .eq("id", 1)
    .single();

  if (error) {
    throw new Error(`Could not load session ID: ${error.message}`);
  }

  if (!data?.session_id) {
    throw new Error(
      "Session ID has not been initialized. Initialize the fresh session before starting Baileys."
    );
  }

  return data.session_id;
}

function serialize(value: unknown): string {
  return JSON.stringify(value, BufferJSON.replacer);
}

function deserialize<T>(value: string): T {
  return JSON.parse(value, BufferJSON.reviver) as T;
}

async function readRecord(
  sessionId: string,
  recordType: "creds" | "key",
  keyType: string,
  keyId: string
): Promise<unknown | null> {
  const { data, error } = await supabase
    .from("jarvis_auth_state")
    .select("ciphertext,iv,auth_tag")
    .eq("session_id", sessionId)
    .eq("record_type", recordType)
    .eq("key_type", keyType)
    .eq("key_id", keyId)
    .maybeSingle();

  if (error) {
    throw new Error(`Auth record read failed: ${error.message}`);
  }

  if (!data) return null;

  const plaintext = decrypt({
    ciphertext: data.ciphertext,
    iv: data.iv,
    auth_tag: data.auth_tag
  });

  return deserialize(plaintext);
}

async function writeRecord(
  sessionId: string,
  recordType: "creds" | "key",
  keyType: string,
  keyId: string,
  value: unknown
): Promise<void> {
  const encrypted = encrypt(serialize(value));

  const { error } = await supabase
    .from("jarvis_auth_state")
    .upsert(
      {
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
        onConflict: "session_id,record_type,key_type,key_id"
      }
    );

  if (error) {
    throw new Error(`Auth record save failed: ${error.message}`);
  }
}

export async function createSupabaseAuthState(): Promise<{
  state: AuthenticationState;
  saveCreds: () => Promise<void>;
}> {
  const sessionId = await getSessionId();

  const savedCreds = await readRecord(
    sessionId,
    "creds",
    "creds",
    "main"
  );

  const creds = savedCreds
    ? deserialize<ReturnType<typeof initAuthCreds>>(
        serialize(savedCreds)
      )
    : initAuthCreds();

  const keys: AuthenticationState["keys"] = {
    get: async (type, ids) => {
      const result: Record<string, unknown> = {};

      if (ids.length === 0) {
        return result as Awaited<
          ReturnType<AuthenticationState["keys"]["get"]>
        >;
      }

      const { data, error } = await supabase
        .from("jarvis_auth_state")
        .select("key_id,ciphertext,iv,auth_tag")
        .eq("session_id", sessionId)
        .eq("record_type", "key")
        .eq("key_type", type)
        .in("key_id", ids);

      if (error) {
        throw new Error(`Signal key read failed: ${error.message}`);
      }

      for (const row of (data || []) as AuthRow[]) {
        const value = decrypt({
          ciphertext: row.ciphertext,
          iv: row.iv,
          auth_tag: row.auth_tag
        });

        let parsed = deserialize<unknown>(value);

        if (type === "app-state-sync-key" && parsed) {
          parsed = proto.Message.AppStateSyncKeyData.fromObject(
            parsed as Record<string, never>
          );
        }

        result[row.key_id] = parsed;
      }

      return result as Awaited<
        ReturnType<AuthenticationState["keys"]["get"]>
      >;
    },

    set: async (data) => {
      for (const [type, entries] of Object.entries(data)) {
        if (!entries) continue;

        for (const [keyId, value] of Object.entries(entries)) {
          if (value === null || value === undefined) {
            const { error } = await supabase
              .from("jarvis_auth_state")
              .delete()
              .eq("session_id", sessionId)
              .eq("record_type", "key")
              .eq("key_type", type)
              .eq("key_id", keyId);

            if (error) {
              throw new Error(
                `Signal key deletion failed: ${error.message}`
              );
            }

            continue;
          }

          await writeRecord(
            sessionId,
            "key",
            type,
            keyId,
            value
          );
        }
      }
    }
  };

  const state: AuthenticationState = {
    creds,
    keys
  };

  const saveCreds = async (): Promise<void> => {
    await writeRecord(
      sessionId,
      "creds",
      "creds",
      "main",
      state.creds
    );

    const { error } = await supabase
      .from("jarvis_session_state")
      .update({
        last_saved_at: new Date().toISOString(),
        updated_at: new Date().toISOString()
      })
      .eq("id", 1)
      .eq("session_id", sessionId);

    if (error) {
      throw new Error(`Session timestamp update failed: ${error.message}`);
    }
  };

  return {
    state,
    saveCreds
  };
}
