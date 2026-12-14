
import {
  BufferJSON,
  initAuthCreds,
  proto,
  type AuthenticationState,
  type SignalDataTypeMap
} from "@whiskeysockets/baileys";

import { randomUUID } from "node:crypto";
import { supabase } from "./supabase.js";
import { encrypt, decrypt } from "./crypto.js";

function serialize(value: unknown): string {
  return JSON.stringify(value, BufferJSON.replacer);
}

function deserialize<T>(value: string): T {
  return JSON.parse(value, BufferJSON.reviver) as T;
}

export async function ensureSessionId(): Promise<string> {
  const { data, error } = await supabase
    .from("jarvis_session_state")
    .select("session_id")
    .eq("id", 1)
    .maybeSingle();

  if (error) throw new Error("Could not read session state.");

  if (data?.session_id) return data.session_id;

  const sessionId = randomUUID();

  const { error: saveError } = await supabase
    .from("jarvis_session_state")
    .upsert(
      {
        id: 1,
        session_id: sessionId,
        status: "idle",
        encryption_version: 1,
        updated_at: new Date().toISOString()
      },
      { onConflict: "id" }
    );

  if (saveError) {
    const { data: retry } = await supabase
      .from("jarvis_session_state")
      .select("session_id")
      .eq("id", 1)
      .maybeSingle();

    if (retry?.session_id) return retry.session_id;

    throw new Error("Could not initialize the new session.");
  }

  return sessionId;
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

  if (error) throw new Error("Auth record read failed.");
  if (!data) return null;

  return deserialize(
    decrypt({
      ciphertext: data.ciphertext,
      iv: data.iv,
      auth_tag: data.auth_tag
    })
  );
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

  if (error) throw new Error("Auth record save failed.");
}

export async function createSupabaseAuthState(): Promise<{
  state: AuthenticationState;
  saveCreds: () => Promise<void>;
}> {
  const sessionId = await ensureSessionId();

  const savedCreds = await readRecord(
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

      if (ids.length === 0) return result;

      const { data, error } = await supabase
        .from("jarvis_auth_state")
        .select("key_id,ciphertext,iv,auth_tag")
        .eq("session_id", sessionId)
        .eq("record_type", "key")
        .eq("key_type", String(type))
        .in("key_id", ids);

      if (error) throw new Error("Signal key read failed.");

      for (const row of data ?? []) {
        let value = deserialize<unknown>(
          decrypt({
            ciphertext: row.ciphertext,
            iv: row.iv,
            auth_tag: row.auth_tag
          })
        );

        if (type === "app-state-sync-key" && value) {
          value = proto.Message.AppStateSyncKeyData.fromObject(
            value as Record<string, never>
          );
        }

        result[row.key_id] = value as SignalDataTypeMap[T];
      }

      return result;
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
              throw new Error("Signal key deletion failed.");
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
    },

    listIds: async function* <T extends keyof SignalDataTypeMap>(
      type: T
    ): AsyncGenerator<string> {
      const { data, error } = await supabase
        .from("jarvis_auth_state")
        .select("key_id")
        .eq("session_id", sessionId)
        .eq("record_type", "key")
        .eq("key_type", String(type));

      if (error) throw new Error("Signal key listing failed.");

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
      sessionId,
      "creds",
      "creds",
      "main",
      state.creds
    );

    const now = new Date().toISOString();

    const { error } = await supabase
      .from("jarvis_session_state")
      .update({
        last_saved_at: now,
        updated_at: now
      })
      .eq("id", 1)
      .eq("session_id", sessionId);

    if (error) throw new Error("Session timestamp update failed.");
  };

  return { state, saveCreds };
}
