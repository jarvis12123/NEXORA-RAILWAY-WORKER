
import {
  createCipheriv,
  createDecipheriv,
  randomBytes
} from "node:crypto";

import { config } from "./config.js";

function getEncryptionKey(): Buffer {
  return Buffer.from(config.sessionSecret, "hex");
}

export interface EncryptedData {
  ciphertext: string;
  iv: string;
  auth_tag: string;
}

export function encrypt(value: string): EncryptedData {
  const iv = randomBytes(12);

  const cipher = createCipheriv(
    "aes-256-gcm",
    getEncryptionKey(),
    iv
  );

  const ciphertext = Buffer.concat([
    cipher.update(value, "utf8"),
    cipher.final()
  ]);

  return {
    ciphertext: ciphertext.toString("base64"),
    iv: iv.toString("base64"),
    auth_tag: cipher.getAuthTag().toString("base64")
  };
}

export function decrypt(data: EncryptedData): string {
  const iv = Buffer.from(data.iv, "base64");
  const authTag = Buffer.from(data.auth_tag, "base64");
  const ciphertext = Buffer.from(data.ciphertext, "base64");

  if (iv.length !== 12 || authTag.length !== 16) {
    throw new Error("Invalid encrypted data format.");
  }

  const decipher = createDecipheriv(
    "aes-256-gcm",
    getEncryptionKey(),
    iv
  );

  decipher.setAuthTag(authTag);

  return Buffer.concat([
    decipher.update(ciphertext),
    decipher.final()
  ]).toString("utf8");
}
