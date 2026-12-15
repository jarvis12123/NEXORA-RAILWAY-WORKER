
import { config } from "./config.js";
import { supabase } from "./supabase.js";
import {
  isWhatsAppReady,
  sendMovieDocument
} from "./worker.js";

type DeliveryTask = {
  task_id: string;
  recipient_jid: string;
  attempt_count: number;
  max_attempts: number;
};

type ResolvedFile = {
  quality: string;
  fileName: string;
  directUrl: string;
};

type JsonRecord = Record<string, unknown>;

const POLL_INTERVAL_MS = 5_000;
const MAX_FILE_BYTES = 60 * 1024 * 1024;
const DOWNLOAD_TIMEOUT_MS = 120_000;
const RESOLVE_TIMEOUT_MS = 45_000;

let pollTimer: ReturnType<typeof setInterval> | null = null;
let pollInProgress = false;

function isRecord(value: unknown): value is JsonRecord {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value)
  );
}

function validJid(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^\d{8,15}@s\.whatsapp\.net$/.test(value)
  );
}

function validDirectUrl(value: string): boolean {
  try {
    const url = new URL(value);
    const host = url.hostname.toLowerCase();

    return (
      url.protocol === "https:" &&
      !url.username &&
      !url.password &&
      !url.port &&
      (
        host.endsWith(".r2.cloudflarestorage.com") ||
        host.endsWith(".r2.dev")
      )
    );
  } catch {
    return false;
  }
}

async function updateTask(
  task: DeliveryTask,
  status: "sending" | "sent"
): Promise<boolean> {
  const { data, error } = await supabase.rpc(
    "update_jarvis_movie_delivery_task",
    {
      p_task_id: task.task_id,
      p_worker_id: config.workerInstanceId,
      p_status: status,
      p_error: null
    }
  );

  if (error) {
    console.error("Movie task status update failed.");
    return false;
  }

  return data === true;
}

async function claimTask(): Promise<DeliveryTask | null> {
  const { data, error } = await supabase.rpc(
    "claim_next_jarvis_movie_delivery_task",
    {
      p_worker_id: config.workerInstanceId
    }
  );

  if (error || !data) {
    if (error) {
      console.error("Movie queue claim failed.");
    }

    return null;
  }

  const row = Array.isArray(data) ? data[0] : data;

  if (
    !isRecord(row) ||
    typeof row.task_id !== "string" ||
    typeof row.recipient_jid !== "string"
  ) {
    return null;
  }

  return {
    task_id: row.task_id,
    recipient_jid: row.recipient_jid,
    attempt_count:
      typeof row.attempt_count === "number"
        ? row.attempt_count
        : 1,
    max_attempts:
      typeof row.max_attempts === "number"
        ? row.max_attempts
        : 3
  };
}

async function resolveFiles(
  taskId: string
): Promise<ResolvedFile[]> {
  const baseUrl = config.movieCenterApiUrl.replace(/\/+$/, "");

  if (!baseUrl) {
    throw new Error("Movie Center API URL is missing.");
  }

  const response = await fetch(
    `${baseUrl}/api/worker/tasks/${encodeURIComponent(taskId)}/resolve`,
    {
      method: "POST",
      headers: {
        Authorization: `Bearer ${config.workerApiToken}`,
        "x-worker-instance-id": config.workerInstanceId
      },
      cache: "no-store",
      redirect: "error",
      signal: AbortSignal.timeout(RESOLVE_TIMEOUT_MS)
    }
  );

  const payload: unknown = await response
    .json()
    .catch(() => null);

  if (
    !response.ok ||
    !isRecord(payload) ||
    payload.success !== true
  ) {
    throw new Error("Movie quality resolution failed.");
  }

  if (
    !Array.isArray(payload.files) ||
    payload.files.length === 0 ||
    payload.files.length > 20
  ) {
    throw new Error("Invalid movie file list.");
  }

  const files: ResolvedFile[] = [];

  for (const item of payload.files) {
    if (!isRecord(item)) {
      throw new Error("Invalid movie file.");
    }

    const quality =
      typeof item.quality === "string"
        ? item.quality.trim()
        : "";

    const fileName =
      typeof item.fileName === "string"
        ? item.fileName.trim()
        : "";

    const directUrl =
      typeof item.directUrl === "string"
        ? item.directUrl.trim()
        : "";

    if (
      !quality ||
      quality.length > 100 ||
      !validDirectUrl(directUrl)
    ) {
      throw new Error("Invalid movie download information.");
    }

    files.push({
      quality,
      fileName,
      directUrl
    });
  }

  return files;
}

async function downloadMovie(url: string): Promise<Buffer> {
  if (!validDirectUrl(url)) {
    throw new Error("Untrusted download URL.");
  }

  const response = await fetch(url, {
    cache: "no-store",
    redirect: "error",
    signal: AbortSignal.timeout(DOWNLOAD_TIMEOUT_MS)
  });

  // Read the response body once and explicitly validate it.
  const responseBody = response.body;

  if (!response.ok || !responseBody) {
    throw new Error("Movie download failed.");
  }

  const contentLength = Number(
    response.headers.get("content-length") || 0
  );

  if (
    Number.isFinite(contentLength) &&
    contentLength > MAX_FILE_BYTES
  ) {
    throw new Error("Movie file exceeds the 60 MB limit.");
  }

  const contentType = (
    response.headers.get("content-type") || ""
  )
    .split(";")[0]
    .trim()
    .toLowerCase();

  if (
    contentType &&
    contentType !== "video/mp4" &&
    contentType !== "application/octet-stream" &&
    contentType !== "binary/octet-stream"
  ) {
    throw new Error("Unsupported file type.");
  }

  // TypeScript-safe response body handling.
  const reader = responseBody.getReader();

  const chunks: Uint8Array[] = [];
  let total = 0;

  try {
    while (true) {
      const result = await reader.read();

      if (result.done) {
        break;
      }

      const value = result.value;

      if (!value) {
        continue;
      }

      total += value.byteLength;

      if (total > MAX_FILE_BYTES) {
        await reader.cancel();
        throw new Error("Movie file exceeds the 60 MB limit.");
      }

      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }

  if (total === 0) {
    throw new Error("Downloaded file is empty.");
  }

  return Buffer.concat(chunks, total);
}

function safeFileName(
  value: string,
  quality: string
): string {
  let name = value
    .replace(/[\\/]/g, "_")
    .replace(/[^\p{L}\p{N}._ -]/gu, "")
    .trim()
    .slice(0, 140);

  if (!name) {
    name = `Movie-${quality}`;
  }

  if (!name.toLowerCase().endsWith(".mp4")) {
    name += ".mp4";
  }

  return name;
}

async function failTask(
  task: DeliveryTask,
  stage: string,
  deliveryStarted: boolean
): Promise<void> {
  const message = deliveryStarted
    ? `Delivery interrupted during ${stage}. Some files may already have been sent. Automatic retry disabled to avoid duplicates.`
    : `Delivery failed during ${stage}.`;

  const retryDelay = Math.min(
    5 * 60_000,
    30_000 * Math.max(1, task.attempt_count)
  );

  const now = new Date().toISOString();

  const { error } = await supabase
    .from("jarvis_movie_delivery_tasks")
    .update({
      status: "failed",
      error_message: message,
      completed_at: now,
      lease_expires_at: null,
      updated_at: now,
      attempt_count: deliveryStarted
        ? task.max_attempts
        : task.attempt_count,
      next_retry_at: deliveryStarted
        ? null
        : new Date(Date.now() + retryDelay).toISOString()
    })
    .eq("task_id", task.task_id)
    .eq("worker_instance_id", config.workerInstanceId)
    .in("status", ["processing", "sending"]);

  if (error) {
    console.error("Could not update failed task status.");
  }

  console.error(
    "Movie delivery failed.",
    JSON.stringify({
      taskId: task.task_id,
      stage,
      deliveryStarted
    })
  );
}

async function processTask(
  task: DeliveryTask
): Promise<void> {
  let stage = "validation";
  let deliveryStarted = false;

  let leaseTimer: ReturnType<typeof setInterval> | null = null;

  try {
    if (!validJid(task.recipient_jid)) {
      throw new Error("Invalid recipient.");
    }

    if (!isWhatsAppReady()) {
      throw new Error("WhatsApp is not connected.");
    }

    if (!(await updateTask(task, "sending"))) {
      throw new Error("Could not update task status.");
    }

    // Renew the task lease while processing.
    leaseTimer = setInterval(() => {
      void updateTask(task, "sending").catch(() => {
        console.error("Movie task lease renewal failed.");
      });
    }, 60_000);

    leaseTimer.unref();

    stage = "quality resolution";

    const files = await resolveFiles(task.task_id);

    for (const file of files) {
      if (!isWhatsAppReady()) {
        throw new Error("WhatsApp connection is unavailable.");
      }

      // Confirm task ownership before each file.
      if (!(await updateTask(task, "sending"))) {
        throw new Error("Task lease is no longer valid.");
      }

      stage = `download ${file.quality}`;

      const buffer = await downloadMovie(file.directUrl);

      stage = `WhatsApp delivery ${file.quality}`;

      deliveryStarted = true;

      try {
        await sendMovieDocument(
          task.recipient_jid,
          buffer,
          safeFileName(file.fileName, file.quality),
          file.quality
        );
      } finally {
        buffer.fill(0);
      }
    }

    stage = "completion";

    if (!(await updateTask(task, "sent"))) {
      throw new Error("Could not confirm task completion.");
    }

    console.log(
      "Movie delivery completed.",
      task.task_id
    );
  } catch {
    await failTask(
      task,
      stage,
      deliveryStarted
    );
  } finally {
    if (leaseTimer) {
      clearInterval(leaseTimer);
    }
  }
}

async function pollQueue(): Promise<void> {
  if (
    pollInProgress ||
    !isWhatsAppReady()
  ) {
    return;
  }

  pollInProgress = true;

  try {
    const task = await claimTask();

    if (task) {
      await processTask(task);
    }
  } catch {
    console.error("Movie queue polling failed.");
  } finally {
    pollInProgress = false;
  }
}

export function startMovieDeliveryProcessor(): void {
  if (
    pollTimer ||
    !config.movieCenterApiUrl
  ) {
    return;
  }

  console.log("Movie delivery processor started.");

  void pollQueue();

  pollTimer = setInterval(() => {
    void pollQueue();
  }, POLL_INTERVAL_MS);

  pollTimer.unref();
}

export function stopMovieDeliveryProcessor(): void {
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
}
