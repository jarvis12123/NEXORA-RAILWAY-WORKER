
import { randomUUID } from "node:crypto";
import { Readable, Transform } from "node:stream";
import type { ReadableStream as NodeReadableStream } from "node:stream/web";

import {
  DeleteObjectCommand,
  S3Client
} from "@aws-sdk/client-s3";
import { Upload } from "@aws-sdk/lib-storage";
import {
  GetObjectCommand
} from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";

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

type UploadedMovie = {
  key: string;
  signedUrl: string;
};

const POLL_INTERVAL_MS = 5_000;
const LEASE_RENEW_INTERVAL_MS = 60_000;
const MAX_FILE_BYTES = Math.floor(1.99 * 1024 * 1024 * 1024);
const DOWNLOAD_TIMEOUT_MS = 45 * 60 * 1000;
const RESOLVE_TIMEOUT_MS = 45_000;
const SIGNED_URL_TTL_SECONDS = 15 * 60;
const MULTIPART_PART_SIZE = 16 * 1024 * 1024;

const s3 = new S3Client({
  endpoint: config.awsEndpoint,
  region: config.awsRegion,
  forcePathStyle: false,
  credentials: {
    accessKeyId: config.awsAccessKeyId,
    secretAccessKey: config.awsSecretAccessKey
  }
});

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
  status: "sending" | "sent" | "failed",
  errorMessage: string | null = null
): Promise<boolean> {
  const { data, error } = await supabase.rpc(
    "update_jarvis_movie_delivery_task",
    {
      p_task_id: task.task_id,
      p_worker_id: config.workerInstanceId,
      p_status: status,
      p_error: errorMessage
    }
  );

  if (error) {
    console.error("Movie task RPC update failed.", {
      taskId: task.task_id,
      status,
      code: error.code
    });

    return false;
  }

  if (data !== true) {
    console.error("Movie task RPC did not update the task.", {
      taskId: task.task_id,
      status
    });

    return false;
  }

  return true;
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
      console.error("Movie queue claim failed.", {
        code: error.code
      });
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

async function deleteBucketObject(key: string): Promise<void> {
  try {
    await s3.send(
      new DeleteObjectCommand({
        Bucket: config.awsBucketName,
        Key: key
      })
    );
  } catch {
    console.error("Temporary movie cleanup failed.");
  }
}

/**
 * Downloads the provider file as a stream and uploads it
 * to the private Railway Bucket using multipart upload.
 *
 * The file is not accumulated into a Node.js Buffer.
 */
async function uploadMovieToBucket(
  url: string,
  taskId: string
): Promise<UploadedMovie> {
  if (!validDirectUrl(url)) {
    throw new Error("Untrusted movie download URL.");
  }

  const response = await fetch(url, {
    cache: "no-store",
    redirect: "error",
    signal: AbortSignal.timeout(DOWNLOAD_TIMEOUT_MS)
  });

  if (!response.ok || !response.body) {
    throw new Error("Movie download failed.");
  }

  const contentType = (
    response.headers.get("content-type") || ""
  )
    .split(";")[0]
    ?.trim()
    .toLowerCase() ?? "";

  if (
    contentType &&
    contentType !== "video/mp4" &&
    contentType !== "application/octet-stream" &&
    contentType !== "binary/octet-stream"
  ) {
    await response.body.cancel().catch(() => undefined);
    throw new Error("Unsupported movie file type.");
  }

  const rawLength = response.headers.get("content-length");
  const contentLength = rawLength ? Number(rawLength) : 0;

  if (
    rawLength &&
    (!Number.isSafeInteger(contentLength) ||
      contentLength <= 0 ||
      contentLength > MAX_FILE_BYTES)
  ) {
    await response.body.cancel().catch(() => undefined);
    throw new Error("Movie file exceeds the 1.99 GiB limit.");
  }

  const key = `movie-temp/${taskId}/${randomUUID()}.mp4`;

  let totalBytes = 0;
  let uploaded = false;

  const sizeGuard = new Transform({
    transform(chunk: Buffer, _encoding, callback) {
      totalBytes += chunk.length;

      if (totalBytes > MAX_FILE_BYTES) {
        callback(
          new Error("Movie file exceeds the 1.99 GiB limit.")
        );
        return;
      }

      callback(null, chunk);
    }
  });

  const source = Readable.fromWeb(
    response.body as unknown as NodeReadableStream<Uint8Array>
  );

  source.on("error", (error) => {
    sizeGuard.destroy(error);
  });

  source.pipe(sizeGuard);

  try {
    const upload = new Upload({
      client: s3,
      params: {
        Bucket: config.awsBucketName,
        Key: key,
        Body: sizeGuard,
        ContentType: "video/mp4",
        CacheControl: "private, no-store",
        ...(contentLength > 0
          ? { ContentLength: contentLength }
          : {})
      },
      queueSize: 2,
      partSize: MULTIPART_PART_SIZE,
      leavePartsOnError: false
    });

    await upload.done();

    uploaded = true;

    if (totalBytes <= 0) {
      throw new Error("Downloaded movie file is empty.");
    }

    const command = new GetObjectCommand({
      Bucket: config.awsBucketName,
      Key: key,
      ResponseContentType: "video/mp4",
      ResponseContentDisposition: "attachment"
    });

    const signedUrl = await getSignedUrl(s3, command, {
      expiresIn: SIGNED_URL_TTL_SECONDS
    });

    return {
      key,
      signedUrl
    };
  } catch (error) {
    source.destroy();
    sizeGuard.destroy();

    if (uploaded) {
      await deleteBucketObject(key);
    }

    throw error;
  }
}

async function failTask(
  task: DeliveryTask,
  stage: string,
  deliveryStarted: boolean
): Promise<void> {
  const message = deliveryStarted
    ? `Delivery interrupted during ${stage}. Some files may already have been sent. Automatic retry disabled to avoid duplicates.`
    : `Delivery failed during ${stage}.`;

  const updated = await updateTask(
    task,
    "failed",
    message
  );

  if (!updated) {
    console.error("Could not mark movie task as failed.", {
      taskId: task.task_id,
      stage
    });
  }

  console.error("Movie delivery failed.", {
    taskId: task.task_id,
    stage,
    deliveryStarted
  });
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

    leaseTimer = setInterval(() => {
      void updateTask(task, "sending").catch(() => {
        console.error("Movie task lease renewal failed.", {
          taskId: task.task_id
        });
      });
    }, LEASE_RENEW_INTERVAL_MS);

    leaseTimer.unref();

    stage = "quality resolution";

    const files = await resolveFiles(task.task_id);

    for (const file of files) {
      if (!isWhatsAppReady()) {
        throw new Error("WhatsApp connection is unavailable.");
      }

      if (!(await updateTask(task, "sending"))) {
        throw new Error("Task lease is no longer valid.");
      }

      stage = `download ${file.quality}`;

      const uploaded = await uploadMovieToBucket(
        file.directUrl,
        task.task_id
      );

      try {
        if (!isWhatsAppReady()) {
          throw new Error("WhatsApp connection is unavailable.");
        }

        stage = `WhatsApp delivery ${file.quality}`;

        deliveryStarted = true;

        await sendMovieDocument(
          task.recipient_jid,
          uploaded.signedUrl,
          safeFileName(file.fileName, file.quality),
          file.quality
        );
      } finally {
        await deleteBucketObject(uploaded.key);
      }
    }

    stage = "completion";

    if (!(await updateTask(task, "sent"))) {
      throw new Error("Could not confirm task completion.");
    }

    console.log("Movie delivery completed.", {
      taskId: task.task_id
    });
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
