import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { Readable, Transform } from "node:stream";
import type { ReadableStream as NodeReadableStream } from "node:stream/web";

import {
  DeleteObjectCommand,
  GetObjectCommand,
  S3Client
} from "@aws-sdk/client-s3";
import { Upload } from "@aws-sdk/lib-storage";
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
  bytes: number;
};

type ProbeResult = {
  duration: number;
};

const POLL_INTERVAL_MS = 5_000;
const LEASE_RENEW_INTERVAL_MS = 60_000;

const GB = 1_000_000_000;

const SINGLE_FILE_LIMIT = 1_990_000_000;
const TWO_PART_LIMIT = 3_000_000_000;
const MAX_SOURCE_BYTES = 4_000_000_000;

const TARGET_PART_BYTES = 1_750_000_000;
const MAX_PART_BYTES = 1_800_000_000;

const DOWNLOAD_TIMEOUT_MS = 45 * 60 * 1000;
const PROCESS_TIMEOUT_MS = 45 * 60 * 1000;
const RESOLVE_TIMEOUT_MS = 45_000;

const SIGNED_URL_TTL_SECONDS = 60 * 60;
const MULTIPART_PART_SIZE = 16 * 1024 * 1024;

const MAX_RECURSIVE_SPLITS = 8;

class SegmentTooLargeError extends Error {
  constructor() {
    super("FFmpeg segment exceeded the maximum size.");
    this.name = "SegmentTooLargeError";
  }
}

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

async function signedObjectUrl(key: string): Promise<string> {
  return getSignedUrl(
    s3,
    new GetObjectCommand({
      Bucket: config.awsBucketName,
      Key: key,
      ResponseContentType: "video/mp4",
      ResponseContentDisposition: "attachment"
    }),
    {
      expiresIn: SIGNED_URL_TTL_SECONDS
    }
  );
}

/**
 * Uploads a stream to the private Railway Bucket.
 * The stream is size-limited and never accumulated in memory.
 */
async function uploadStream(
  stream: Readable,
  key: string,
  maximumBytes: number,
  contentLength?: number
): Promise<number> {
  let totalBytes = 0;
  let limitExceeded = false;

  const guard = new Transform({
    transform(chunk: Buffer, _encoding, callback) {
      totalBytes += chunk.length;

      if (totalBytes > maximumBytes) {
        limitExceeded = true;
        callback(new Error("STREAM_SIZE_LIMIT"));
        return;
      }

      callback(null, chunk);
    }
  });

  stream.on("error", (error) => {
    guard.destroy(error);
  });

  stream.pipe(guard);

  const upload = new Upload({
    client: s3,
    params: {
      Bucket: config.awsBucketName,
      Key: key,
      Body: guard,
      ContentType: "video/mp4",
      CacheControl: "private, no-store",
      ...(contentLength && contentLength > 0
        ? { ContentLength: contentLength }
        : {})
    },
    queueSize: 2,
    partSize: MULTIPART_PART_SIZE,
    leavePartsOnError: false
  });

  try {
    await upload.done();

    if (totalBytes <= 0) {
      throw new Error("Empty uploaded file.");
    }

    return totalBytes;
  } catch (error) {
    stream.destroy();
    guard.destroy();

    await upload.abort().catch(() => undefined);

    if (limitExceeded) {
      throw new SegmentTooLargeError();
    }

    throw error;
  }
}

/**
 * Downloads a provider file directly into Railway Bucket.
 */
async function uploadOriginalMovie(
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
  const contentLength = rawLength ? Number(rawLength) : undefined;

  if (
    contentLength !== undefined &&
    (
      !Number.isSafeInteger(contentLength) ||
      contentLength <= 0 ||
      contentLength > MAX_SOURCE_BYTES
    )
  ) {
    await response.body.cancel().catch(() => undefined);
    throw new Error("Movie file exceeds the 4 GB limit.");
  }

  const key = `movie-temp/${taskId}/source-${randomUUID()}.mp4`;

  const source = Readable.fromWeb(
    response.body as unknown as NodeReadableStream<Uint8Array>
  );

  try {
    const bytes = await uploadStream(
      source,
      key,
      MAX_SOURCE_BYTES,
      contentLength
    );

    return {
      key,
      bytes,
      signedUrl: await signedObjectUrl(key)
    };
  } catch (error) {
    await deleteBucketObject(key);
    throw error;
  }
}

/**
 * Runs ffprobe against a private signed URL.
 */
async function probeMovie(url: string): Promise<ProbeResult> {
  const child = spawn(
    "ffprobe",
    [
      "-v", "error",
      "-show_entries", "format=duration:stream=codec_type",
      "-of", "json",
      url
    ],
    {
      stdio: ["ignore", "pipe", "pipe"]
    }
  );

  let stdout = "";
  let stderr = "";

  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");

  child.stdout.on("data", (chunk: string) => {
    stdout += chunk;

    if (stdout.length > 128_000) {
      child.kill("SIGKILL");
    }
  });

  child.stderr.on("data", (chunk: string) => {
    stderr = (stderr + chunk).slice(-8_000);
  });

  const exitCode = await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error("FFprobe timed out."));
    }, 120_000);

    timer.unref();

    child.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });

    child.once("close", (code) => {
      clearTimeout(timer);
      resolve(code ?? 1);
    });
  });

  if (exitCode !== 0) {
    void stderr;
    throw new Error("Could not inspect movie file.");
  }

  let parsed: unknown;

  try {
    parsed = JSON.parse(stdout);
  } catch {
    throw new Error("Invalid FFprobe output.");
  }

  if (!isRecord(parsed) || !isRecord(parsed.format)) {
    throw new Error("Movie metadata is unavailable.");
  }

  const duration = Number(parsed.format.duration);

  const streams = Array.isArray(parsed.streams)
    ? parsed.streams
    : [];

  const hasVideo = streams.some(
    (stream) =>
      isRecord(stream) &&
      stream.codec_type === "video"
  );

  if (
    !hasVideo ||
    !Number.isFinite(duration) ||
    duration <= 0
  ) {
    throw new Error("Invalid movie video or duration.");
  }

  return { duration };
}

/**
 * Runs FFmpeg and streams the MP4 output straight into S3.
 * No large local temporary file is created.
 */
async function renderSegment(
  sourceUrl: string,
  taskId: string,
  startSeconds: number,
  durationSeconds: number
): Promise<UploadedMovie> {
  const key = `movie-temp/${taskId}/part-${randomUUID()}.mp4`;

  const child = spawn(
    "ffmpeg",
    [
      "-hide_banner",
      "-loglevel", "error",
      "-nostdin",

      "-ss", startSeconds.toFixed(3),
      "-i", sourceUrl,
      "-t", durationSeconds.toFixed(3),

      "-map", "0:v:0",
      "-map", "0:a?",

      "-c", "copy",
      "-avoid_negative_ts", "make_zero",

      "-movflags",
      "+frag_keyframe+empty_moov+default_base_moof",

      "-f", "mp4",
      "pipe:1"
    ],
    {
      stdio: ["ignore", "pipe", "pipe"]
    }
  );

  let stderr = "";
  let totalBytes = 0;
  let limitExceeded = false;

  child.stderr.setEncoding("utf8");

  child.stderr.on("data", (chunk: string) => {
    stderr = (stderr + chunk).slice(-8_000);
  });

  const guard = new Transform({
    transform(chunk: Buffer, _encoding, callback) {
      totalBytes += chunk.length;

      if (totalBytes > MAX_PART_BYTES) {
        limitExceeded = true;
        callback(new Error("SEGMENT_TOO_LARGE"));
        return;
      }

      callback(null, chunk);
    }
  });

  child.stdout.pipe(guard);

  const upload = new Upload({
    client: s3,
    params: {
      Bucket: config.awsBucketName,
      Key: key,
      Body: guard,
      ContentType: "video/mp4",
      CacheControl: "private, no-store"
    },
    queueSize: 2,
    partSize: MULTIPART_PART_SIZE,
    leavePartsOnError: false
  });

  const exitPromise = new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error("FFmpeg processing timed out."));
    }, PROCESS_TIMEOUT_MS);

    timer.unref();

    child.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });

    child.once("close", (code) => {
      clearTimeout(timer);
      resolve(code ?? 1);
    });
  });

  try {
    const [, exitCode] = await Promise.all([
      upload.done(),
      exitPromise
    ]);

    if (exitCode !== 0 || totalBytes <= 0) {
      throw new Error("FFmpeg processing failed.");
    }

    return {
      key,
      bytes: totalBytes,
      signedUrl: await signedObjectUrl(key)
    };
  } catch (error) {
    child.kill("SIGKILL");
    child.stdout.destroy();
    guard.destroy();

    await upload.abort().catch(() => undefined);
    await deleteBucketObject(key);

    if (limitExceeded) {
      throw new SegmentTooLargeError();
    }

    void stderr;
    throw error;
  }
}

/**
 * If a segment exceeds 1.8 GB, divide its time range again.
 * The maximum recursion depth prevents unlimited processing.
 */
async function renderSegmentSafely(
  sourceUrl: string,
  taskId: string,
  startSeconds: number,
  durationSeconds: number,
  depth = 0
): Promise<UploadedMovie[]> {
  try {
    const segment = await renderSegment(
      sourceUrl,
      taskId,
      startSeconds,
      durationSeconds
    );

    return [segment];
  } catch (error) {
    if (
      !(error instanceof SegmentTooLargeError) ||
      depth >= MAX_RECURSIVE_SPLITS ||
      durationSeconds < 10
    ) {
      throw error;
    }

    const firstDuration = durationSeconds / 2;
    const secondDuration = durationSeconds - firstDuration;

    const first = await renderSegmentSafely(
      sourceUrl,
      taskId,
      startSeconds,
      firstDuration,
      depth + 1
    );

    const second = await renderSegmentSafely(
      sourceUrl,
      taskId,
      startSeconds + firstDuration,
      secondDuration,
      depth + 1
    );

    return [...first, ...second];
  }
}

function getInitialPartCount(bytes: number): number {
  if (bytes <= SINGLE_FILE_LIMIT) {
    return 1;
  }

  if (bytes <= TWO_PART_LIMIT) {
    return 2;
  }

  return Math.max(
    2,
    Math.ceil(bytes / TARGET_PART_BYTES)
  );
}

async function sendUploadedMovie(
  task: DeliveryTask,
  uploaded: UploadedMovie,
  fileName: string,
  quality: string
): Promise<void> {
  if (!isWhatsAppReady()) {
    throw new Error("WhatsApp connection is unavailable.");
  }

  await sendMovieDocument(
    task.recipient_jid,
    uploaded.signedUrl,
    fileName,
    quality
  );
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

async function processSingleFile(
  task: DeliveryTask,
  file: ResolvedFile,
  source: UploadedMovie
): Promise<void> {
  let deliveryStarted = false;

  try {
    if (source.bytes > SINGLE_FILE_LIMIT) {
      throw new Error("Single document exceeds the allowed size.");
    }

    deliveryStarted = true;

    await sendUploadedMovie(
      task,
      source,
      safeFileName(file.fileName, file.quality),
      file.quality
    );
  } finally {
    if (deliveryStarted) {
      await deleteBucketObject(source.key);
    }
  }
}

async function processSplitFile(
  task: DeliveryTask,
  file: ResolvedFile,
  source: UploadedMovie
): Promise<void> {
  const probe = await probeMovie(source.signedUrl);

  const initialPartCount = getInitialPartCount(source.bytes);

  const durationPerPart =
    probe.duration / initialPartCount;

  const parts: UploadedMovie[] = [];

  try {
    for (let index = 0; index < initialPartCount; index++) {
      const start = index * durationPerPart;

      const duration =
        index === initialPartCount - 1
          ? probe.duration - start
          : durationPerPart;

      const rendered = await renderSegmentSafely(
        source.signedUrl,
        task.task_id,
        start,
        duration
      );

      parts.push(...rendered);
    }

    if (parts.length === 0) {
      throw new Error("FFmpeg did not create any movie parts.");
    }

    for (let index = 0; index < parts.length; index++) {
      const part = parts[index];

      if (!part) {
        throw new Error("Movie part is missing.");
      }

      if (part.bytes > MAX_PART_BYTES) {
        throw new Error("Movie part exceeds the 1.8 GB limit.");
      }

      if (!(await updateTask(task, "sending"))) {
        throw new Error("Task lease is no longer valid.");
      }

      const partNumber = index + 1;
      const totalParts = parts.length;

      const partName =
        safeFileName(file.fileName, file.quality)
          .replace(/\.mp4$/i, "") +
        `-Part-${partNumber}-of-${totalParts}.mp4`;

      await sendUploadedMovie(
        task,
        part,
        partName,
        `${file.quality} • Part ${partNumber}/${totalParts}`
      );

      await deleteBucketObject(part.key);
    }
  } finally {
    for (const part of parts) {
      await deleteBucketObject(part.key);
    }
  }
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

      const source = await uploadOriginalMovie(
        file.directUrl,
        task.task_id
      );

      try {
        if (source.bytes > MAX_SOURCE_BYTES) {
          throw new Error("Movie exceeds the 4 GB limit.");
        }

        if (source.bytes <= SINGLE_FILE_LIMIT) {
          stage = `WhatsApp delivery ${file.quality}`;

          deliveryStarted = true;

          await processSingleFile(
            task,
            file,
            source
          );
        } else {
          stage = `FFmpeg processing ${file.quality}`;

          const probe = await probeMovie(source.signedUrl);

          void probe;

          stage = `WhatsApp split delivery ${file.quality}`;

          deliveryStarted = true;

          await processSplitFile(
            task,
            file,
            source
          );
        }
      } finally {
        await deleteBucketObject(source.key);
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
