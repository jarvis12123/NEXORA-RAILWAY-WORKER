function required(name: string): string {
  const value = process.env[name]?.trim();

  if (!value) {
    throw new Error(`Missing environment variable: ${name}`);
  }

  return value;
}

export const config = {
  port: Number(process.env.PORT || 8080),

  workerApiToken: required("WORKER_API_TOKEN"),
  supabaseUrl: required("SUPABASE_URL"),
  supabaseServiceRoleKey: required("SUPABASE_SERVICE_ROLE_KEY"),
  sessionSecret: required("SESSION_SECRET"),

  workerInstanceId:
    process.env.WORKER_INSTANCE_ID?.trim() || "nexora-worker-01",

  movieCenterApiUrl:
    process.env.MOVIE_CENTER_API_URL?.trim() || "",

  awsEndpoint: required("AWS_ENDPOINT"),
  awsBucketName: required("AWS_BUCKET_NAME"),
  awsRegion: process.env.AWS_REGION?.trim() || "auto",
  awsAccessKeyId: required("AWS_ACCESS_KEY_ID"),
  awsSecretAccessKey: required("AWS_SECRET_ACCESS_KEY")
};

if (
  !Number.isInteger(config.port) ||
  config.port < 1 ||
  config.port > 65535
) {
  throw new Error("PORT must be a valid port number.");
}

if (!/^[a-fA-F0-9]{64}$/.test(config.sessionSecret)) {
  throw new Error(
    "SESSION_SECRET must contain exactly 64 hexadecimal characters."
  );
}

try {
  const endpoint = new URL(config.awsEndpoint);

  if (endpoint.protocol !== "https:") {
    throw new Error();
  }
} catch {
  throw new Error("AWS_ENDPOINT must be a valid HTTPS URL.");
}
