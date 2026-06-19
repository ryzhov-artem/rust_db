const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { execFile, spawn } = require("node:child_process");

const {
  BatchGetItemCommand,
  BatchWriteItemCommand,
  CreateTableCommand,
  DeleteTableCommand,
  DescribeTableCommand,
  DynamoDBClient,
  GetItemCommand,
  ListTablesCommand,
  PutItemCommand,
  QueryCommand,
  ScanCommand,
  TransactGetItemsCommand,
  TransactWriteItemsCommand,
  UpdateItemCommand,
} = require("@aws-sdk/client-dynamodb");

const REGION = process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || "us-east-1";
const DYNAMO_DIR = path.resolve(__dirname, "../../..");
const DEFAULT_REPORT_DIR = path.join(DYNAMO_DIR, "documents/reports/benchmarks");
const BENCHMARK_WARNING =
  "Benchmark numbers are local-environment measurements for the selected cases only. They are not a general DynamoDB compatibility or production-performance claim.";

const OPERATION_ORDER = [
  "PutItem",
  "GetItem",
  "UpdateItem",
  "Query",
  "Scan",
  "BatchWriteItem",
  "BatchGetItem",
  "TransactWriteItems",
  "TransactGetItems",
  "GsiQuery",
  "LsiQuery",
];

async function main() {
  const options = parseArgs(process.argv.slice(2));
  if (options.list) {
    printList();
    return;
  }

  const targets = buildTargets(options.targets);
  const report = {
    generatedAt: new Date().toISOString(),
    warning: BENCHMARK_WARNING,
    environment: collectEnvironment(targets),
    options: {
      targets: options.targets,
      operations: options.operations,
      warmup: options.warmup,
      iterations: options.iterations,
      concurrency: options.concurrency,
      batchSize: options.batchSize,
      reportDir: options.reportDir,
    },
    startup: [],
    operations: [],
  };

  if (options.startupOnly || options.includeStartup) {
    report.startup = await runStartupBenchmarks(targets, options);
    printStartupResults(report.startup);
  }

  if (!options.startupOnly) {
    report.operations = await runOperationBenchmarks(targets, options);
    printOperationResults(report.operations);
  }

  const writtenReports = writeReports(report, options);
  printWrittenReports(writtenReports);

  const failed =
    report.startup.some((result) => result.status === "FAIL") ||
    report.operations.some((result) => result.status === "FAIL");
  if (failed) {
    process.exitCode = 1;
  }
}

function parseArgs(argv) {
  const options = {
    targets: process.env.BENCH_TARGETS || "rustdb",
    operations: process.env.BENCH_OPERATIONS || OPERATION_ORDER.join(","),
    warmup: integerEnv("BENCH_WARMUP", 50),
    iterations: integerEnv("BENCH_ITERATIONS", 500),
    concurrency: integerEnv("BENCH_CONCURRENCY", 1),
    batchSize: integerEnv("BENCH_BATCH_SIZE", 5),
    reportDir: process.env.BENCH_REPORT_DIR || DEFAULT_REPORT_DIR,
    jsonReportPath: process.env.BENCH_JSON_REPORT || process.env.BENCH_REPORT || "",
    mdReportPath: process.env.BENCH_MD_REPORT || "",
    startupOnly: process.env.BENCH_STARTUP === "1",
    includeStartup: process.env.BENCH_INCLUDE_STARTUP === "1",
    startupTimeoutMs: integerEnv("BENCH_STARTUP_TIMEOUT_MS", 30_000),
    list: false,
  };

  for (const arg of argv) {
    if (arg === "--list") {
      options.list = true;
    } else if (arg === "--startup") {
      options.startupOnly = true;
    } else if (arg === "--include-startup") {
      options.includeStartup = true;
    } else if (arg.startsWith("--target=")) {
      options.targets = arg.slice("--target=".length);
    } else if (arg.startsWith("--targets=")) {
      options.targets = arg.slice("--targets=".length);
    } else if (arg.startsWith("--operation=")) {
      options.operations = arg.slice("--operation=".length);
    } else if (arg.startsWith("--operations=")) {
      options.operations = arg.slice("--operations=".length);
    } else if (arg.startsWith("--warmup=")) {
      options.warmup = parsePositiveInt(arg.slice("--warmup=".length), "warmup");
    } else if (arg.startsWith("--iterations=")) {
      options.iterations = parsePositiveInt(arg.slice("--iterations=".length), "iterations");
    } else if (arg.startsWith("--concurrency=")) {
      options.concurrency = parsePositiveInt(arg.slice("--concurrency=".length), "concurrency");
    } else if (arg.startsWith("--batch-size=")) {
      options.batchSize = parsePositiveInt(arg.slice("--batch-size=".length), "batch-size");
    } else if (arg.startsWith("--report=")) {
      options.jsonReportPath = arg.slice("--report=".length);
    } else if (arg.startsWith("--json-report=")) {
      options.jsonReportPath = arg.slice("--json-report=".length);
    } else if (arg.startsWith("--md-report=")) {
      options.mdReportPath = arg.slice("--md-report=".length);
    } else if (arg.startsWith("--report-dir=")) {
      options.reportDir = arg.slice("--report-dir=".length);
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }

  return {
    ...options,
    targets: splitList(options.targets),
    operations: splitList(options.operations),
  };
}

function integerEnv(name, fallback) {
  const value = process.env[name];
  return value === undefined ? fallback : parsePositiveInt(value, name);
}

function parsePositiveInt(value, name) {
  const parsed = Number.parseInt(value, 10);
  if (!Number.isFinite(parsed) || parsed < 1) {
    throw new Error(`${name} must be a positive integer`);
  }
  return parsed;
}

function splitList(value) {
  return value
    .split(",")
    .map((part) => part.trim())
    .filter(Boolean);
}

function buildTargets(targetIds) {
  return targetIds.map((id) => {
    switch (id) {
      case "rustdb":
        return {
          id,
          endpoint: process.env.RUSTDB_ENDPOINT || "http://127.0.0.1:8002",
          port: Number.parseInt(process.env.RUSTDB_PORT || "8002", 10),
          runScript: path.join(DYNAMO_DIR, "test/bin/run-rustdb.sh"),
          binaryCandidates: [
            path.join(DYNAMO_DIR, "rustdb/target/release/rustdb-server"),
            path.join(DYNAMO_DIR, "rustdb/target/debug/rustdb-server"),
            path.join(DYNAMO_DIR, "target/release/rustdb-server"),
            path.join(DYNAMO_DIR, "target/debug/rustdb-server"),
          ],
        };
      case "dynoxide":
        return {
          id,
          endpoint: process.env.DYNOXIDE_ENDPOINT || "http://127.0.0.1:8001",
          port: Number.parseInt(process.env.DYNOXIDE_PORT || "8001", 10),
          runScript: path.join(DYNAMO_DIR, "test/bin/run-dynoxide.sh"),
          binaryCandidates: [path.join(DYNAMO_DIR, "test/dynoxide-bin/dynoxide")],
        };
      case "ddb-local":
        return {
          id,
          endpoint: process.env.DDB_LOCAL_ENDPOINT || "http://127.0.0.1:8000",
          port: Number.parseInt(process.env.DDB_LOCAL_PORT || "8000", 10),
          runScript: path.join(DYNAMO_DIR, "test/bin/run-dynamodb-local.sh"),
          binaryCandidates: [path.join(DYNAMO_DIR, "test/dynamodb-local/DynamoDBLocal.jar")],
        };
      default:
        throw new Error(`Unknown target id: ${id}`);
    }
  });
}

function clientFor(target) {
  return new DynamoDBClient({
    endpoint: target.endpoint,
    region: REGION,
    credentials: {
      accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
      secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
    },
    maxAttempts: 1,
  });
}

function collectEnvironment(targets) {
  return {
    node: process.version,
    platform: process.platform,
    arch: process.arch,
    osRelease: os.release(),
    cpuCount: os.cpus().length,
    region: REGION,
    cwd: DYNAMO_DIR,
    targets: targets.map((target) => ({
      id: target.id,
      endpoint: target.endpoint,
      runScript: target.runScript,
      binary: targetBinaryMetadata(target),
    })),
  };
}

function targetBinaryMetadata(target) {
  const binaryPath = resolveFirstExisting(target.binaryCandidates ?? []);
  return {
    path: binaryPath,
    sizeBytes: binaryPath ? fileSizeBytes(binaryPath) : null,
  };
}

async function runOperationBenchmarks(targets, options) {
  const results = [];
  const selectedOperations = options.operations.map((name) => {
    const operation = OPERATIONS[name];
    if (!operation) {
      throw new Error(`Unknown benchmark operation: ${name}`);
    }
    return operation;
  });

  for (const target of targets) {
    const client = clientFor(target);
    let context;
    try {
      context = await setupTarget(client, target, options);
      for (const operation of selectedOperations) {
        try {
          const result = await benchmarkOperation(operation, context, options);
          results.push({ target: target.id, endpoint: target.endpoint, ...result });
        } catch (error) {
          results.push({
            target: target.id,
            endpoint: target.endpoint,
            operation: operation.name,
            status: "FAIL",
            iterations: options.iterations,
            errors: 1,
            detail: summarizeError(error),
          });
        }
      }
    } catch (error) {
      for (const operation of selectedOperations) {
        results.push({
          target: target.id,
          endpoint: target.endpoint,
          operation: operation.name,
          status: "FAIL",
          iterations: options.iterations,
          errors: 1,
          detail: `setup failed: ${summarizeError(error)}`,
        });
      }
    } finally {
      if (context) {
        await cleanupTarget(context);
      }
    }
  }

  return results;
}

async function setupTarget(client, target, options) {
  const runId = `${Date.now()}_${Math.random().toString(16).slice(2, 8)}`;
  const mainTable = `BenchMain_${sanitizeName(target.id)}_${runId}`;
  const indexTable = `BenchIndex_${sanitizeName(target.id)}_${runId}`;
  const seedCount = Math.min(Math.max(options.iterations, 50), 500);
  const queryCount = Math.min(Math.max(options.iterations, 50), 200);

  await createMainTable(client, mainTable);
  await seedMainTable(client, mainTable, seedCount, queryCount);

  let indexReady = false;
  let indexSetupError = null;
  try {
    await createIndexTable(client, indexTable);
    await seedIndexTable(client, indexTable, seedCount);
    indexReady = true;
  } catch (error) {
    indexSetupError = error;
  }

  return {
    client,
    target,
    runId,
    mainTable,
    indexTable,
    seedCount,
    queryCount,
    indexReady,
    indexSetupError,
    cleanupTables: [mainTable, indexTable],
    options,
  };
}

async function createMainTable(client, tableName) {
  await client.send(
    new CreateTableCommand({
      TableName: tableName,
      BillingMode: "PAY_PER_REQUEST",
      KeySchema: [
        { AttributeName: "pk", KeyType: "HASH" },
        { AttributeName: "sk", KeyType: "RANGE" },
      ],
      AttributeDefinitions: [
        { AttributeName: "pk", AttributeType: "S" },
        { AttributeName: "sk", AttributeType: "S" },
      ],
    }),
  );
  await waitForTableActive(client, tableName);
}

async function createIndexTable(client, tableName) {
  await client.send(
    new CreateTableCommand({
      TableName: tableName,
      BillingMode: "PAY_PER_REQUEST",
      KeySchema: [
        { AttributeName: "pk", KeyType: "HASH" },
        { AttributeName: "sk", KeyType: "RANGE" },
      ],
      AttributeDefinitions: [
        { AttributeName: "pk", AttributeType: "S" },
        { AttributeName: "sk", AttributeType: "S" },
        { AttributeName: "email", AttributeType: "S" },
        { AttributeName: "created", AttributeType: "N" },
        { AttributeName: "status", AttributeType: "S" },
      ],
      GlobalSecondaryIndexes: [
        {
          IndexName: "GsiEmailCreated",
          KeySchema: [
            { AttributeName: "email", KeyType: "HASH" },
            { AttributeName: "created", KeyType: "RANGE" },
          ],
          Projection: {
            ProjectionType: "INCLUDE",
            NonKeyAttributes: ["name"],
          },
        },
      ],
      LocalSecondaryIndexes: [
        {
          IndexName: "LsiStatus",
          KeySchema: [
            { AttributeName: "pk", KeyType: "HASH" },
            { AttributeName: "status", KeyType: "RANGE" },
          ],
          Projection: { ProjectionType: "ALL" },
        },
      ],
    }),
  );
  await waitForTableActive(client, tableName);
}

async function seedMainTable(client, tableName, seedCount, queryCount) {
  for (let index = 0; index < seedCount; index += 1) {
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: mainItem(`seed#${index}`, "profile", index),
      }),
    );
  }
  for (let index = 0; index < queryCount; index += 1) {
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: mainItem("query#1", `item#${pad(index)}`, index),
      }),
    );
  }
}

async function seedIndexTable(client, tableName, seedCount) {
  for (let index = 0; index < seedCount; index += 1) {
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: `user#${index}` },
          sk: { S: "profile" },
          email: { S: "bench@example.com" },
          created: { N: String(index) },
          status: { S: "active" },
          name: { S: `User ${index}` },
          hidden: { S: "not-projected" },
        },
      }),
    );
  }
}

function mainItem(pk, sk, index) {
  return {
    pk: { S: pk },
    sk: { S: sk },
    name: { S: `User ${index}` },
    visits: { N: String(index) },
    active: { BOOL: index % 2 === 0 },
  };
}

async function cleanupTarget(context) {
  for (const tableName of context.cleanupTables) {
    await context.client.send(new DeleteTableCommand({ TableName: tableName })).catch((error) => {
      if (error.name !== "ResourceNotFoundException") {
        throw error;
      }
    });
  }
}

async function benchmarkOperation(operation, context, options) {
  await runLoad(operation, context, options.warmup, options.concurrency, false);
  const started = nowNs();
  const latencies = await runLoad(operation, context, options.iterations, options.concurrency, true);
  const elapsedMs = nsToMs(nowNs() - started);
  const stats = summarizeLatencies(latencies, elapsedMs);
  return {
    operation: operation.name,
    status: "PASS",
    iterations: options.iterations,
    errors: 0,
    ...stats,
  };
}

async function runLoad(operation, context, iterations, concurrency, collect) {
  const latencies = [];
  let next = 0;

  async function worker() {
    for (;;) {
      const index = next;
      next += 1;
      if (index >= iterations) {
        return;
      }
      const started = nowNs();
      await operation.run(context, index);
      if (collect) {
        latencies.push(nsToMs(nowNs() - started));
      }
    }
  }

  await Promise.all(
    Array.from({ length: Math.min(concurrency, iterations) }, () => worker()),
  );
  return latencies;
}

const OPERATIONS = {
  PutItem: {
    name: "PutItem",
    run: async (context, index) => {
      await context.client.send(
        new PutItemCommand({
          TableName: context.mainTable,
          Item: mainItem(`put#${context.runId}#${index}`, "profile", index),
        }),
      );
    },
  },
  GetItem: {
    name: "GetItem",
    run: async (context, index) => {
      await context.client.send(
        new GetItemCommand({
          TableName: context.mainTable,
          Key: mainKey(`seed#${index % context.seedCount}`, "profile"),
        }),
      );
    },
  },
  UpdateItem: {
    name: "UpdateItem",
    run: async (context, index) => {
      await context.client.send(
        new UpdateItemCommand({
          TableName: context.mainTable,
          Key: mainKey(`seed#${index % context.seedCount}`, "profile"),
          UpdateExpression: "SET visits = :visits",
          ExpressionAttributeValues: {
            ":visits": { N: String(index) },
          },
        }),
      );
    },
  },
  Query: {
    name: "Query",
    run: async (context) => {
      await context.client.send(
        new QueryCommand({
          TableName: context.mainTable,
          KeyConditionExpression: "pk = :pk",
          ExpressionAttributeValues: {
            ":pk": { S: "query#1" },
          },
          Limit: 25,
        }),
      );
    },
  },
  Scan: {
    name: "Scan",
    run: async (context) => {
      await context.client.send(
        new ScanCommand({
          TableName: context.mainTable,
          Limit: 25,
        }),
      );
    },
  },
  BatchWriteItem: {
    name: "BatchWriteItem",
    run: async (context, index) => {
      const requestItems = [];
      for (let offset = 0; offset < context.options.batchSize; offset += 1) {
        requestItems.push({
          PutRequest: {
            Item: mainItem(`batchput#${context.runId}#${index}#${offset}`, "profile", index),
          },
        });
      }
      await context.client.send(
        new BatchWriteItemCommand({
          RequestItems: {
            [context.mainTable]: requestItems,
          },
        }),
      );
    },
  },
  BatchGetItem: {
    name: "BatchGetItem",
    run: async (context, index) => {
      const keys = [];
      for (let offset = 0; offset < context.options.batchSize; offset += 1) {
        keys.push(mainKey(`seed#${(index + offset) % context.seedCount}`, "profile"));
      }
      await context.client.send(
        new BatchGetItemCommand({
          RequestItems: {
            [context.mainTable]: {
              Keys: keys,
              ProjectionExpression: "pk, sk, visits",
            },
          },
        }),
      );
    },
  },
  TransactWriteItems: {
    name: "TransactWriteItems",
    run: async (context, index) => {
      await context.client.send(
        new TransactWriteItemsCommand({
          TransactItems: [
            {
              Put: {
                TableName: context.mainTable,
                Item: mainItem(`txnput#${context.runId}#${index}`, "profile", index),
              },
            },
            {
              Update: {
                TableName: context.mainTable,
                Key: mainKey(`seed#${index % context.seedCount}`, "profile"),
                UpdateExpression: "SET visits = :visits",
                ExpressionAttributeValues: {
                  ":visits": { N: String(index) },
                },
              },
            },
          ],
        }),
      );
    },
  },
  TransactGetItems: {
    name: "TransactGetItems",
    run: async (context, index) => {
      await context.client.send(
        new TransactGetItemsCommand({
          TransactItems: [
            {
              Get: {
                TableName: context.mainTable,
                Key: mainKey(`seed#${index % context.seedCount}`, "profile"),
                ProjectionExpression: "pk, visits",
              },
            },
            {
              Get: {
                TableName: context.mainTable,
                Key: mainKey(`seed#${(index + 1) % context.seedCount}`, "profile"),
              },
            },
          ],
        }),
      );
    },
  },
  GsiQuery: {
    name: "GsiQuery",
    run: async (context) => {
      ensureIndexReady(context);
      await context.client.send(
        new QueryCommand({
          TableName: context.indexTable,
          IndexName: "GsiEmailCreated",
          KeyConditionExpression: "email = :email",
          ExpressionAttributeValues: {
            ":email": { S: "bench@example.com" },
          },
          Limit: 25,
        }),
      );
    },
  },
  LsiQuery: {
    name: "LsiQuery",
    run: async (context) => {
      ensureIndexReady(context);
      await context.client.send(
        new QueryCommand({
          TableName: context.indexTable,
          IndexName: "LsiStatus",
          KeyConditionExpression: "pk = :pk AND #status = :status",
          ExpressionAttributeNames: {
            "#status": "status",
          },
          ExpressionAttributeValues: {
            ":pk": { S: "user#0" },
            ":status": { S: "active" },
          },
          Limit: 25,
        }),
      );
    },
  },
};

function ensureIndexReady(context) {
  if (!context.indexReady) {
    throw new Error(`index setup failed: ${summarizeError(context.indexSetupError)}`);
  }
}

function mainKey(pk, sk) {
  return {
    pk: { S: pk },
    sk: { S: sk },
  };
}

function summarizeLatencies(latencies, elapsedMs) {
  const sorted = [...latencies].sort((a, b) => a - b);
  const iterations = sorted.length;
  const totalLatency = sorted.reduce((sum, value) => sum + value, 0);
  return {
    elapsedMs,
    opsPerSec: iterations / (elapsedMs / 1000),
    minMs: sorted[0],
    meanMs: totalLatency / iterations,
    p50Ms: percentile(sorted, 50),
    p95Ms: percentile(sorted, 95),
    p99Ms: percentile(sorted, 99),
    maxMs: sorted[iterations - 1],
  };
}

function percentile(sorted, percentileValue) {
  if (sorted.length === 0) {
    return Number.NaN;
  }
  const index = Math.ceil((percentileValue / 100) * sorted.length) - 1;
  return sorted[Math.min(Math.max(index, 0), sorted.length - 1)];
}

async function runStartupBenchmarks(targets, options) {
  const results = [];
  for (const target of targets) {
    try {
      if (await endpointReady(target, 250)) {
        throw new Error(`endpoint already responds before startup benchmark: ${target.endpoint}`);
      }
      const result = await measureStartup(target, options);
      results.push(result);
    } catch (error) {
      results.push({
        target: target.id,
        endpoint: target.endpoint,
        status: "FAIL",
        startupMs: null,
        detail: summarizeError(error),
      });
    }
  }
  return results;
}

async function measureStartup(target, options) {
  const started = nowNs();
  const child = spawn(target.runScript, {
    cwd: DYNAMO_DIR,
    env: {
      ...process.env,
      HOST: "127.0.0.1",
      PORT: String(target.port),
    },
    detached: true,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (chunk) => {
    output = keepTail(output + chunk.toString("utf8"));
  });
  child.stderr.on("data", (chunk) => {
    output = keepTail(output + chunk.toString("utf8"));
  });

  try {
    await waitForEndpoint(target, options.startupTimeoutMs, child);
    const startupMs = nsToMs(nowNs() - started);
    const idleRssBytes = await rssBytesForPid(child.pid);
    const binary = targetBinaryMetadata(target);
    return {
      target: target.id,
      endpoint: target.endpoint,
      status: "PASS",
      startupMs,
      idleRssBytes,
      binarySizeBytes: binary.sizeBytes,
      binaryPath: binary.path,
      detail: "first ListTables succeeded",
    };
  } finally {
    await stopChild(child);
  }
}

async function endpointReady(target, timeoutMs) {
  try {
    await waitForEndpoint(target, timeoutMs);
    return true;
  } catch {
    return false;
  }
}

async function waitForEndpoint(target, timeoutMs, child) {
  const client = clientFor(target);
  const deadline = Date.now() + timeoutMs;
  let lastError = null;

  while (Date.now() < deadline) {
    if (child?.exitCode !== null) {
      throw new Error(`server process exited before readiness`);
    }
    try {
      await client.send(new ListTablesCommand({}));
      return;
    } catch (error) {
      lastError = error;
      await delay(100);
    }
  }

  throw new Error(`timed out waiting for ${target.endpoint}: ${summarizeError(lastError)}`);
}

async function stopChild(child) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  try {
    process.kill(-child.pid, "SIGTERM");
  } catch {
    try {
      child.kill("SIGTERM");
    } catch {
      return;
    }
  }
  await Promise.race([
    onceExit(child),
    delay(2_000).then(() => {
      try {
        process.kill(-child.pid, "SIGKILL");
      } catch {
        child.kill("SIGKILL");
      }
    }),
  ]);
}

function onceExit(child) {
  return new Promise((resolve) => {
    child.once("exit", resolve);
  });
}

function keepTail(value) {
  return value.length > 4_000 ? value.slice(value.length - 4_000) : value;
}

function resolveFirstExisting(candidates) {
  return candidates.find((candidate) => fs.existsSync(candidate)) ?? null;
}

function fileSizeBytes(filePath) {
  try {
    return fs.statSync(filePath).size;
  } catch {
    return null;
  }
}

function rssBytesForPid(pid) {
  return new Promise((resolve) => {
    execFile("ps", ["-o", "rss=", "-p", String(pid)], { timeout: 1_000 }, (error, stdout) => {
      if (error) {
        resolve(null);
        return;
      }
      const rssKb = Number.parseInt(stdout.trim().split(/\s+/)[0] ?? "", 10);
      resolve(Number.isFinite(rssKb) ? rssKb * 1024 : null);
    });
  });
}

async function waitForTableActive(client, tableName) {
  for (let attempt = 0; attempt < 40; attempt += 1) {
    const described = await client.send(new DescribeTableCommand({ TableName: tableName }));
    if (described.Table.TableStatus === "ACTIVE") {
      return;
    }
    await delay(250);
  }
  throw new Error(`table did not become ACTIVE: ${tableName}`);
}

function printOperationResults(results) {
  console.log("| Target | Operation | Iterations | Errors | Ops/sec | p50 | p95 | p99 | Mean | Detail |");
  console.log("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |");
  for (const result of results) {
    console.log(
      `| ${result.target} | ${result.operation} | ${result.iterations ?? ""} | ${
        result.errors ?? ""
      } | ${formatNumber(result.opsPerSec)} | ${formatMs(result.p50Ms)} | ${formatMs(
        result.p95Ms,
      )} | ${formatMs(result.p99Ms)} | ${formatMs(result.meanMs)} | ${escapeCell(
        result.detail ?? result.status,
      )} |`,
    );
  }
}

function printStartupResults(results) {
  console.log("| Target | Endpoint | Status | Startup | Idle RSS | Binary | Detail |");
  console.log("| --- | --- | --- | ---: | ---: | ---: | --- |");
  for (const result of results) {
    console.log(
      `| ${result.target} | ${result.endpoint} | ${result.status} | ${formatMs(
        result.startupMs,
      )} | ${formatBytes(result.idleRssBytes)} | ${formatBytes(
        result.binarySizeBytes,
      )} | ${escapeCell(result.detail)} |`,
    );
  }
}

function printList() {
  console.log("Targets:");
  for (const target of ["rustdb", "dynoxide", "ddb-local"]) {
    console.log(`  ${target}`);
  }
  console.log("\nOperations:");
  for (const operation of OPERATION_ORDER) {
    console.log(`  ${operation}`);
  }
}

function writeReports(report, options) {
  let jsonReportPath = options.jsonReportPath;
  let mdReportPath = options.mdReportPath;
  if (!jsonReportPath && !mdReportPath) {
    const base = path.join(options.reportDir, `benchmark-${timestampForFile(report.generatedAt)}`);
    jsonReportPath = `${base}.json`;
    mdReportPath = `${base}.md`;
  }

  const written = [];
  if (jsonReportPath) {
    fs.mkdirSync(path.dirname(jsonReportPath), { recursive: true });
    fs.writeFileSync(jsonReportPath, `${JSON.stringify(report, null, 2)}\n`);
    written.push(jsonReportPath);
  }
  if (mdReportPath) {
    fs.mkdirSync(path.dirname(mdReportPath), { recursive: true });
    fs.writeFileSync(mdReportPath, renderMarkdownReport(report));
    written.push(mdReportPath);
  }
  return written;
}

function renderMarkdownReport(report) {
  const lines = [
    "# RustDB Benchmark Report",
    "",
    `Generated: ${report.generatedAt}`,
    "",
    `> ${report.warning}`,
    "",
    "## Environment",
    "",
    "| Field | Value |",
    "| --- | --- |",
    `| Node | ${escapeCell(report.environment.node)} |`,
    `| Platform | ${escapeCell(`${report.environment.platform}/${report.environment.arch}`)} |`,
    `| OS release | ${escapeCell(report.environment.osRelease)} |`,
    `| CPU count | ${report.environment.cpuCount} |`,
    `| Region | ${escapeCell(report.environment.region)} |`,
    `| Working directory | ${escapeCell(report.environment.cwd)} |`,
    "",
    "## Targets",
    "",
    "| Target | Endpoint | Binary | Size | Run script |",
    "| --- | --- | --- | ---: | --- |",
  ];

  for (const target of report.environment.targets) {
    lines.push(
      `| ${target.id} | ${target.endpoint} | ${escapeCell(target.binary.path ?? "")} | ${formatBytes(
        target.binary.sizeBytes,
      )} | ${escapeCell(target.runScript)} |`,
    );
  }

  if (report.startup.length > 0) {
    lines.push(
      "",
      "## Startup",
      "",
      "| Target | Endpoint | Status | Startup | Idle RSS | Binary | Detail |",
      "| --- | --- | --- | ---: | ---: | ---: | --- |",
    );
    for (const result of report.startup) {
      lines.push(
        `| ${result.target} | ${result.endpoint} | ${result.status} | ${formatMs(
          result.startupMs,
        )} | ${formatBytes(result.idleRssBytes)} | ${formatBytes(
          result.binarySizeBytes,
        )} | ${escapeCell(result.detail)} |`,
      );
    }
  }

  if (report.operations.length > 0) {
    lines.push(
      "",
      "## Operations",
      "",
      "| Target | Operation | Iterations | Errors | Ops/sec | p50 | p95 | p99 | Mean | Detail |",
      "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    );
    for (const result of report.operations) {
      lines.push(
        `| ${result.target} | ${result.operation} | ${result.iterations ?? ""} | ${
          result.errors ?? ""
        } | ${formatNumber(result.opsPerSec)} | ${formatMs(result.p50Ms)} | ${formatMs(
          result.p95Ms,
        )} | ${formatMs(result.p99Ms)} | ${formatMs(result.meanMs)} | ${escapeCell(
          result.detail ?? result.status,
        )} |`,
      );
    }
  }

  return `${lines.join("\n")}\n`;
}

function printWrittenReports(paths) {
  if (paths.length === 0) {
    return;
  }
  console.log("\nReports:");
  for (const reportPath of paths) {
    console.log(`  ${reportPath}`);
  }
}

function timestampForFile(value) {
  return value.replace(/[:.]/g, "-");
}

function sanitizeName(value) {
  return value.replace(/[^A-Za-z0-9]/g, "");
}

function pad(value) {
  return String(value).padStart(6, "0");
}

function nowNs() {
  return process.hrtime.bigint();
}

function nsToMs(value) {
  return Number(value) / 1_000_000;
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function summarizeError(error) {
  if (!error) {
    return "unknown error";
  }
  const parts = [error.name || "Error"];
  if (error.message) {
    parts.push(error.message.replace(/\s+/g, " ").slice(0, 260));
  }
  return parts.join(": ");
}

function formatNumber(value) {
  return Number.isFinite(value) ? value.toFixed(1) : "";
}

function formatMs(value) {
  return Number.isFinite(value) ? `${value.toFixed(3)}ms` : "";
}

function formatBytes(value) {
  if (!Number.isFinite(value) || value <= 0) {
    return "";
  }
  const units = ["B", "KiB", "MiB", "GiB"];
  let scaled = value;
  let unit = 0;
  while (scaled >= 1024 && unit < units.length - 1) {
    scaled /= 1024;
    unit += 1;
  }
  return `${scaled.toFixed(unit === 0 ? 0 : 1)} ${units[unit]}`;
}

function escapeCell(value) {
  return String(value ?? "").replaceAll("|", "\\|").replaceAll("\n", " ");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
