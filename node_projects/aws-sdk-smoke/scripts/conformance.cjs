const assert = require("node:assert/strict");
const fs = require("node:fs");
const http = require("node:http");
const https = require("node:https");
const path = require("node:path");

const {
  BatchGetItemCommand,
  BatchWriteItemCommand,
  CreateTableCommand,
  DeleteTableCommand,
  DescribeTableCommand,
  DescribeTimeToLiveCommand,
  DynamoDBClient,
  ExecuteStatementCommand,
  GetItemCommand,
  ListTablesCommand,
  PutItemCommand,
  QueryCommand,
  ScanCommand,
  TransactGetItemsCommand,
  TransactWriteItemsCommand,
  UpdateItemCommand,
  UpdateTimeToLiveCommand,
} = require("@aws-sdk/client-dynamodb");

const REGION = process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || "us-east-1";

class SkipCase extends Error {
  constructor(message) {
    super(message);
    this.name = "SkipCase";
  }
}

const CASES = [
  {
    id: "tier1-crud-query-scan",
    tier: "tier1",
    description: "table lifecycle plus put/get/delete/query/scan/pagination",
    run: runCrudQueryScan,
  },
  {
    id: "tier1-batch",
    tier: "tier1",
    description: "BatchWriteItem and BatchGetItem with projection",
    run: runBatch,
  },
  {
    id: "tier2-indexes",
    tier: "tier2",
    description: "GSI/LSI write maintenance and query behavior",
    run: runIndexes,
  },
  {
    id: "tier2-transactions",
    tier: "tier2",
    description: "TransactGetItems, TransactWriteItems, and cancellation reasons",
    run: runTransactions,
  },
  {
    id: "tier2-ttl",
    tier: "tier2",
    description: "UpdateTimeToLive, DescribeTimeToLive, and RustDB deterministic sweep",
    run: runTtl,
  },
  {
    id: "tier2-streams",
    tier: "tier2",
    description: "single-shard ListStreams/GetShardIterator/GetRecords smoke path",
    run: runStreams,
  },
  {
    id: "tier2-partiql",
    tier: "tier2",
    description: "ExecuteStatement smoke path",
    run: runPartiql,
  },
  {
    id: "tier3-validation-duplicate-table",
    tier: "tier3",
    description: "broad duplicate table error class",
    run: runDuplicateTableValidation,
  },
];

const KNOWN_DIVERGENCES = {
  rustdb: new Set(["tier2-partiql"]),
  dynoxide: new Set(["tier2-streams", "tier2-ttl", "tier2-partiql"]),
  "ddb-local": new Set(["tier2-streams"]),
};

async function main() {
  const options = parseArgs(process.argv.slice(2));
  if (options.list) {
    printCaseList();
    return;
  }

  const targets = buildTargets(options.targets);
  const selectedCases = CASES.filter((testCase) => options.tiers.has(testCase.tier));
  const results = [];

  for (const target of targets) {
    for (const testCase of selectedCases) {
      const known = KNOWN_DIVERGENCES[target.id]?.has(testCase.id) ?? false;
      if (known && !options.includeKnown) {
        results.push({
          target: target.id,
          endpoint: target.endpoint || "aws",
          case: testCase.id,
          tier: testCase.tier,
          status: "KNOWN",
          detail: "documented divergence/backlog; rerun with --include-known to exercise it",
        });
        continue;
      }

      const started = Date.now();
      try {
        await testCase.run(target);
        results.push({
          target: target.id,
          endpoint: target.endpoint || "aws",
          case: testCase.id,
          tier: testCase.tier,
          status: "PASS",
          detail: `${Date.now() - started}ms`,
        });
      } catch (error) {
        results.push({
          target: target.id,
          endpoint: target.endpoint || "aws",
          case: testCase.id,
          tier: testCase.tier,
          status: error instanceof SkipCase ? "SKIP" : "FAIL",
          detail: error instanceof SkipCase ? error.message : summarizeError(error),
        });
      }
    }
  }

  printResults(results);
  if (options.reportPath) {
    writeJsonReport(options.reportPath, { generatedAt: new Date().toISOString(), results });
  }

  if (results.some((result) => result.status === "FAIL")) {
    process.exitCode = 1;
  }
}

function parseArgs(argv) {
  const options = {
    targets: process.env.CONFORMANCE_TARGETS || "rustdb",
    tiers: process.env.CONFORMANCE_TIERS || "tier1,tier2,tier3",
    reportPath: process.env.CONFORMANCE_REPORT || "",
    includeKnown: process.env.CONFORMANCE_INCLUDE_KNOWN === "1",
    list: false,
  };

  for (const arg of argv) {
    if (arg === "--list") {
      options.list = true;
    } else if (arg === "--include-known") {
      options.includeKnown = true;
    } else if (arg.startsWith("--targets=")) {
      options.targets = arg.slice("--targets=".length);
    } else if (arg.startsWith("--target=")) {
      options.targets = arg.slice("--target=".length);
    } else if (arg.startsWith("--tiers=")) {
      options.tiers = arg.slice("--tiers=".length);
    } else if (arg.startsWith("--tier=")) {
      options.tiers = arg.slice("--tier=".length);
    } else if (arg.startsWith("--report=")) {
      options.reportPath = arg.slice("--report=".length);
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }

  return {
    ...options,
    targets: splitList(options.targets),
    tiers: new Set(splitList(options.tiers)),
  };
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
          streamMode: "rustdb-local",
        };
      case "dynoxide":
        return {
          id,
          endpoint: process.env.DYNOXIDE_ENDPOINT || "http://127.0.0.1:8001",
          streamMode: "unsupported-local",
        };
      case "ddb-local":
        return {
          id,
          endpoint: process.env.DDB_LOCAL_ENDPOINT || "http://127.0.0.1:8000",
          streamMode: "unsupported-local",
        };
      case "aws":
        return {
          id,
          endpoint: process.env.AWS_DYNAMODB_ENDPOINT || undefined,
          streamMode: "aws-sdk-needed",
        };
      default:
        throw new Error(`Unknown target id: ${id}`);
    }
  });
}

function clientFor(target) {
  const config = {
    region: REGION,
    maxAttempts: 1,
  };
  if (target.endpoint) {
    config.endpoint = target.endpoint;
    config.credentials = {
      accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
      secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
    };
  }
  return new DynamoDBClient(config);
}

async function runCrudQueryScan(target) {
  const client = clientFor(target);
  const tableName = tableNameFor(target, "Tier1Crud");
  await assertListTablesShape(client);
  await createHashTable(client, tableName);

  try {
    const described = await client.send(new DescribeTableCommand({ TableName: tableName }));
    assert.equal(described.Table.TableName, tableName);
    assert.equal(described.Table.TableStatus, "ACTIVE");

    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#1" },
          name: { S: "Ada" },
          visits: { N: "3" },
          active: { BOOL: true },
          tags: { SS: ["engineer", "math"] },
        },
      }),
    );
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#2" },
          name: { S: "Grace" },
          visits: { N: "5" },
        },
      }),
    );

    const item = await client.send(
      new GetItemCommand({
        TableName: tableName,
        Key: { pk: { S: "user#1" } },
      }),
    );
    assert.equal(item.Item.name.S, "Ada");
    assert.equal(item.Item.visits.N, "3");
    assert.equal(item.Item.active.BOOL, true);
    assert.deepEqual(item.Item.tags.SS, ["engineer", "math"]);

    const firstPage = await client.send(
      new ScanCommand({
        TableName: tableName,
        Limit: 1,
        ProjectionExpression: "pk",
      }),
    );
    assert.equal(firstPage.Count, 1);
    assert.equal(firstPage.ScannedCount, 1);
    assert(firstPage.LastEvaluatedKey);
    assert.equal(firstPage.Items[0].name, undefined);

    const secondPage = await client.send(
      new ScanCommand({
        TableName: tableName,
        ExclusiveStartKey: firstPage.LastEvaluatedKey,
      }),
    );
    assert.equal(secondPage.Count, 1);
    assert.equal(secondPage.LastEvaluatedKey, undefined);

    const query = await client.send(
      new QueryCommand({
        TableName: tableName,
        KeyConditionExpression: "pk = :pk",
        ExpressionAttributeValues: { ":pk": { S: "user#1" } },
      }),
    );
    assert.equal(query.Count, 1);
    assert.equal(query.Items[0].name.S, "Ada");
  } finally {
    await deleteTableIfExists(client, tableName);
  }
}

async function runBatch(target) {
  const client = clientFor(target);
  const tableName = tableNameFor(target, "Tier1Batch");
  await createHashTable(client, tableName);

  try {
    const batchWrite = await client.send(
      new BatchWriteItemCommand({
        RequestItems: {
          [tableName]: [
            {
              PutRequest: {
                Item: {
                  pk: { S: "user#1" },
                  name: { S: "Ada" },
                  hidden: { S: "secret" },
                },
              },
            },
            {
              PutRequest: {
                Item: {
                  pk: { S: "user#2" },
                  name: { S: "Byron" },
                },
              },
            },
          ],
        },
      }),
    );
    assert.deepEqual(batchWrite.UnprocessedItems, {});

    const batchGet = await client.send(
      new BatchGetItemCommand({
        RequestItems: {
          [tableName]: {
            Keys: [{ pk: { S: "user#1" } }, { pk: { S: "user#2" } }],
            ProjectionExpression: "pk, name",
            ConsistentRead: true,
          },
        },
      }),
    );
    assert.equal(batchGet.Responses[tableName].length, 2);
    assert.equal(batchGet.Responses[tableName][0].name.S, "Ada");
    assert.equal(batchGet.Responses[tableName][0].hidden, undefined);
    assert.deepEqual(batchGet.UnprocessedKeys, {});
  } finally {
    await deleteTableIfExists(client, tableName);
  }
}

async function runIndexes(target) {
  const client = clientFor(target);
  const tableName = tableNameFor(target, "Tier2Index");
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

  try {
    await putIndexItem(client, tableName, "user#1", "ada@example.com", "1", "Ada");
    await putIndexItem(client, tableName, "user#2", "ada@example.com", "2", "Ada Clone");

    const initial = await queryEmail(client, tableName, "ada@example.com");
    assert.equal(initial.Count, 2);
    assert.equal(initial.Items[0].pk.S, "user#1");
    assert.equal(initial.Items[0].name.S, "Ada");
    assert.equal(initial.Items[0].status, undefined);

    await client.send(
      new UpdateItemCommand({
        TableName: tableName,
        Key: { pk: { S: "user#1" }, sk: { S: "profile" } },
        UpdateExpression: "SET email = :email",
        ExpressionAttributeValues: { ":email": { S: "ada+new@example.com" } },
      }),
    );

    const oldEmail = await queryEmail(client, tableName, "ada@example.com");
    assert.equal(oldEmail.Count, 1);
    assert.equal(oldEmail.Items[0].pk.S, "user#2");

    const newEmail = await queryEmail(client, tableName, "ada+new@example.com");
    assert.equal(newEmail.Count, 1);
    assert.equal(newEmail.Items[0].pk.S, "user#1");

    const lsi = await client.send(
      new QueryCommand({
        TableName: tableName,
        IndexName: "LsiStatus",
        KeyConditionExpression: "pk = :pk AND #status = :status",
        ExpressionAttributeNames: { "#status": "status" },
        ExpressionAttributeValues: {
          ":pk": { S: "user#1" },
          ":status": { S: "active" },
        },
      }),
    );
    assert.equal(lsi.Count, 1);
  } finally {
    await deleteTableIfExists(client, tableName);
  }
}

async function runTransactions(target) {
  const client = clientFor(target);
  const tableName = tableNameFor(target, "Tier2Txn");
  await createHashTable(client, tableName);

  try {
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#1" },
          visits: { N: "1" },
        },
      }),
    );
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#2" },
          name: { S: "Byron" },
        },
      }),
    );

    const read = await client.send(
      new TransactGetItemsCommand({
        TransactItems: [
          {
            Get: {
              TableName: tableName,
              Key: { pk: { S: "user#1" } },
              ProjectionExpression: "visits",
            },
          },
          {
            Get: {
              TableName: tableName,
              Key: { pk: { S: "missing" } },
            },
          },
        ],
      }),
    );
    assert.equal(read.Responses[0].Item.visits.N, "1");
    assert.deepEqual(read.Responses[1], {});

    await client.send(
      new TransactWriteItemsCommand({
        TransactItems: [
          {
            Update: {
              TableName: tableName,
              Key: { pk: { S: "user#1" } },
              UpdateExpression: "SET visits = visits + :inc",
              ExpressionAttributeValues: { ":inc": { N: "2" } },
            },
          },
          {
            Put: {
              TableName: tableName,
              Item: { pk: { S: "user#3" }, name: { S: "Curry" } },
              ConditionExpression: "attribute_not_exists(pk)",
            },
          },
        ],
      }),
    );

    const updated = await client.send(
      new GetItemCommand({
        TableName: tableName,
        Key: { pk: { S: "user#1" } },
      }),
    );
    assert.equal(updated.Item.visits.N, "3");

    let failed = false;
    try {
      await client.send(
        new TransactWriteItemsCommand({
          ClientRequestToken: "conformance-token",
          TransactItems: [
            {
              Put: {
                TableName: tableName,
                Item: { pk: { S: "user#4" } },
              },
            },
            {
              ConditionCheck: {
                TableName: tableName,
                Key: { pk: { S: "user#1" } },
                ConditionExpression: "attribute_not_exists(pk)",
              },
            },
          ],
        }),
      );
    } catch (error) {
      failed = true;
      assert.equal(error.name, "TransactionCanceledException");
      assert.equal(error.CancellationReasons?.[1]?.Code, "ConditionalCheckFailed");
    }
    assert(failed, "expected conditional transaction to fail");
  } finally {
    await deleteTableIfExists(client, tableName);
  }
}

async function runTtl(target) {
  const client = clientFor(target);
  const tableName = tableNameFor(target, "Tier2Ttl");
  await createHashTable(client, tableName);

  try {
    await client.send(
      new UpdateTimeToLiveCommand({
        TableName: tableName,
        TimeToLiveSpecification: {
          AttributeName: "expires_at",
          Enabled: true,
        },
      }),
    );
    const described = await client.send(
      new DescribeTimeToLiveCommand({
        TableName: tableName,
      }),
    );
    assert(
      ["ENABLED", "ENABLING"].includes(described.TimeToLiveDescription.TimeToLiveStatus),
      `unexpected TTL status: ${described.TimeToLiveDescription.TimeToLiveStatus}`,
    );

    if (target.id === "rustdb") {
      await client.send(
        new PutItemCommand({
          TableName: tableName,
          Item: {
            pk: { S: "expired" },
            expires_at: { N: "10" },
          },
        }),
      );
      const sweep = await rawDynamoJson(target, "DynamoDB_20120810.", "SweepTimeToLive", {
        NowEpochSeconds: 20,
      });
      assert.equal(sweep.AffectedCount, 1);
      const item = await client.send(
        new GetItemCommand({
          TableName: tableName,
          Key: { pk: { S: "expired" } },
        }),
      );
      assert.equal(item.Item, undefined);
    }
  } finally {
    await deleteTableIfExists(client, tableName);
  }
}

async function runStreams(target) {
  if (target.streamMode !== "rustdb-local") {
    throw new SkipCase("stream smoke currently uses RustDB's local DynamoDBStreams JSON endpoint");
  }

  const client = clientFor(target);
  const tableName = tableNameFor(target, "Tier2Stream");
  await createHashTable(client, tableName);

  try {
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#1" },
          name: { S: "Ada" },
        },
      }),
    );
    const list = await rawDynamoJson(target, "DynamoDBStreams_20120810.", "ListStreams", {
      TableName: tableName,
    });
    assert.equal(list.Streams.length, 1);
    const streamArn = list.Streams[0].StreamArn;
    const iterator = await rawDynamoJson(
      target,
      "DynamoDBStreams_20120810.",
      "GetShardIterator",
      {
        StreamArn: streamArn,
        ShardId: "shard-000000000000",
        ShardIteratorType: "TRIM_HORIZON",
      },
    );
    assert(iterator.ShardIterator);
    const records = await rawDynamoJson(target, "DynamoDBStreams_20120810.", "GetRecords", {
      ShardIterator: iterator.ShardIterator,
    });
    assert.equal(records.Records[0].eventName, "INSERT");
    assert.equal(records.Records[0].dynamodb.NewImage.name.S, "Ada");
  } finally {
    await deleteTableIfExists(client, tableName);
  }
}

async function runPartiql(target) {
  const client = clientFor(target);
  const tableName = tableNameFor(target, "Tier2Partiql");
  await createHashTable(client, tableName);

  try {
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#1" },
          name: { S: "Ada" },
        },
      }),
    );
    const result = await client.send(
      new ExecuteStatementCommand({
        Statement: `SELECT * FROM "${tableName}" WHERE pk = ?`,
        Parameters: [{ S: "user#1" }],
      }),
    );
    assert.equal(result.Items?.[0]?.name?.S, "Ada");
  } finally {
    await deleteTableIfExists(client, tableName);
  }
}

async function runDuplicateTableValidation(target) {
  const client = clientFor(target);
  const tableName = tableNameFor(target, "Tier3Duplicate");
  await createHashTable(client, tableName);

  try {
    let failed = false;
    try {
      await createHashTable(client, tableName);
    } catch (error) {
      failed = true;
      assert.equal(error.name, "ResourceInUseException");
    }
    assert(failed, "expected duplicate CreateTable to fail");
  } finally {
    await deleteTableIfExists(client, tableName);
  }
}

async function assertListTablesShape(client) {
  const result = await client.send(new ListTablesCommand({}));
  assert(Array.isArray(result.TableNames), "ListTables should return TableNames array");
}

async function createHashTable(client, tableName) {
  await client.send(
    new CreateTableCommand({
      TableName: tableName,
      BillingMode: "PAY_PER_REQUEST",
      KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
      AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
    }),
  );
  await waitForTableActive(client, tableName);
}

async function deleteTableIfExists(client, tableName) {
  await client.send(new DeleteTableCommand({ TableName: tableName })).catch((error) => {
    if (error.name !== "ResourceNotFoundException") {
      throw error;
    }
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

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function putIndexItem(client, tableName, pk, email, created, name) {
  await client.send(
    new PutItemCommand({
      TableName: tableName,
      Item: {
        pk: { S: pk },
        sk: { S: "profile" },
        email: { S: email },
        created: { N: created },
        status: { S: "active" },
        name: { S: name },
        hidden: { S: "secret" },
      },
    }),
  );
}

async function queryEmail(client, tableName, email) {
  return client.send(
    new QueryCommand({
      TableName: tableName,
      IndexName: "GsiEmailCreated",
      KeyConditionExpression: "email = :email",
      ExpressionAttributeValues: {
        ":email": { S: email },
      },
    }),
  );
}

function tableNameFor(target, prefix) {
  const suffix = `${Date.now()}_${Math.random().toString(16).slice(2, 8)}`;
  return `${prefix}_${target.id.replace(/[^A-Za-z0-9]/g, "")}_${suffix}`;
}

async function rawDynamoJson(target, prefix, operation, payload) {
  if (!target.endpoint) {
    throw new SkipCase("raw local JSON helper requires an endpoint");
  }
  const endpoint = new URL("/", target.endpoint);
  const body = JSON.stringify(payload);
  const transport = endpoint.protocol === "https:" ? https : http;
  const headers = {
    "content-type": "application/x-amz-json-1.0",
    "content-length": Buffer.byteLength(body),
    "x-amz-date": "20260607T000000Z",
    "x-amz-target": `${prefix}${operation}`,
    authorization:
      "AWS4-HMAC-SHA256 Credential=test/20260607/us-east-1/dynamodb/aws4_request, " +
      "SignedHeaders=content-type;host;x-amz-date;x-amz-target, " +
      "Signature=0000000000000000000000000000000000000000000000000000000000000000",
  };

  return new Promise((resolve, reject) => {
    const request = transport.request(
      {
        protocol: endpoint.protocol,
        hostname: endpoint.hostname,
        port: endpoint.port,
        path: endpoint.pathname,
        method: "POST",
        headers,
      },
      (response) => {
        const chunks = [];
        response.on("data", (chunk) => chunks.push(chunk));
        response.on("end", () => {
          const text = Buffer.concat(chunks).toString("utf8");
          let parsed;
          try {
            parsed = text ? JSON.parse(text) : {};
          } catch (error) {
            reject(new Error(`invalid JSON response ${response.statusCode}: ${text}`));
            return;
          }
          if (response.statusCode < 200 || response.statusCode >= 300) {
            reject(new Error(`HTTP ${response.statusCode}: ${JSON.stringify(parsed)}`));
            return;
          }
          resolve(parsed);
        });
      },
    );
    request.on("error", reject);
    request.end(body);
  });
}

function summarizeError(error) {
  const parts = [error.name || "Error"];
  if (error.message) {
    parts.push(error.message.replace(/\s+/g, " ").slice(0, 240));
  }
  if (error.Code) {
    parts.push(`Code=${error.Code}`);
  }
  return parts.join(": ");
}

function printCaseList() {
  for (const testCase of CASES) {
    console.log(`${testCase.id}\t${testCase.tier}\t${testCase.description}`);
  }
}

function printResults(results) {
  console.log("| Target | Tier | Case | Status | Detail |");
  console.log("| --- | --- | --- | --- | --- |");
  for (const result of results) {
    console.log(
      `| ${result.target} | ${result.tier} | ${result.case} | ${result.status} | ${escapeCell(
        result.detail,
      )} |`,
    );
  }
}

function writeJsonReport(reportPath, report) {
  fs.mkdirSync(path.dirname(reportPath), { recursive: true });
  fs.writeFileSync(reportPath, `${JSON.stringify(report, null, 2)}\n`);
}

function escapeCell(value) {
  return String(value).replaceAll("|", "\\|").replaceAll("\n", " ");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
