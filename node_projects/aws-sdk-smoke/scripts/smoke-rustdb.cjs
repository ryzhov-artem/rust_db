const assert = require("node:assert/strict");

const {
  CreateTableCommand,
  DeleteItemCommand,
  DeleteTableCommand,
  DescribeTableCommand,
  DynamoDBClient,
  GetItemCommand,
  ListTablesCommand,
  PutItemCommand,
  QueryCommand,
  ScanCommand,
} = require("@aws-sdk/client-dynamodb");

const endpoint = process.env.DYNAMODB_ENDPOINT || "http://127.0.0.1:8002";
const region = process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || "us-east-1";
const tableName = process.env.DYNAMODB_TABLE || `RustDbSdkSmoke_${Date.now()}`;

const client = new DynamoDBClient({
  endpoint,
  region,
  credentials: {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
  },
  maxAttempts: 1,
});

async function main() {
  console.log(`endpoint=${endpoint}`);
  console.log(`table=${tableName}`);

  const before = await client.send(new ListTablesCommand({}));
  assert(Array.isArray(before.TableNames), "ListTables should return TableNames array");

  await client.send(
    new CreateTableCommand({
      TableName: tableName,
      BillingMode: "PAY_PER_REQUEST",
      KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
      AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
    }),
  );

  try {
    const described = await client.send(
      new DescribeTableCommand({
        TableName: tableName,
      }),
    );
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
          active: { BOOL: false },
        },
      }),
    );

    const item = await client.send(
      new GetItemCommand({
        TableName: tableName,
        Key: {
          pk: { S: "user#1" },
        },
      }),
    );
    assert.equal(item.Item.pk.S, "user#1");
    assert.equal(item.Item.name.S, "Ada");
    assert.equal(item.Item.visits.N, "3");
    assert.equal(item.Item.active.BOOL, true);
    assert.deepEqual(item.Item.tags.SS, ["engineer", "math"]);

    const scan = await client.send(
      new ScanCommand({
        TableName: tableName,
      }),
    );
    assert.equal(scan.Count, 2);
    assert.equal(scan.ScannedCount, 2);

    const firstScanPage = await client.send(
      new ScanCommand({
        TableName: tableName,
        Limit: 1,
        ProjectionExpression: "pk",
      }),
    );
    assert.equal(firstScanPage.Count, 1);
    assert.equal(firstScanPage.ScannedCount, 1);
    assert(firstScanPage.Items[0].pk.S);
    assert.equal(firstScanPage.Items[0].name, undefined);
    assert(firstScanPage.LastEvaluatedKey);

    const secondScanPage = await client.send(
      new ScanCommand({
        TableName: tableName,
        ExclusiveStartKey: firstScanPage.LastEvaluatedKey,
      }),
    );
    assert.equal(secondScanPage.Count, 1);
    assert.equal(secondScanPage.LastEvaluatedKey, undefined);

    const query = await client.send(
      new QueryCommand({
        TableName: tableName,
        KeyConditionExpression: "pk = :pk",
        ExpressionAttributeValues: {
          ":pk": { S: "user#1" },
        },
      }),
    );
    assert.equal(query.Count, 1);
    assert.equal(query.ScannedCount, 1);
    assert.equal(query.Items[0].name.S, "Ada");

    const queryCount = await client.send(
      new QueryCommand({
        TableName: tableName,
        KeyConditionExpression: "pk = :pk",
        ExpressionAttributeValues: {
          ":pk": { S: "user#1" },
        },
        Select: "COUNT",
      }),
    );
    assert.equal(queryCount.Count, 1);
    assert.equal(queryCount.Items, undefined);

    const deleted = await client.send(
      new DeleteItemCommand({
        TableName: tableName,
        Key: {
          pk: { S: "user#1" },
        },
        ReturnValues: "ALL_OLD",
      }),
    );
    assert.equal(deleted.Attributes.pk.S, "user#1");

    await client.send(
      new DeleteItemCommand({
        TableName: tableName,
        Key: {
          pk: { S: "user#2" },
        },
      }),
    );

    const afterDelete = await client.send(
      new GetItemCommand({
        TableName: tableName,
        Key: {
          pk: { S: "user#1" },
        },
      }),
    );
    assert.equal(afterDelete.Item, undefined);
  } finally {
    await client
      .send(
        new DeleteTableCommand({
          TableName: tableName,
        }),
      )
      .catch((error) => {
        if (error.name !== "ResourceNotFoundException") {
          throw error;
        }
      });
  }

  const after = await client.send(new ListTablesCommand({}));
  assert(!after.TableNames.includes(tableName), "cleanup should delete smoke table");

  console.log("AWS SDK smoke test passed");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
