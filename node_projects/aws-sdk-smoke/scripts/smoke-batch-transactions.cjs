const assert = require("node:assert/strict");

const {
  BatchGetItemCommand,
  BatchWriteItemCommand,
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
  GetItemCommand,
  TransactGetItemsCommand,
  TransactWriteItemsCommand,
} = require("@aws-sdk/client-dynamodb");

const endpoint = process.env.DYNAMODB_ENDPOINT || "http://127.0.0.1:8002";
const region = process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || "us-east-1";
const tableName = process.env.DYNAMODB_TABLE || `RustDbBatchTxnSmoke_${Date.now()}`;

const client = new DynamoDBClient({
  endpoint,
  region,
  credentials: {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
  },
  maxAttempts: 1,
});

async function expectTransactionCanceled(promise) {
  try {
    await promise;
  } catch (error) {
    assert.equal(error.name, "TransactionCanceledException");
    assert.equal(error.CancellationReasons?.[0]?.Code, "None");
    assert.equal(error.CancellationReasons?.[1]?.Code, "ConditionalCheckFailed");
    return;
  }
  assert.fail("expected TransactWriteItems to fail");
}

async function main() {
  console.log(`endpoint=${endpoint}`);
  console.log(`table=${tableName}`);

  await client.send(
    new CreateTableCommand({
      TableName: tableName,
      BillingMode: "PAY_PER_REQUEST",
      KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
      AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
    }),
  );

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
                  visits: { N: "1" },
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

    const transactGet = await client.send(
      new TransactGetItemsCommand({
        TransactItems: [
          {
            Get: {
              TableName: tableName,
              Key: { pk: { S: "user#1" } },
              ProjectionExpression: "name",
            },
          },
          {
            Get: {
              TableName: tableName,
              Key: { pk: { S: "user#missing" } },
            },
          },
        ],
      }),
    );
    assert.equal(transactGet.Responses.length, 2);
    assert.equal(transactGet.Responses[0].Item.name.S, "Ada");
    assert.equal(transactGet.Responses[0].Item.pk, undefined);
    assert.deepEqual(transactGet.Responses[1], {});

    await client.send(
      new TransactWriteItemsCommand({
        TransactItems: [
          {
            Update: {
              TableName: tableName,
              Key: { pk: { S: "user#1" } },
              UpdateExpression: "SET visits = visits + :inc",
              ExpressionAttributeValues: {
                ":inc": { N: "2" },
              },
            },
          },
          {
            Delete: {
              TableName: tableName,
              Key: { pk: { S: "user#2" } },
              ConditionExpression: "attribute_exists(pk)",
            },
          },
          {
            Put: {
              TableName: tableName,
              Item: {
                pk: { S: "user#3" },
                name: { S: "Curry" },
              },
              ConditionExpression: "attribute_not_exists(pk)",
            },
          },
        ],
      }),
    );

    const user1 = await client.send(
      new GetItemCommand({
        TableName: tableName,
        Key: { pk: { S: "user#1" } },
      }),
    );
    assert.equal(user1.Item.visits.N, "3");

    const user2 = await client.send(
      new GetItemCommand({
        TableName: tableName,
        Key: { pk: { S: "user#2" } },
      }),
    );
    assert.equal(user2.Item, undefined);

    const user3 = await client.send(
      new GetItemCommand({
        TableName: tableName,
        Key: { pk: { S: "user#3" } },
      }),
    );
    assert.equal(user3.Item.name.S, "Curry");

    await expectTransactionCanceled(
      client.send(
        new TransactWriteItemsCommand({
          ClientRequestToken: "phase-7-smoke",
          TransactItems: [
            {
              Put: {
                TableName: tableName,
                Item: {
                  pk: { S: "user#4" },
                },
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
      ),
    );

    const user4 = await client.send(
      new GetItemCommand({
        TableName: tableName,
        Key: { pk: { S: "user#4" } },
      }),
    );
    assert.equal(user4.Item, undefined, "failed transaction must not write user#4");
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

  console.log("AWS SDK batch and transaction smoke test passed");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
