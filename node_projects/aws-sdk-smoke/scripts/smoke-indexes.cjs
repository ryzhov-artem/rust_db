const assert = require("node:assert/strict");

const {
  CreateTableCommand,
  DeleteItemCommand,
  DeleteTableCommand,
  DynamoDBClient,
  PutItemCommand,
  QueryCommand,
  ScanCommand,
  UpdateItemCommand,
} = require("@aws-sdk/client-dynamodb");

const endpoint = process.env.DYNAMODB_ENDPOINT || "http://127.0.0.1:8002";
const region = process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || "us-east-1";
const tableName = process.env.DYNAMODB_TABLE || `RustDbIndexSmoke_${Date.now()}`;

const client = new DynamoDBClient({
  endpoint,
  region,
  credentials: {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
  },
  maxAttempts: 1,
});

async function queryEmail(email) {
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

async function main() {
  console.log(`endpoint=${endpoint}`);
  console.log(`table=${tableName}`);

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
          Projection: {
            ProjectionType: "ALL",
          },
        },
      ],
    }),
  );

  try {
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#1" },
          sk: { S: "profile" },
          email: { S: "ada@example.com" },
          created: { N: "1" },
          status: { S: "active" },
          name: { S: "Ada" },
          hidden: { S: "secret" },
        },
      }),
    );
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#2" },
          sk: { S: "profile" },
          email: { S: "ada@example.com" },
          created: { N: "2" },
          status: { S: "active" },
          name: { S: "Ada Clone" },
        },
      }),
    );
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#3" },
          sk: { S: "profile" },
          status: { S: "inactive" },
          name: { S: "No Email" },
        },
      }),
    );

    const initialGsi = await queryEmail("ada@example.com");
    assert.equal(initialGsi.Count, 2);
    assert.equal(initialGsi.Items[0].pk.S, "user#1");
    assert.equal(initialGsi.Items[0].name.S, "Ada");
    assert.equal(initialGsi.Items[0].status, undefined);
    assert.equal(initialGsi.Items[0].hidden, undefined);

    const gsiScan = await client.send(
      new ScanCommand({
        TableName: tableName,
        IndexName: "GsiEmailCreated",
      }),
    );
    assert.equal(gsiScan.Count, 2, "item missing email should not have a GSI row");

    await client.send(
      new UpdateItemCommand({
        TableName: tableName,
        Key: {
          pk: { S: "user#1" },
          sk: { S: "profile" },
        },
        UpdateExpression: "SET email = :email",
        ExpressionAttributeValues: {
          ":email": { S: "ada+new@example.com" },
        },
      }),
    );

    const oldEmail = await queryEmail("ada@example.com");
    assert.equal(oldEmail.Count, 1);
    assert.equal(oldEmail.Items[0].pk.S, "user#2");

    const newEmail = await queryEmail("ada+new@example.com");
    assert.equal(newEmail.Count, 1);
    assert.equal(newEmail.Items[0].pk.S, "user#1");

    await client.send(
      new DeleteItemCommand({
        TableName: tableName,
        Key: {
          pk: { S: "user#2" },
          sk: { S: "profile" },
        },
      }),
    );

    const afterDelete = await queryEmail("ada@example.com");
    assert.equal(afterDelete.Count, 0);

    const lsi = await client.send(
      new QueryCommand({
        TableName: tableName,
        IndexName: "LsiStatus",
        KeyConditionExpression: "pk = :pk AND #status = :status",
        ExpressionAttributeNames: {
          "#status": "status",
        },
        ExpressionAttributeValues: {
          ":pk": { S: "user#1" },
          ":status": { S: "active" },
        },
      }),
    );
    assert.equal(lsi.Count, 1);
    assert.equal(lsi.Items[0].pk.S, "user#1");
    assert.equal(lsi.Items[0].status.S, "active");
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

  console.log("AWS SDK index smoke test passed");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
