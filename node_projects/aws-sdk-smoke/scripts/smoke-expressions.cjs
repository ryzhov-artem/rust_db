const assert = require("node:assert/strict");

const {
  ConditionalCheckFailedException,
  CreateTableCommand,
  DeleteItemCommand,
  DeleteTableCommand,
  DynamoDBClient,
  GetItemCommand,
  PutItemCommand,
  UpdateItemCommand,
} = require("@aws-sdk/client-dynamodb");

const endpoint = process.env.DYNAMODB_ENDPOINT || "http://127.0.0.1:8002";
const region = process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || "us-east-1";
const tableName = process.env.DYNAMODB_TABLE || `RustDbExpressionSmoke_${Date.now()}`;

const client = new DynamoDBClient({
  endpoint,
  region,
  credentials: {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
  },
  maxAttempts: 1,
});

async function expectConditionalFailure(promise) {
  try {
    await promise;
  } catch (error) {
    assert(
      error instanceof ConditionalCheckFailedException ||
        error.name === "ConditionalCheckFailedException",
      `expected ConditionalCheckFailedException, got ${error.name}`,
    );
    return;
  }
  assert.fail("expected conditional write to fail");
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
    await client.send(
      new PutItemCommand({
        TableName: tableName,
        Item: {
          pk: { S: "user#1" },
          name: { S: "Ada" },
          roles: { SS: ["admin"] },
          old_roles: { SS: ["old", "keep"] },
        },
        ConditionExpression: "attribute_not_exists(pk)",
      }),
    );

    await expectConditionalFailure(
      client.send(
        new PutItemCommand({
          TableName: tableName,
          Item: {
            pk: { S: "user#1" },
            name: { S: "Ada" },
          },
          ConditionExpression: "attribute_not_exists(pk)",
        }),
      ),
    );

    const updated = await client.send(
      new UpdateItemCommand({
        TableName: tableName,
        Key: {
          pk: { S: "user#1" },
        },
        UpdateExpression:
          "SET visits = if_not_exists(visits, :zero) + :inc, profile.city = :city " +
          "ADD roles :new_roles DELETE old_roles :remove_roles",
        ConditionExpression: "#name = :name AND contains(roles, :role)",
        ExpressionAttributeNames: {
          "#name": "name",
        },
        ExpressionAttributeValues: {
          ":zero": { N: "0" },
          ":inc": { N: "2" },
          ":city": { S: "Paris" },
          ":name": { S: "Ada" },
          ":role": { S: "admin" },
          ":new_roles": { SS: ["writer", "admin"] },
          ":remove_roles": { SS: ["old"] },
        },
        ReturnValues: "ALL_NEW",
      }),
    );

    assert.equal(updated.Attributes.pk.S, "user#1");
    assert.equal(updated.Attributes.visits.N, "2");
    assert.equal(updated.Attributes.profile.M.city.S, "Paris");
    assert.deepEqual(updated.Attributes.roles.SS, ["admin", "writer"]);
    assert.deepEqual(updated.Attributes.old_roles.SS, ["keep"]);

    await expectConditionalFailure(
      client.send(
        new DeleteItemCommand({
          TableName: tableName,
          Key: {
            pk: { S: "user#1" },
          },
          ConditionExpression: "visits BETWEEN :lo AND :hi",
          ExpressionAttributeValues: {
            ":lo": { N: "10" },
            ":hi": { N: "20" },
          },
        }),
      ),
    );

    const deleted = await client.send(
      new DeleteItemCommand({
        TableName: tableName,
        Key: {
          pk: { S: "user#1" },
        },
        ConditionExpression: "visits IN (:two, :three)",
        ExpressionAttributeValues: {
          ":two": { N: "2" },
          ":three": { N: "3" },
        },
        ReturnValues: "ALL_OLD",
      }),
    );
    assert.equal(deleted.Attributes.pk.S, "user#1");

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

  console.log("AWS SDK expression smoke test passed");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
