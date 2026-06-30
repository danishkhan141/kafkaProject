import { createKafka, TOPICS } from "../packages/shared/index.js";

const kafka = createKafka("topic-admin");
const admin = kafka.admin();

const topicDefinitions = [
  {
    topic: TOPICS.ORDERS,
    numPartitions: 3,
    replicationFactor: 1,
    configEntries: [
      { name: "cleanup.policy", value: "delete" },
      { name: "retention.ms", value: "604800000" }
    ]
  },
  {
    topic: TOPICS.INVENTORY,
    numPartitions: 3,
    replicationFactor: 1,
    configEntries: [
      { name: "cleanup.policy", value: "delete" },
      { name: "retention.ms", value: "604800000" }
    ]
  },
  {
    topic: TOPICS.PAYMENTS,
    numPartitions: 3,
    replicationFactor: 1,
    configEntries: [
      { name: "cleanup.policy", value: "delete" },
      { name: "retention.ms", value: "604800000" }
    ]
  },
  {
    topic: TOPICS.DEAD_LETTERS,
    numPartitions: 1,
    replicationFactor: 1,
    configEntries: [
      { name: "cleanup.policy", value: "delete" },
      { name: "retention.ms", value: "1209600000" }
    ]
  }
];

try {
  await admin.connect();
  const created = await admin.createTopics({
    topics: topicDefinitions,
    waitForLeaders: true
  });

  const topics = await admin.listTopics();
  console.log(
    JSON.stringify(
      {
        created,
        topics: topics.filter((topic) => topic.endsWith(".v1"))
      },
      null,
      2
    )
  );
} finally {
  await admin.disconnect();
}

