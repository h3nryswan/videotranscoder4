// worker.js
import os from "os";
import { requeueStaleJobs, listQueuedJobs, claimJob } from "./lib/dynamo.js";
import { runTranscodeJob } from "./server.js"; // export this function from server.js
import { SQSClient, SendMessageCommand, ReceiveMessageCommand, DeleteMessageCommand } from "@aws-sdk/client-sqs";
const REGION = process.env.AWS_REGION || "ap-southeast-2";
const SQS_QUEUE_URL = process.env.SQS_QUEUE_URL;
const sqs = new SQSClient({ region: REGION });

const WORKER_ID = `${os.hostname()}-${process.pid}`;

// periodically requeue stale jobs (worker crashed, etc.)
setInterval(() => {
  requeueStaleJobs(20 * 1000).catch(() => {});
}, 5 * 1000);

// before the try in workerLoop:
console.log("[WORKER]", WORKER_ID, "loop tick");

async function workerLoop() {
  try {
    // console.log("[WORKER]", WORKER_ID, "polling SQS...");

    const { Messages } = await sqs.send(new ReceiveMessageCommand({
      QueueUrl: SQS_QUEUE_URL,
      MaxNumberOfMessages: 1,
      WaitTimeSeconds: 10, // long-poll
      VisibilityTimeout: 120, // job timeout window
    }));

    if (!Messages || Messages.length === 0) {
      return setTimeout(workerLoop, 2000);
    }

    for (const msg of Messages) {
      const body = JSON.parse(msg.Body);
      const { jobId, owner } = body;
      console.log(`[WORKER] Received job ${jobId} for ${owner}`);

      try {
        await runTranscodeJob(owner, jobId, WORKER_ID);

        // delete from SQS on success
        await sqs.send(new DeleteMessageCommand({
          QueueUrl: SQS_QUEUE_URL,
          ReceiptHandle: msg.ReceiptHandle,
        }));
        console.log(`[WORKER] Completed and removed job ${jobId}`);
      } catch (err) {
        console.error("[WORKER] Job failed:", err);
        // leave message in queue for retry later
      }
    }
  } catch (err) {
    console.error("[WORKER] Polling error:", err);
  } finally {
    setTimeout(workerLoop, 2000);
  }
}


workerLoop();
