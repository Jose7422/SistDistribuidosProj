const express = require("express");
const amqp = require("amqplib");
const client = require("prom-client");

const app = express();
const port = parseInt(process.env.PORT ?? "3030", 10);
const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://rabbitmq:5672";

const notificationLogs = [];

// Registro de métricas Prometheus para Notification [cite: 5]
const register = new client.Registry();
client.collectDefaultMetrics({ register });

const notificationsProcessedTotal = new client.Counter({
  name: 'notifications_processed_total',
  help: 'Total de notificaciones procesadas',
  labelNames: ['status'],
  registers: [register]
});

const notificationDuration = new client.Histogram({
  name: 'notification_processing_duration_seconds',
  help: 'Duración del procesamiento de notificaciones en segundos',
  registers: [register]
});

async function consumeMessages() {
  try {
    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();
    await channel.assertQueue("order_queue");

    console.log("Notification service esperando mensajes en order_queue...");

    channel.consume("order_queue", async (msg) => {
      if (msg !== null) {
        const endTimer = notificationDuration.startTimer();
        const data = JSON.parse(msg.content.toString());

        // Simular el envío de un email con un intervalo de tiempo de 100 ms[cite: 5]
        await new Promise(resolve => setTimeout(resolve, 100));

        const logEntry = {
          id: notificationLogs.length + 1,
          order_id: data.order_id,
          email: data.email,
          status: "SENT"
        };

        notificationLogs.push(logEntry);
        notificationsProcessedTotal.labels({ status: "SENT" }).inc();
        endTimer();

        console.log(`Email de confirmación enviado para la orden ${data.order_id}`);
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.error("Error en consumidor de RabbitMQ, reintentando...", error);
    setTimeout(consumeMessages, 5000);
  }
}

consumeMessages();

// Endpoint de métricas obligatorio[cite: 5]
app.get("/metrics", async (_req, res) => {
  res.set("Content-Type", register.contentType);
  res.end(await register.metrics());
});

app.listen(port, () => {
  console.log(`Notification service listening on port ${port}`);
});
