const express = require("express");
const amqp = require("amqplib");
const client = require("prom-client");
const { randomUUID } = require("node:crypto");

const app = express();
app.use(express.json());

const port = Number(process.env.PORT ?? 3020);
const rabbitUrl =
  process.env.RABBITMQ_URL ??
  "amqp://order_user:order_password@rabbitmq:5672";
const queueName = "order_queue";

// Nesta fase, os pedidos ficam apenas na memória do serviço.
// Se o container reiniciar, este Map fica vazio.
const orders = new Map();

// Configuração de métricas Prometheus.
const register = new client.Registry();
client.collectDefaultMetrics({ register });

const ordersInitiatedTotal = new client.Counter({
  name: "orders_initiated_total",
  help: "Total de encomendas iniciadas, por estado",
  labelNames: ["status"],
  registers: [register],
});

// Mantém um canal RabbitMQ e tenta voltar a ligar
// na próxima encomenda se a ligação for perdida.
let rabbitChannel;
let rabbitChannelPromise;

async function getRabbitChannel() {
  if (rabbitChannel) {
    return rabbitChannel;
  }

  if (!rabbitChannelPromise) {
    rabbitChannelPromise = (async () => {
      const connection = await amqp.connect(rabbitUrl);
      const channel = await connection.createConfirmChannel();

      await channel.assertQueue(queueName, { durable: true });

      connection.on("close", () => {
        rabbitChannel = undefined;
        rabbitChannelPromise = undefined;
      });

      connection.on("error", (error) => {
        console.error("Erro na ligação RabbitMQ:", error.message);
      });

      rabbitChannel = channel;
      return channel;
    })().catch((error) => {
      rabbitChannel = undefined;
      rabbitChannelPromise = undefined;
      throw error;
    });
  }

  return rabbitChannelPromise;
}

// Métricas do serviço Order.
app.get("/metrics", async (_req, res) => {
  res.set("Content-Type", register.contentType);
  res.end(await register.metrics());
});

// Criar uma encomenda.
app.post("/orders", async (req, res) => {
  const {
    customer_id,
    event_id,
    quantity,
    total_amount,
    email,
  } = req.body ?? {};

  const validCustomer =
    typeof customer_id === "string" && customer_id.trim() !== "";
  const validEvent =
    typeof event_id === "string" && event_id.trim() !== "";
  const validQuantity =
    Number.isInteger(quantity) && quantity > 0;
  const validAmount =
    typeof total_amount === "number" &&
    Number.isFinite(total_amount) &&
    total_amount >= 0;
  const validEmail =
    typeof email === "string" && email.includes("@");

  if (
    !validCustomer ||
    !validEvent ||
    !validQuantity ||
    !validAmount ||
    !validEmail
  ) {
    return res.status(400).json({
      error:
        "Envia customer_id, event_id, quantity, total_amount e email válidos.",
    });
  }

  const order = {
    id: randomUUID(),
    customer_id,
    event_id,
    created_at: new Date().toISOString(),
    total_amount,
    quantity,
    status: "PENDING",
    email,
  };

  const message = {
    type: "OrderCreated",
    order_id: order.id,
    customer_id: order.customer_id,
    event_id: order.event_id,
    created_at: order.created_at,
    total_amount: order.total_amount,
    quantity: order.quantity,
    email: order.email,
    status: order.status,
  };

  try {
    const channel = await getRabbitChannel();

    channel.sendToQueue(
      queueName,
      Buffer.from(JSON.stringify(message)),
      { persistent: true },
    );

    // Confirma que RabbitMQ recebeu a mensagem antes de responder 202.
    await channel.waitForConfirms();

    orders.set(order.id, order);
    ordersInitiatedTotal.labels({ status: "PENDING" }).inc();

    return res.status(202).json({
      id: order.id,
      status: order.status,
      message: "Encomenda aceite para processamento.",
    });
  } catch (error) {
    console.error("Não foi possível publicar a encomenda:", error.message);

    ordersInitiatedTotal.labels({ status: "FAILED" }).inc();

    return res.status(503).json({
      error: "O serviço de encomendas não conseguiu contactar RabbitMQ.",
    });
  }
});

// Consultar uma encomenda pelo ID.
app.get("/orders/:id", (req, res) => {
  const order = orders.get(req.params.id);

  if (!order) {
    return res.status(404).json({ error: "Encomenda não encontrada." });
  }

  return res.json(order);
});

app.listen(port, () => {
  console.log(`Order service a escutar na porta ${port}`);
});