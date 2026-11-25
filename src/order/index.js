const express = require("express");
const amqp = require("amqplib");
const client = require("prom-client");
const { randomUUID } = require("node:crypto");
const CircuitBreaker = require("opossum");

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

const paymentServiceUrl =
  process.env.PAYMENT_SERVICE_URL ??
  "http://payment:3040";

const ordersInitiatedTotal = new client.Counter({
  name: "orders_initiated_total",
  help: "Total de encomendas iniciadas, por estado",
  labelNames: ["status"],
  registers: [register],
});

const circuitBreakerState = new client.Gauge({
  name: "circuit_breaker_state",
  help: "Estado do circuit breaker: 0 fechado, 1 aberto, 2 semi-aberto",
  registers: [register],
});

const circuitBreakerFallbacks = new client.Counter({
  name: "circuit_breaker_fallbacks_total",
  help: "Total de fallbacks executados pelo circuit breaker",
  registers: [register],
});

const paymentClientRequests = new client.Counter({
  name: "payment_client_requests_total",
  help: "Pedidos HTTP enviados pelo Order ao Payment",
  labelNames: ["status"],
  registers: [register],
});

circuitBreakerState.set(0);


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

async function callPaymentOnce(order) {
  let response;

  try {
    response = await fetch(`${paymentServiceUrl}/payments`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        order_id: order.id,
        amount: order.total_amount,
      }),
    });
  } catch (error) {
    paymentClientRequests.labels({ status: "timeout" }).inc();
    throw error;
  }

  const text = await response.text();
  let body = {};

  try {
    body = JSON.parse(text);
  } catch {
    body = { raw_response: text };
  }

  if (response.ok) {
    paymentClientRequests.labels({ status: "2xx" }).inc();
    return body;
  }

  paymentClientRequests.labels({ status: "500" }).inc();

  const error = new Error(
    body.error ?? `Payment devolveu HTTP ${response.status}`
  );

  error.status = response.status;
  throw error;
}

const paymentBreaker = new CircuitBreaker(callPaymentOnce, {
  timeout: 3000,
  errorThresholdPercentage: 50,
  volumeThreshold: 4,
  rollingCountTimeout: 10000,
  resetTimeout: 5000,
});

paymentBreaker.on("open", () => {
  console.log("Circuit breaker: OPEN");
  circuitBreakerState.set(1);
});

paymentBreaker.on("close", () => {
  console.log("Circuit breaker: CLOSED");
  circuitBreakerState.set(0);
});

paymentBreaker.on("halfOpen", () => {
  console.log("Circuit breaker: HALF-OPEN");
  circuitBreakerState.set(2);
});

paymentBreaker.on("reject", () => {
  circuitBreakerFallbacks.inc();
});

function sleep(milliseconds) {
  return new Promise((resolve) =>
    setTimeout(resolve, milliseconds)
  );
}

async function callPaymentWithRetry(order) {
  const maximumAttempts = 3;

  for (let attempt = 1; attempt <= maximumAttempts; attempt += 1) {
    if (paymentBreaker.opened) {
      throw new Error(
        "Payment system unavailable, try again later"
      );
    }

    try {
      return await paymentBreaker.fire(order);
    } catch (error) {
      const status = error.status;
      const retryable =
        error.status === undefined ||
        status === 429 ||
        status >= 500;

      if (!retryable || attempt === maximumAttempts) {
        throw error;
      }

      if (paymentBreaker.opened) {
        throw new Error(
          "Payment system unavailable, try again later"
        );
      }

      const baseDelay = 100 * 2 ** (attempt - 1);
      const jitter = Math.floor(
        baseDelay * (0.5 + Math.random())
      );

      console.log(
        `Payment retry ${attempt + 1}/${maximumAttempts} em ${jitter}ms`
      );

      await sleep(jitter);
    }
  }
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

  let paymentResult;

  try {
    paymentResult = await callPaymentWithRetry(order);
    order.status = "CONFIRMED";
    order.payment = paymentResult;
  } catch (error) {
    order.status = "FAILED";

    orders.set(order.id, order);
    ordersInitiatedTotal.labels({ status: "FAILED" }).inc();

    if (
      error.message ===
      "Payment system unavailable, try again later"
    ) {
      return res.status(503).json({
        error: "Payment system unavailable, try again later",
      });
    }

    return res.status(502).json({
      error: "Payment processing failed",
    });
  }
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
    payment: paymentResult,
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
    ordersInitiatedTotal.labels({ status: "CONFIRMED" }).inc();

    return res.status(201).json({
      id: order.id,
      status: order.status,
      message: "Encomenda criada e pagamento confirmado.",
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