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

const inventoryServiceUrl =
  process.env.INVENTORY_SERVICE_URL ??
  "http://inventory:3050";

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

const sagaTransactionsInitiatedTotal = new client.Counter({
  name: "saga_transactions_initiated_total",
  help: "Total de Sagas de checkout iniciadas",
  registers: [register],
});

const sagaTransactionsSuccessTotal = new client.Counter({
  name: "saga_transactions_success_total",
  help: "Total de Sagas de checkout concluídas com sucesso",
  registers: [register],
});

const sagaTransactionsAbortedTotal = new client.Counter({
  name: "saga_transactions_aborted_total",
  help: "Total de Sagas de checkout abortadas",
  registers: [register],
});

const sagaCompensationsExecutedTotal = new client.Counter({
  name: "saga_compensations_executed_total",
  help: "Total de ações de compensação executadas",
  labelNames: ["outcome"],
  registers: [register],
});

const sagaDuration = new client.Histogram({
  name: "saga_duration_seconds",
  help: "Duração total das Sagas de checkout",
  labelNames: ["result"],
  buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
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

async function callInventory(path, body) {
  const response = await fetch(`${inventoryServiceUrl}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(3000),
  });

  const text = await response.text();
  let responseBody = {};

  try {
    responseBody = JSON.parse(text);
  } catch {
    responseBody = { message: text };
  }

  if (!response.ok) {
    const error = new Error(
      responseBody.error ?? `Inventory devolveu HTTP ${response.status}`
    );
    error.status = response.status;
    throw error;
  }

  return responseBody;
}

async function releaseInventory(order) {
  try {
    await callInventory("/inventory/release", {
      event_id: order.event_id,
      order_id: order.id,
    });

    sagaCompensationsExecutedTotal.labels({ outcome: "success" }).inc();
    return true;
  } catch (error) {
    sagaCompensationsExecutedTotal.labels({ outcome: "failed" }).inc();
    console.error("Falha na compensação Inventory:", error.message);
    return false;
  }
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

// Order é o orquestrador da Saga: reserva stock, tenta o pagamento e
// só confirma a encomenda depois de todos os passos anteriores terem sucesso.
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

  const validQuantity =   // O limite por compra evita que um único pedido consuma uma parte excessiva do stock.
    Number.isInteger(quantity) && quantity > 0 && quantity <= 4;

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

  // Uma Saga conta como iniciada depois da validação do pedido.
  // O timer termina num dos ramos finais: sucesso, aborto ou compensação.
  const endSagaTimer = sagaDuration.startTimer();
  sagaTransactionsInitiatedTotal.inc();

  let reservationResult;

  // Passo 1 da Saga: reservar stock antes de cobrar o cliente.
  // Se Inventory recusar por falta de bilhetes, não chamamos Payment
  // e não fazemos release, porque nenhuma reserva foi criada.

  try {
    reservationResult = await callInventory("/inventory/reserve", {
      event_id: order.event_id,
      order_id: order.id,
      quantity: order.quantity,
    });
  } catch (error) {
    // A Saga termina aqui: a reserva falhou, por isso não houve cobrança
    // nem existe stock reservado para devolver.
    order.status = "FAILED";
    order.failure_reason = "INVENTORY_RESERVATION_FAILED";
    orders.set(order.id, order);

    sagaTransactionsAbortedTotal.inc();
    ordersInitiatedTotal.labels({ status: "FAILED" }).inc();
    endSagaTimer({ result: "aborted" });

    const statusCode = error.status === 409 ? 409 : 503;
    return res.status(statusCode).json({
      id: order.id,
      status: order.status,
      error: error.message,
    });
  }

  order.inventory_reservation = reservationResult;

  let paymentResult;
  
  // Passo 2 da Saga: Payment é chamado de forma síncrona.
  // O retry e o Circuit Breaker estão dentro de callPaymentWithRetry.

  try {
    paymentResult = await callPaymentWithRetry(order);
    order.status = "CONFIRMED";
    order.payment = paymentResult;
  } catch (error) {
    // A reserva já foi feita, mas o pagamento falhou.
    // Executamos a compensação da Saga para devolver os bilhetes ao stock.
    await releaseInventory(order);

    order.status = "FAILED";
    order.failure_reason =
      error.message === "Payment system unavailable, try again later"
        ? "PAYMENT_CIRCUIT_OPEN"
        : "PAYMENT_FAILED";
    orders.set(order.id, order);

    sagaTransactionsAbortedTotal.inc();
    ordersInitiatedTotal.labels({ status: "FAILED" }).inc();
    endSagaTimer({ result: "aborted" });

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

  // Só notificamos os consumidores depois de Payment responder com sucesso.
  // RabbitMQ desacopla a confirmação da encomenda do processamento do email.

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
      { persistent: true }
    );

    await channel.waitForConfirms();

    orders.set(order.id, order);
    sagaTransactionsSuccessTotal.inc();
    ordersInitiatedTotal.labels({ status: "CONFIRMED" }).inc();
    endSagaTimer({ result: "success" });

    return res.status(201).json({
      id: order.id,
      status: order.status,
      message: "Encomenda criada e pagamento confirmado.",
    });
  } catch (error) {
    console.error("Não foi possível publicar a encomenda:", error.message);

    await releaseInventory(order);

    order.status = "FAILED";
    order.failure_reason = "RABBITMQ_PUBLISH_FAILED";
    orders.set(order.id, order);

    sagaTransactionsAbortedTotal.inc();
    ordersInitiatedTotal.labels({ status: "FAILED" }).inc();
    endSagaTimer({ result: "aborted" });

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
