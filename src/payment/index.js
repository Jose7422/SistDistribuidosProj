const express = require("express");
const client = require("prom-client");
const { randomUUID } = require("node:crypto");

const app = express();
app.use(express.json());

const port = Number(process.env.PORT ?? 3040);

const paymentResultsByOrder = new Map();

// Configuração de falhas em memória, usada apenas para demonstração.
// O endpoint configure-faults permite exercitar timeout e HTTP 500
// sem depender de um fornecedor de pagamentos real.
const faultConfiguration = {
  errorRate: 0,
  latencyMs: 0,
};

const register = new client.Registry();
client.collectDefaultMetrics({ register });

const paymentRequestsTotal = new client.Counter({
  name: "payment_requests_total",
  help: "Total de pedidos ao serviço Payment",
  labelNames: ["http_status"],
  registers: [register],
});

const paymentProcessingDuration = new client.Histogram({
  name: "payment_processing_duration_seconds",
  help: "Duração do processamento de pagamentos",
  buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 15],
  registers: [register],
});

app.post("/payments/configure-faults", (req, res) => {
  const { errorRate, latencyMs } = req.body ?? {};

  if (
    typeof errorRate !== "number" ||
    errorRate < 0 ||
    errorRate > 100 ||
    typeof latencyMs !== "number" ||
    latencyMs < 0
  ) {
    return res.status(400).json({
      error:
        "Envia errorRate entre 0 e 100 e latencyMs igual ou superior a 0.",
    });
  }

  faultConfiguration.errorRate = errorRate;
  faultConfiguration.latencyMs = latencyMs;

  return res.json({
    message: "Falhas configuradas.",
    errorRate,
    latencyMs,
  });
});

app.get("/metrics", async (_req, res) => {
  res.set("Content-Type", register.contentType);
  res.end(await register.metrics());
});

app.post("/payments", async (req, res) => {
  const timer = paymentProcessingDuration.startTimer();
  const { order_id, amount } = req.body ?? {};

  if (
    typeof order_id !== "string" ||
    order_id.trim() === "" ||
    typeof amount !== "number" ||
    !Number.isFinite(amount) ||
    amount <= 0
  ) {
    timer();
    paymentRequestsTotal.labels({ http_status: "400" }).inc();

    return res.status(400).json({
      error: "order_id e amount são obrigatórios.",
    });
  }

  if (faultConfiguration.latencyMs > 0) {
    await new Promise((resolve) =>
      setTimeout(resolve, faultConfiguration.latencyMs)
    );
  }

  const mustFail =
    faultConfiguration.errorRate > 0 &&
    Math.random() * 100 < faultConfiguration.errorRate;

  if (mustFail) {
    timer();
    paymentRequestsTotal.labels({ http_status: "500" }).inc();

    return res.status(500).json({
      id: randomUUID(),
      order_id,
      amount,
      status: "FAILED",
      processed_at: new Date().toISOString(),
      error: "Falha simulada no processamento do pagamento.",
    });
  }

  timer();
  paymentRequestsTotal.labels({ http_status: "200" }).inc();

  return res.status(200).json({
    id: randomUUID(),
    order_id,
    amount,
    status: "SUCCESS",
    processed_at: new Date().toISOString(),
  });
});

app.listen(port, () => {
  console.log(`Payment service listening on port ${port}`);
});