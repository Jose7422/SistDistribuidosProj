const express = require("express");

const app = express();
const port = parseInt(process.env.PORT ?? "3000", 10);

const client = require("prom-client");

const register = new client.Registry();

client.collectDefaultMetrics({ register });

const orderServiceUrl =
  process.env.ORDER_SERVICE_URL ?? "http://order:3020";

const requests = new client.Counter({
  name: "http_requests_total",
  help: "Total number of HTTP requests",
  labelNames: ["method", "route", "status_code"],
  registers: [register],
});

const duration = new client.Histogram({
  name: "http_request_duration_seconds",
  help: "HTTP request duration in seconds",
  labelNames: ["method", "route", "status_code"],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register],
});

app.use(express.json());

app.use((req, res, next) => {
  if (req.path === "/metrics") {
    return next();
  }

  const finishTimer = duration.startTimer();

  res.on("finish", () => {
    const labels = {
      method: req.method,
      route: req.route?.path ?? "unmatched",
      status_code: String(res.statusCode),
    };

    requests.inc(labels);
    finishTimer(labels);
  });

  next();
});

app.get("/metrics", async (_req, res) => {
  res.set("Content-Type", register.contentType);
  res.end(await register.metrics());
});

app.get("/api", (req, res) => {
  res.json({ message: "Hello World" });
});

app.post("/orders", async (req, res) => {
  try {
    const orderResponse = await fetch(`${orderServiceUrl}/orders`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(req.body),
    });

    const responseBody = await orderResponse.text();
    const contentType = orderResponse.headers.get("content-type");

    if (contentType) {
      res.set("content-type", contentType);
    }

    return res.status(orderResponse.status).send(responseBody);
  } catch (error) {
    console.error("Erro ao contactar o serviço Order:", error.message);
    return res.status(502).json({
      error: "A API Gateway não conseguiu contactar o serviço Order.",
    });
  }
});

app.listen(port, () => {
  console.log(`Server listening on port ${port}`);
});