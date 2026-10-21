const express = require("express");
const fs = require("fs");
const path = require("path");

const app = express();
const port = parseInt(process.env.PORT ?? "3010", 10);

const client = require("prom-client");

const register = new client.Registry();

client.collectDefaultMetrics({ register });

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

// --- FUNCIÓN AUXILIAR PARA LEER EL JSON ---
const getEventsData = () => {
  try {
    const filePath = path.join(__dirname, "data", "events.json");
    const rawData = fs.readFileSync(filePath, "utf-8");
    return JSON.parse(rawData);
  } catch (error) {
    return [];
  }
};

// --- ENDPOINT 1: GET /events (Devuelve todos los eventos) ---
app.get("/events", (req, res) => {
  const events = getEventsData();
  res.status(200).json(events);
});

// --- ENDPOINT 2: GET /events/{id} (Devuelve los detalles de un evento específico)[cite: 3] ---
app.get("/events/:id", (req, res) => {
  const eventId = parseInt(req.params.id, 10);
  const events = getEventsData();
  const event = events.find(e => e.id === eventId);

  if (event) {
    res.status(200).json(event);
  } else {
    res.status(404).json({ error: "Evento no encontrado" });
  }
});

app.listen(port, () => {
  console.log(`Server listening on port ${port}`);
});
