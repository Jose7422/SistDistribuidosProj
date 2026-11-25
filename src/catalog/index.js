const express = require("express");
const fs = require("fs");
const path = require("path");

const app = express();
const port = parseInt(process.env.PORT ?? "3010", 10);

const client = require("prom-client");

const register = new client.Registry();

client.collectDefaultMetrics({ register });

//CORRECCIÓN CON NOMBRES Y ETIQUETAS EXIGIDAS
const catalogRequestsTotal = new client.Counter({
  name: "catalog_requests_total",
  help: "Total peticiones en Catalog",
  labelNames: ["endpoint", "http_status"],
  registers: [register],
});

const catalogRequestDuration = new client.Histogram({
  name: "catalog_request_duration_seconds",
  help: "Duracion de peticiones en Catalog",
  registers: [register],
});

//FUNCIÓN AUXILIAR PARA LEER JSON
const getEventsData = () => {
  try {
    const filePath = path.join(__dirname, "data", "events.json");
    const rawData = fs.readFileSync(filePath, "utf-8");
    return JSON.parse(rawData);
  } catch (error) {
    return [];
  }
};

//ENDPOINT 1: GET /events
app.get("/events", (req, res) => {
  const endTimer = catalogRequestDuration.startTimer();
  const events = getEventsData();
  catalogRequestsTotal.labels({ endpoint: "/events", http_status: "200" }).inc();
  endTimer();
  res.status(200).json(events);
});

//ENDPOINT 2: GET /events/{id}
app.get("/events/:id", (req, res) => {
  const endTimer = catalogRequestDuration.startTimer();
  const eventId = parseInt(req.params.id, 10);
  const events = getEventsData();
  const event = events.find(e => e.id === eventId);

  if (event) {
    catalogRequestsTotal.labels({ endpoint: "/events/{id}", http_status: "200" }).inc();
    endTimer();
    res.status(200).json(event);
  } else {
    catalogRequestsTotal.labels({ endpoint: "/events/{id}", http_status: "404" }).inc();
    endTimer();
    res.status(404).json({ error: "Evento no encontrado" });
  }
});

//ENDPOINT 3: GET /metrics
app.get("/metrics", async (_req, res) => {
  res.set("Content-Type", register.contentType);
  res.end(await register.metrics());
});

app.listen(port, () => {
  console.log(`Server listening on port ${port}`);
});
