const express = require("express");
const client = require("prom-client");

const app = express();
app.use(express.json());

const port = Number(process.env.PORT ?? 3050);

// Protótipo em memória: os dados desaparecem se o processo reiniciar.
const inventoryByEvent = new Map();
const reservationsByOrder = new Map();

const register = new client.Registry();
client.collectDefaultMetrics({ register });

const inventoryRequestsTotal = new client.Counter({
  name: "inventory_requests_total",
  help: "Total de pedidos HTTP recebidos pelo Inventory",
  labelNames: ["method", "route", "http_status"],
  registers: [register],
});

const inventoryOperationsTotal = new client.Counter({
  name: "inventory_operations_total",
  help: "Operações de stock e reservas no Inventory",
  labelNames: ["operation", "outcome"],
  registers: [register],
});

const inventoryRequestDuration = new client.Histogram({
  name: "inventory_request_duration_seconds",
  help: "Duração dos pedidos HTTP no Inventory",
  labelNames: ["method", "route", "http_status"],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
  registers: [register],
});

function routeLabel(path) {
  if (path === "/inventory/stock") return "/inventory/stock";
  if (path === "/inventory/reserve") return "/inventory/reserve";
  if (path === "/inventory/release") return "/inventory/release";
  if (path.startsWith("/inventory/")) return "/inventory/:event_id";
  return "unmatched";
}

app.use((req, res, next) => {
  if (req.path === "/metrics") return next();

  const endTimer = inventoryRequestDuration.startTimer();

  res.on("finish", () => {
    const labels = {
      method: req.method,
      route: routeLabel(req.path),
      http_status: String(res.statusCode),
    };

    inventoryRequestsTotal.inc(labels);
    endTimer(labels);
  });

  next();
});

app.get("/metrics", async (_req, res) => {
  res.set("Content-Type", register.contentType);
  res.end(await register.metrics());
});

app.post("/inventory/stock", (req, res) => {
  const { event_id: eventId, total_tickets: totalTickets } = req.body ?? {};

  if (
    typeof eventId !== "string" ||
    eventId.trim() === "" ||
    !Number.isInteger(totalTickets) ||
    totalTickets < 0
  ) {
    inventoryOperationsTotal.labels({ operation: "stock", outcome: "invalid" }).inc();

    return res.status(400).json({
      error: "event_id e total_tickets inteiro não negativo são obrigatórios.",
    });
  }

  const current = inventoryByEvent.get(eventId);
  const alreadyReserved = current
    ? current.total_tickets - current.available_tickets
    : 0;

  if (totalTickets < alreadyReserved) {
    inventoryOperationsTotal.labels({ operation: "stock", outcome: "rejected" }).inc();

    return res.status(409).json({
      error: "Não se pode reduzir o stock abaixo dos bilhetes já reservados.",
    });
  }

  const inventory = {
    event_id: eventId,
    total_tickets: totalTickets,
    available_tickets: totalTickets - alreadyReserved,
  };

  inventoryByEvent.set(eventId, inventory);
  inventoryOperationsTotal.labels({ operation: "stock", outcome: "success" }).inc();

  return res.status(current ? 200 : 201).json(inventory);
});

app.get("/inventory/:event_id", (req, res) => {
  const inventory = inventoryByEvent.get(req.params.event_id);

  if (!inventory) {
    return res.status(404).json({ error: "Evento sem stock configurado." });
  }

  return res.json(inventory);
});

app.post("/inventory/reserve", (req, res) => {
  const {
    event_id: eventId,
    order_id: orderId,
    quantity,
  } = req.body ?? {};

  if (
    typeof eventId !== "string" ||
    eventId.trim() === "" ||
    typeof orderId !== "string" ||
    orderId.trim() === "" ||
    !Number.isInteger(quantity) ||
    quantity < 1 ||
    quantity > 4
  ) {
    inventoryOperationsTotal.labels({ operation: "reserve", outcome: "invalid" }).inc();

    return res.status(400).json({
      error: "event_id, order_id e quantity entre 1 e 4 são obrigatórios.",
    });
  }

  const key = `${eventId}:${orderId}`;
  const existingReservation = reservationsByOrder.get(key);

  // Uma repetição do mesmo pedido não pode decrementar stock outra vez.
  if (existingReservation) {
    if (existingReservation.status === "released") {
      return res.status(409).json({ error: "Esta reserva já foi libertada." });
    }

    return res.status(200).json({
      event_id: eventId,
      order_id: orderId,
      quantity: existingReservation.quantity,
      status: "RESERVED",
      idempotent: true,
    });
  }

  const inventory = inventoryByEvent.get(eventId);

  if (!inventory) {
    inventoryOperationsTotal.labels({ operation: "reserve", outcome: "not_found" }).inc();
    return res.status(404).json({ error: "Evento sem stock configurado." });
  }

  if (inventory.available_tickets < quantity) {
    inventoryOperationsTotal.labels({ operation: "reserve", outcome: "no_stock" }).inc();

    return res.status(409).json({
      error: "Stock insuficiente.",
      available_tickets: inventory.available_tickets,
    });
  }

  // Não coloques await entre verificar e decrementar o stock.
  inventory.available_tickets -= quantity;

  reservationsByOrder.set(key, {
    event_id: eventId,
    order_id: orderId,
    quantity,
    status: "reserved",
  });

  inventoryOperationsTotal.labels({ operation: "reserve", outcome: "success" }).inc();

  return res.status(200).json({
    event_id: eventId,
    order_id: orderId,
    quantity,
    available_tickets: inventory.available_tickets,
    status: "RESERVED",
  });
});

app.post("/inventory/release", (req, res) => {
  const {
    event_id: eventId,
    order_id: orderId,
  } = req.body ?? {};

  if (
    typeof eventId !== "string" ||
    eventId.trim() === "" ||
    typeof orderId !== "string" ||
    orderId.trim() === ""
  ) {
    inventoryOperationsTotal.labels({ operation: "release", outcome: "invalid" }).inc();
    return res.status(400).json({ error: "event_id e order_id são obrigatórios." });
  }

  const key = `${eventId}:${orderId}`;
  const reservation = reservationsByOrder.get(key);

  if (!reservation) {
    inventoryOperationsTotal.labels({ operation: "release", outcome: "not_found" }).inc();
    return res.status(404).json({ error: "Reserva não encontrada." });
  }

  // Repetir a compensação é seguro: não devolve stock duas vezes.
  if (reservation.status === "released") {
    return res.status(200).json({
      event_id: eventId,
      order_id: orderId,
      status: "RELEASED",
      idempotent: true,
    });
  }

  const inventory = inventoryByEvent.get(eventId);

  if (!inventory) {
    inventoryOperationsTotal.labels({ operation: "release", outcome: "not_found" }).inc();
    return res.status(404).json({ error: "Evento sem stock configurado." });
  }

  inventory.available_tickets = Math.min(
    inventory.total_tickets,
    inventory.available_tickets + reservation.quantity
  );

  reservation.status = "released";
  inventoryOperationsTotal.labels({ operation: "release", outcome: "success" }).inc();

  return res.status(200).json({
    event_id: eventId,
    order_id: orderId,
    released_tickets: reservation.quantity,
    available_tickets: inventory.available_tickets,
    status: "RELEASED",
  });
});

app.listen(port, () => {
  console.log(`Inventory service listening on port ${port}`);
});