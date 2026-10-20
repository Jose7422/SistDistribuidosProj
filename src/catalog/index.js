const express = require("express");

const app = express();
const port = parseInt(process.env.PORT ?? "3010", 10);

app.get("/catalog", (req, res) => {
  res.json({ message: "Hello World" });
});

app.listen(port, () => {
  console.log(`Server listening on port ${port}`);
});