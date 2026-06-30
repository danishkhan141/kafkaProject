const baseUrl = process.env.ORDER_SERVICE_URL ?? "http://localhost:3000";

const sampleOrders = [
  {
    customerId: "cust-1001",
    items: [
      { sku: "LAPTOP", quantity: 1, unitPrice: 1200 },
      { sku: "MOUSE", quantity: 1, unitPrice: 25 }
    ],
    payment: { method: "card" }
  },
  {
    customerId: "cust-1002",
    items: [
      { sku: "PHONE", quantity: 2, unitPrice: 700 }
    ],
    payment: { method: "card" }
  },
  {
    customerId: "cust-1003",
    items: [
      { sku: "LAPTOP", quantity: 20, unitPrice: 1200 }
    ],
    payment: { method: "card" }
  },
  {
    customerId: "cust-1004",
    items: [
      { sku: "KEYBOARD", quantity: 1, unitPrice: 80 }
    ],
    payment: { method: "card", shouldFail: true }
  }
];

for (const [index, order] of sampleOrders.entries()) {
  const response = await fetch(`${baseUrl}/orders`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Idempotency-Key": `sample-order-${index + 1}`
    },
    body: JSON.stringify(order)
  });

  const body = await response.json();
  console.log(JSON.stringify({ status: response.status, body }, null, 2));
}

