# System architecture

```mermaid
flowchart LR
  Client[Order JSON upload] -->|orders/*.json| S3[(Amazon S3)]
  S3 -->|Object Created event| EB[Amazon EventBridge rule]
  EB --> O[Standard order workflow]
  O --> Load[Load + validate + idempotency claim]
  Load --> P{Parallel checks}
  P --> C[Customer eligibility Lambda]
  P --> M[Map: product price and stock per line]
  C --> E[Combine eligibility and stock]
  M --> E
  E --> Q{Eligible and available?}
  Q -->|No| Reject[Persist rejection]
  Q -->|Yes| Price[Calculate total and snapshot prices]
  Price --> Pay[Simulated payment with retry]
  Pay --> Inv[Atomic DynamoDB inventory transaction]
  Inv -->|Failure| Refund[Simulated payment compensation]
  Inv -->|Success| Confirm[Persist confirmation]
  Refund --> Reject
  Confirm --> Notify[Simulated notification]
  Reject --> Notify
  Notify -->|Failure caught| Done[Complete without repeating payment]
  Notify --> Done
  O <--> DB[(DynamoDB)]
  Sch[EventBridge Scheduler: every 5 min] --> R[Standard reporting workflow]
  R --> Report[Read order records and summarize last 24h]
  Report --> DB
  Report -->|reports/*.json| S3
  O -. execution logs .-> CW[CloudWatch Logs]
  R -. execution logs .-> CW
```

## Data flow

1. The S3 bucket has EventBridge notifications enabled. The rule matches only object-created events for keys matching `orders/*.json`; output reports use `reports/` and cannot start the order workflow.
2. The order workflow reads the object and checks its structure. It conditionally creates an `Orders` item using `orderId` as the idempotency key.
3. Customer eligibility and a Map over all order lines run in parallel. Each product read gets current price and stock from DynamoDB.
4. The workflow calculates the amount using the retrieved prices, writes purchase-time snapshots, and invokes the simulated payment function. A temporary payment error is retried by Step Functions.
5. After payment, one DynamoDB transaction decrements each product and writes a ledger marker for each order line. A conditional stock failure cancels the whole transaction and leads to simulated refund compensation.
6. Confirmation or rejection is persisted before a best-effort notification. Notification errors are caught and do not re-enter the payment path.
7. EventBridge Scheduler starts the reporting workflow every five minutes. The workflow summarizes the last 24 hours and writes JSON to the same bucket under `reports/`.

## DynamoDB model

| Table | Partition key | Sort key | Purpose |
| --- | --- | --- | --- |
| `Customers` | `customerId` | — | Name and eligibility status |
| `Products` | `productId` | — | Name, current unit price, available quantity |
| `Orders` | `orderId` | — | Idempotency claim, status, customer, final total, timestamps, payment attempt count |
| `OrderItems` | `orderId` | `productId` | Quantity and purchase-time unit price/line total |
| `InventoryLedger` | `orderId` | `productId` | Idempotency record for atomic inventory deductions |

Tables use on-demand billing. Products, customers, and completed order price snapshots are read from persistent storage; no in-memory or hardcoded catalog is used by the application.

## Lambda responsibilities

`app.py` has separate Lambda handlers for S3 order load, structural validation, idempotency claim, customer check, per-item product check, check aggregation, pricing, snapshot persistence, payment, inventory transaction, confirmation, rejection, refund compensation, notification, and reporting. SAM deploys each handler as an independent function.
