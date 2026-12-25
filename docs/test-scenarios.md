# Test scenarios and evidence

Upload each input to the deployed bucket under `orders/`. The rule starts executions automatically. Verify the order row, order item snapshots, product stock, Step Functions execution, and report objects in AWS. Save actual results and screenshots or execution links here after running the scenarios.

| ID | Input | Expected result | Check |
| --- | --- | --- | --- |
| T1 | `samples/orders/T1-valid-order.json` | Confirmed; two item snapshots; inventory decremented once | `Orders`, `OrderItems`, `Products` |
| T2 | `samples/orders/T2-invalid-order.json` | Rejected with a positive-quantity validation reason; no payment | `Orders.status`, execution path |
| T3 | `samples/orders/T3-insufficient-stock.json` | Rejected before payment; stock unchanged | `Orders`, `Products` |
| T4 | `samples/orders/T4-blocked-customer.json` | Rejected before payment; stock unchanged | `Orders`, `Products` |
| T5 | `samples/orders/T5-multiple-products.json` | Both items priced and processed; discount applies above $500 and express adds $15 | `OrderItems`, `Orders.totalAmount` |
| T6 | `samples/orders/T6-temporary-payment.json` | First payment invocation errors; Step Functions retries and confirms on the next invocation | Execution retry history, `paymentAttempts` |
| T7 | `samples/orders/T7-permanent-payment.json` | Payment is rejected without inventory deduction | Execution catch, `Orders`, `Products` |
| T8 | `samples/orders/T8-duplicate-order.json` | Duplicate execution ends without a second payment or stock deduction | `Orders.paymentAttempts`, `Products`, ledger |
| T9 | `samples/orders/T9-inventory-update.json` | Successful order decrements product stock by requested quantity | `Products`, `InventoryLedger` |
| T10 | `samples/orders/T10-price-snapshot.json` | Complete the order, change current P200 price, then confirm stored order/item prices are unchanged | `Orders.totalAmount`, `OrderItems.unitPrice` |
| T11 | EventBridge Scheduler | Runs automatically at the configured interval and writes a summary JSON object | Scheduler status, report workflow, S3 `reports/` |

For notification failure handling, upload an otherwise valid order that includes `"notificationScenario": "FAIL"`. The order result should stay persisted and the execution should finish through `NotificationFailureHandled` without invoking payment again.

Do not claim these scenarios passed until they have been run against the deployed stack. Add date, AWS region, execution ARN, and actual outcome when recording results.
