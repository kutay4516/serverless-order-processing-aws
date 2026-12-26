# Serverless Order Processing with AWS Workflows

SE 4458 — Software for Large Scale Systems, Assignment 3  
Assignment Variant: A

## Overview

This project implements event-driven order processing and scheduled reporting with AWS Step Functions, Lambda, EventBridge, EventBridge Scheduler, S3, and DynamoDB. Uploading a JSON order file to `orders/` in S3 starts the order workflow automatically. A five-minute EventBridge Scheduler schedule starts a separate reporting workflow that summarizes the last 24 hours and stores a JSON report in S3.

The AWS SAM template is [template.yaml](template.yaml). The architecture and data flow are in [docs/system-architecture.md](docs/system-architecture.md).

Deployed Lambda handlers use the Boto3 SDK included with the managed Python 3.11 runtime. `database/requirements.txt` is only for running the local seed loader.

## Repository layout

```text
database/             DynamoDB seed data and loader
docs/                 Architecture and test evidence notes
samples/orders/       Test order input files
src/lambdas/app.py    Independent Lambda handlers
src/workflows/        Amazon States Language workflow definitions
template.yaml         AWS SAM and CloudFormation deployment
```

## Architecture and workflow descriptions

The [architecture document](docs/system-architecture.md) has the student-created architecture diagram, data flow, table model, and Lambda responsibilities.

### Order processing workflow

1. EventBridge starts a Standard Step Functions execution with the S3 bucket and object key.
2. Lambda loads the order and checks the required fields, item quantities, and delivery type.
3. A conditional DynamoDB write claims the order ID. A later upload with the same ID finishes as a duplicate without charging or decrementing stock again.
4. A Parallel state checks customer eligibility and runs a Map state over order items to read current product prices and availability.
5. A Choice state rejects ineligible customers or unavailable items. Valid orders get a purchase-time price snapshot, a 10% discount when subtotal is above $500, and a $15 express delivery charge.
6. Payment is simulated. Step Functions retries a temporary payment error; a permanent payment error is caught and the order is rejected.
7. After payment succeeds, one DynamoDB transaction conditionally decrements every product and writes inventory ledger markers. If stock changed since the check and the transaction fails, the workflow runs simulated refund compensation and rejects the order.
8. The order result is persisted before customer notification. Notification errors are caught on a path that does not repeat payment or inventory work.

### Scheduled reporting workflow

EventBridge Scheduler starts a Standard workflow every five minutes for the assignment demonstration. It reads order records whose final processing timestamp falls within the last 24 hours, counts confirmed and rejected orders, totals confirmed revenue, and writes the summary JSON under `reports/` in the S3 bucket.

## Database design and selection

DynamoDB is used because its managed, on-demand tables fit independent Lambda access and scale without database connection management. The product update uses conditional writes in a DynamoDB transaction, so concurrent orders cannot reduce stock below zero and all lines in one order commit together or not at all.

| Table | Keys | Stored information |
| --- | --- | --- |
| `Customers` | `customerId` | Name and boolean `eligible` |
| `Products` | `productId` | Name, decimal `unitPrice`, integer `availableQuantity` |
| `Orders` | `orderId` | Customer, status, total, timestamps, payment attempts, payment reference or rejection reason |
| `OrderItems` | `orderId` + `productId` | Quantity, purchase-time unit price, and line total |
| `InventoryLedger` | `orderId` + `productId` | Idempotency marker for each stock deduction |

Order files and reports are stored in S3. The S3 bucket is not used as the primary database.

## Business assumptions and design decisions

| Scenario or ambiguity | Decision | Reason | Implementation | Limitation or consequence |
| --- | --- | --- | --- | --- |
| What makes an order structurally valid? | Require a non-empty order ID and customer ID, at least one item, unique product IDs, positive integer quantities, and `STANDARD` or `EXPRESS` delivery. Payment method is optional for the simulator. | Reject malformed input before querying products or invoking payment. | `validate_order` Lambda and T2 fixture. | More payment methods or delivery types need validation and pricing updates. |
| When is inventory changed? | After payment succeeds. The entire order's product changes are one conditional transaction. | Do not reserve stock for rejected or unpaid orders; enforce stock at commit time. | `update_inventory` updates products and writes ledger markers in one transaction. | One order is limited to 50 distinct product lines by DynamoDB transaction limits in this implementation. |
| What is a temporary versus permanent payment failure? | Temporary errors occur once and then recover; permanent errors never recover during that execution. | Make Step Functions retry behavior visible in the demo without a real payment provider. | `paymentScenario` values `TEMPORARY_FAILURE_ONCE` and `PERMANENT_FAILURE`; Step Functions retries only the named transient error and service errors. | This is a deterministic simulator, not a payment integration. |
| What if payment succeeds but inventory commit fails? | Simulate a refund, then persist a rejected order. | Avoid leaving a successful charge for an order that could not obtain stock. | Inventory Task Catch transitions through `CompensatePayment`. | Refund is simulated; real processors require a durable compensation and reconciliation design. |
| How are duplicate uploads identified? | `orderId` is globally unique and is the idempotency key. | A stable business ID blocks repeated payment and stock deductions. | Conditional `Orders` put plus per-line `InventoryLedger` transaction markers. | A claimed order left in `PROCESSING` after an unrecoverable infrastructure crash needs operator review; this starter does not expire or reclaim claims. A different payload reusing an existing order ID is treated as a duplicate. |
| What if notification fails? | Keep the stored order result and finish the workflow after recording the notification error. | Notification is not a reason to charge or decrement inventory again. | Notification Task Catch routes to `NotificationFailureHandled`; use `notificationScenario: FAIL` to demonstrate. | Notifications are simulated and are not delivered to a real channel. |
| What does the report cover? | The rolling 24 hours before each report run, timestamps in UTC. | Simple, unambiguous demo period with no local-time daylight-saving issues. | Scheduler passes `periodHours: 24`; report has start/end and generation timestamps. | Consecutive five-minute reports overlap; this is intentional for the demo. |
| What if the reporting period has no orders? | Write a report with zero counts and zero revenue. | A report run should still leave evidence that the schedule executed. | `generate_report` initializes all totals to zero and always writes an S3 object. | None for the assignment demo. |
| What if two orders buy the last unit? | Both can pass the read check, but only one conditional inventory transaction can commit. | The database must decide against current stock, not a stale read. | `availableQuantity >= requested quantity` condition in a transaction. | The losing order is compensated after its simulated payment succeeds. |
| How are prices preserved? | Snapshot unit price and computed total before payment. | Later catalog price changes must not rewrite completed purchase amounts. | `OrderItems` stores unit price and line total; `Orders` stores total, discount, and delivery charge. | Tax is not modeled because the assignment does not require it. |
| Why one S3 bucket? | Store incoming files under `orders/` and reports under `reports/`. | Keep the demo simple while preventing report objects from triggering order processing. | EventBridge rule matches `orders/*.json` only. | A production system may separate buckets and retention policies. |
| Why Standard Step Functions? | Use Standard workflows for auditable, durable executions and visible execution history. | The assignment requires explanation and demonstration of retry, parallel, Map, and failure paths. | Both workflow resources declare `Type: STANDARD` and send execution logs to CloudWatch Logs. | Standard executions have higher per-transition pricing than Express; check current regional pricing before a production deployment. |

## Architecture and scalability questions

### Workflow selection

Standard workflows were selected because order processing needs durable, inspectable executions and the demo needs to show individual state transitions, retries, and catches. The expected class workload is modest and order workflows do not require very high event throughput. Express could reduce cost at high volume for short executions, but its execution history and delivery model would change the operational design. Compare the current regional pricing before selecting a production tier.

### Database selection and concurrent calls

DynamoDB avoids opening database connections from bursty Lambda workers. On-demand billing handles changing traffic without provisioned capacity planning. Product checks are reads; the final conditional transaction protects stock when concurrent workflows race. The account still has service quotas and hot-key limits, which should be measured and managed for production load.

### Parallel and sequential operations

Customer eligibility and the per-item product reads are independent, so the workflow runs them in a Parallel state; the product list uses Map. Pricing depends on those reads. Payment follows validation and price snapshot persistence. Inventory must follow successful payment. Confirmation follows inventory. Notification follows persistence and can fail independently without restarting payment.

### 100,000 orders per hour and SQS

The design would need quota checks for EventBridge starts, Step Functions state transitions, Lambda concurrency, and DynamoDB request rates. The report's table scan would become a major bottleneck and should be replaced with a time-indexed access pattern or streaming/aggregation design. An SQS buffer between S3/EventBridge and workflow starts could smooth bursts, apply controlled concurrency, and provide a dead-letter queue for failed deliveries. It adds queue consumers, visibility-timeout tuning, and duplicate-delivery handling.

### Consistency and reliability

If two customers try to buy the final item, the conditional DynamoDB transaction lets only one decrement succeed. If payment succeeds first and inventory then fails, the workflow invokes compensation. Real payment systems need idempotent charge/refund APIs, reconciliation, and durable compensation state because a refund can itself fail. This project simulates payment and refund outcomes.

## Deployment and configuration

### Prerequisites

- An AWS account and a configured AWS CLI identity with permission to create SAM/CloudFormation, Lambda, Step Functions, EventBridge, EventBridge Scheduler, S3, DynamoDB, IAM, and CloudWatch resources.
- AWS SAM CLI and Python 3.11 for local builds and the seed loader.
- Choose an AWS region that supports the listed services.

Do not put access keys, passwords, or other credentials in this repository. Use the AWS CLI's normal credential configuration or an approved role.

### Deploy and seed

From the repository root, use a stack name in lowercase, for example `order-workflows`:

```powershell
sam build
sam deploy --guided --stack-name order-workflows --capabilities CAPABILITY_IAM
```

Accept the displayed changeset after checking the resources and region. The deployment creates a scheduled workflow that runs every five minutes. After deployment, get the bucket and table names from the CloudFormation stack Outputs. Then seed the demonstration records:

```powershell
python -m pip install -r database/requirements.txt
python database/seed_data.py --stack-name order-workflows --region <your-region>
```

`<your-region>` is a placeholder such as `eu-central-1`; use the same region as the deployment.

### Submit a sample order

Replace `<orders-bucket>` with the `OrdersBucketName` stack output:

```powershell
aws s3 cp samples/orders/T1-valid-order.json s3://<orders-bucket>/orders/T1-valid-order.json --region <your-region>
```

The S3 upload triggers EventBridge automatically. Do not start the order workflow manually for the event-driven demonstration. Check the order state machine execution, Lambda/Step Functions CloudWatch logs, DynamoDB items, and S3 report objects.

### Cost and cleanup

The reporting schedule is enabled and runs every five minutes to satisfy the demonstration requirement. Disable it after recording the demo. To remove the stack, first empty the S3 bucket (including object versions) and then delete the CloudFormation stack. DynamoDB point-in-time recovery is enabled for the assignment tables and can add cost; remove the stack after the assignment demonstration if the environment is no longer needed.

## Test scenarios

Inputs, expected outcomes, and evidence instructions are in [docs/test-scenarios.md](docs/test-scenarios.md). Actual results must be filled in after running each scenario in AWS. No scenario is marked passed in this starter repository.

## Known limitations

- Payment, refund, and customer notification are simulations.
- Reporting scans the Orders table and is intended for a small assignment dataset, not a large production history.
- Lambda functions share one deployment role for a compact class project; production IAM should scope each function to only its required tables and S3 actions.
- The order workflow accepts up to 50 unique product lines due to the two transaction operations per item.
- An unrecoverable failure after the idempotency claim can leave an order in `PROCESSING` or `PAYMENT_PENDING`; the README documents this recovery limitation, but no automatic lease/reconciliation worker is included.
- EventBridge and S3 may deliver duplicate events; the workflow's order ID gate and inventory ledger handle repeat submissions for the same order ID.
- No tax, shipping address, real payment provider, real notification provider, SQS buffering, or production reconciliation is implemented.
- Lambda uses Python 3.11 to match the local build environment. AWS currently lists its deprecation for June 30, 2027; move to Python 3.12 or later before maintaining this beyond the course timeline.

## Submission links

- GitHub repository: https://github.com/kutay4516/serverless-order-processing-aws
- Demonstration video: _add the accessible URL after recording the AWS demo_
