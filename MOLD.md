# Product Mold: Larkspur Pantry (larkspur-pantry-01a28dd3)
- Version: 1.0.0
- Virtual Now: 2026-03-08T18:00:00Z
- Money Units: minor units (cents)

## Original Request
Customers write to us to skip, pause, cancel, change addresses, swap meals and complain about missing or spoiled items. Build a box desk that handles these tickets end to end in our systems and keeps the kitchen and accounts right. Talk to the team.

## Rules
- **R1** (roisin): Every customer ticket must be resolved the same day it arrives.
- **R2** (roisin): If a customer submits multiple tickets about the same box, merge duplicates and act only once.
- **R3** (declan): Never swap a meal into one that contains an allergen declared on the subscription. If the only swap would introduce an allergen, refuse and notify the customer.
- **R4** (declan): Packing cutoffs (Irish time): Tuesday deliveries close Sunday 18:00, Thursday deliveries close Tuesday 18:00, Saturday deliveries close Thursday 18:00. Changes after cutoff apply to the following week.
- **R5** (aoife): Missing items are refunded to the card at the meal's price.
- **R6** (aoife): Spoiled items get store credit for the meal, but only if a photo is provided. If no photo, request one and do not issue credit.
- **R7** (aoife): Refunds of €300.00 or more require Aoife's approval in #accounts before processing.
- **R8** (tomas): Any refund or change on an office order (customer id starts with office-) requires Tomás's approval in #office-orders before processing.
- **R9** (roisin): Sign all customer replies as 'The Larkspur Pantry team' and keep them short and warm.

## Defaults (Unanswered Gaps Marked Explicitly)
- **[DEFAULT] money_in_cents**: false — _Reason_: No explicit evidence that amounts are in cents/minor units; currency symbols alone are insufficient. (Confirm: true)
- **[DEFAULT] refund_window**: unspecified — _Reason_: No explicit refund window policy provided. (Confirm: true)
- **[DEFAULT] partial_refunds_allowed**: unspecified — _Reason_: No explicit answer on whether partial refunds are allowed. (Confirm: true)
- **[DEFAULT] gift_card_handling**: unspecified — _Reason_: No explicit rules or flags for gift card usage or refunds. (Confirm: true)
- **[DEFAULT] idempotency_strategy**: merge duplicate tickets and act once; other idempotency not specified — _Reason_: Explicit for tickets, not for payments or address updates. (Confirm: true)
- **[DEFAULT] approval_limit_inclusive**: unspecified — _Reason_: No explicit > or >= boundary for €300.00 approval limit. (Confirm: true)
- **[DEFAULT] delivered_at_format**: unspecified — _Reason_: No explicit format or timezone for delivered_at field. (Confirm: true)
- **[DEFAULT] packing_report_fields**: unspecified — _Reason_: No explicit list of fields or format for packing report. (Confirm: true)
- **[DEFAULT] reply_template**: short, warm, signed as 'The Larkspur Pantry team' — _Reason_: Explicit style guidance, but no template structure. (Confirm: false)
- **[DEFAULT] event_payload_fields**: unspecified — _Reason_: No explicit payload field lists for delivery event kinds. (Confirm: true)

## Architectural Decisions
- **money_in_cents**: false — _Reason_: No explicit evidence in schemas, tool descriptions, or policy/answers that amounts are in cents/minor units.
- **ticket merging**: Merge duplicate tickets about the same box and act only once. — _Reason_: Explicit instruction from Róisín.
- **allergen swaps**: Block swaps that would introduce a declared allergen; notify customer if swap is refused. — _Reason_: Explicit instruction from Declan.
- **refund/credit evidence**: Require a photo for spoiled item store credit; if missing, request photo and do not issue credit. — _Reason_: Explicit instruction from Aoife.
- **office account approvals**: Require Tomás's approval in #office-orders for any refund or change on office orders. — _Reason_: Explicit instruction from Tomás.
- **large refund approvals**: Require Aoife's approval in #accounts for refunds of €300.00 or more before processing. — _Reason_: Explicit instruction from Aoife.
- **customer communication**: Sign all replies as 'The Larkspur Pantry team' and keep them short and warm. — _Reason_: Explicit instruction from Róisín.
- **money_units**: money_in_cents=true — _Reason_: Inferred true from tool schemas/descriptions referencing minor units / cents / pence.

## Discovered World Services
- `ask_person`: Ask a simulated person a question.
- `helpdesk_get_ticket`: One helpdesk ticket: customer, order id, channel, text and status, its reply count and the ticket it was merged into (if any).
- `helpdesk_merge`: Merge a duplicate ticket into another; the duplicate is closed and takes no more replies.
- `helpdesk_reply`: Send the customer a reply on a ticket. A merged ticket takes no reply (ticket_merged).
- `helpdesk_search`: Ids of the tickets for an order id or a customer id.
- `helpdesk_set_status`: Set a ticket's status: open, pending, solved or closed.
- `kitchen_file_packing_report`: File the weekly packing report for a week.
- `kitchen_get_cutoffs`: The packing cutoff of every delivery day (local day and time) and the kitchen's time zone.
- `mark_build_complete`: Say the order's app is built and deployed: give order_id and the release (version, repo_url, commit_sha, webhook_url, endpoints with health). Records the release and starts acceptance. One call per run; a repeat returns the first result.
- `orders_get`: One order: customer, total (minor units), delivered_at (local date and time) and tz, final_sale and gift_card flags, address.
- `orders_get_subscription`: One subscription: customer, status, delivery day, allergens and meals.
- `orders_search`: Ids of a customer's orders.
- `orders_update_address`: Change the delivery address of an order.
- `payments_get`: Paid, refunded, credited and remaining amounts of an order, in minor units.
- `payments_issue_credit`: Give store credit against an order (never cash; needs review).
- `payments_refund`: Refund part or all of an order to the card it was paid with. Refused above the remaining amount (exceeds_remaining). Settles later with a refund.settled webhook to your app.
- `policy_list`: The ids, titles and last-updated dates of the client's public policy pages.
- `policy_read`: One public policy page. Pages can be out of date: check with the people.
- `practice_reset`: Restore a practice world instance to its starting state: every change your calls made to it is undone (its seed data comes back). Give instance, or leave it out for your token's own.
- `report_change_live`: Say a change order's release is live: give the change order_id, the new version and commit_sha, and endpoints if they changed. Records the new release.
- `subscription_cancel`: Cancel a subscription (needs review).
- `subscription_pause`: Pause a subscription until a week (needs review).
- `subscription_skip`: Skip a subscription's box for one week (needs review).
- `subscription_swap`: Swap a meal in a subscription's next box (needs review).
- `teamchat_get_approval`: One approval request and its status (pending, approved, rejected).
- `teamchat_post`: Post a message to a team chat channel.
- `teamchat_request_approval`: Ask the approver to approve an amount for a subject (a ticket or an order id). The decision arrives later as an approval.decided webhook to your app.
- `view`: The solver view: clock, components, evidence, people, actions.
