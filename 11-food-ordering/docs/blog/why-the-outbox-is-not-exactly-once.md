# Why the outbox is not exactly-once

*Notes from building a five-service food ordering system and killing it with `docker kill` until it stopped charging people twice.*

The transactional outbox is often described as the pattern that "guarantees exactly-once delivery" between a database and a message broker. It does not. It guarantees something narrower and more useful, and the gap between the two is exactly where money gets charged twice.

This post walks through that gap using a concrete system: an order service that orchestrates payment, restaurant and courier services over Kafka, with a real (well, simulated) bank behind the payment service. Every claim below is backed by a test that kills real processes with SIGKILL.

## The problem the outbox actually solves

When a restaurant rejects an order, the order service has to do two things:

1. Mark the order `CANCELLED` in its own Postgres database.
2. Tell the payment service to release the hold on the customer's card (`ReleasePayment`).

These are two different systems with no shared transaction. Whichever you do first, a crash in between leaves the world inconsistent:

- **Database first, then Kafka:** the order is cancelled, the message is never sent, and the customer's money stays on hold forever.
- **Kafka first, then database:** the hold is released, but the order still looks like it is waiting for the restaurant.

This is the *dual write* problem. The outbox fixes it by not writing to Kafka at all during the business transaction. The message goes into an `outbox` table, in the **same** database transaction as the state change:

```java
@Transactional
public void onRestaurantRejected(UUID orderId) {
    if (orders.transition(orderId, AWAITING_RESTAURANT, CANCELLED) == 1) {
        outbox.add("payment.commands", orderId, new ReleasePayment(orderId));
        announceCancelled(orderId, RESTAURANT_REJECTED);
    }
}
```

Either both rows commit or neither does. A separate relay polls the table, sends unsent rows to Kafka, and stamps them as published:

```java
for (OutboxEvent event : outbox.findTop100ByPublishedAtIsNullOrderByCreatedAtAsc()) {
    kafka.send(toRecord(event)).join();   // wait for Kafka's ack
    event.markPublished();
    outbox.save(event);
}
```

That is the whole guarantee: **the state change and the intent to send a message are atomic.** If the order is cancelled, a `ReleasePayment` will eventually be sent, no matter when the service dies.

Notice what the guarantee does *not* say: it says "will be sent", not "will be sent once".

## Where the duplicates come from

Look at the relay again. It sends, waits for the ack, and *then* stamps the row. If the process dies after Kafka acknowledged the message but before the stamp commits, the row is still unpublished. When the service comes back, the relay sends it again.

You cannot reorder those two steps to fix this. Stamp first and send second, and a crash in between loses the message, which is the problem the outbox was supposed to solve. The outbox chooses **at-least-once** on purpose, because a duplicate can be detected and a lost message cannot.

And the relay is only the first source of repeats. Counting every boundary in the system, I found five:

| Boundary | How a repeat happens |
|---|---|
| Client → order service | The app taps "Place order", the order is written, the response is lost, the app retries. |
| Outbox relay → Kafka | The relay crashes between Kafka's ack and stamping the row. |
| Kafka → consumer | The consumer does its work, then crashes before committing its offset; Kafka redelivers. During a rebalance, two instances can even process the same message *at the same time*. |
| Payment service → bank | The bank call times out. The money may or may not be on hold. The only safe move is to ask again. |
| Background jobs → bank | After a crash, a recovery job retries every payment whose outcome was unknown. |

The outbox only covers the second row, and it covers it by *creating* duplicates rather than preventing them.

## "But Kafka has exactly-once"

It does, within a narrow scope. Kafka's idempotent producer stops a single producer session from writing the same record twice because of its own network retries. Kafka transactions let a consume-transform-produce loop commit its output records and its input offsets atomically.

Both are **Kafka to Kafka**. The moment a consumer writes to Postgres or calls a bank over HTTP, that side effect is outside Kafka's transaction. The relay above is also outside it: the duplicate comes from *our* crash between *our* ack handling and *our* database write, not from anything Kafka can see. A new producer session after a restart is, as far as the broker is concerned, a new producer sending a new record.

## What "effectively once" actually takes

Exactly-once delivery is not something you can buy from a component. What you can build is **at-least-once delivery plus an idempotent effect at every boundary**. In this system, each row of the table above got its own mechanism:

**Consumers: an inbox in the same transaction as the work.** Before handling a message, each listener records it in a `processed_messages` table, inside the same transaction as the business change. If the work rolls back, so does the record, and the redelivered message is processed again; if the work commits, the redelivery is recognized and skipped.

The key matters. I used `messageType:orderId` (for example `CapturePayment:7f3c...`) rather than a random event id. A random id identifies a *message*; if the same business event is ever re-published with a fresh id (a manual replay, a bug upstream), the inbox would happily process it again. A key derived from the business fact recognizes it regardless of which envelope it arrived in.

**State changes: conditional updates.** Every transition is `UPDATE ... SET status = 'CANCELLED' WHERE id = ? AND status = 'AWAITING_RESTAURANT'`. If one row changed, this transaction won and writes its follow-up messages. If zero rows changed, someone else got there first (a late restaurant reply, a timeout job), and this transaction does nothing. The database decides the race, not application code.

**The bank: an idempotency key derived from the order.** Every authorization request carries `Idempotency-Key: authorize-<orderId>`. The bank treats a second request with the same key as the same operation and returns the first result.

The key *must* be derived, not random. The retry often comes from a different process than the first attempt: a payment service that was restarted, or the recovery job. That process has no memory of a random key generated before the crash. To prove it, one system test makes the bank perform the hold but freeze its reply, kills the payment service mid-call, restarts it, and counts holds at the bank. With the derived key: one hold. Change the key to a random UUID and the same test produces two.

**The client: a key from the app, scoped to the customer.** Everything above derives from the order id. But the order id is created by the very request the client might retry. If `POST /orders` is retried after a lost response, the server mints a new order with a new id, and every downstream mechanism sees a brand-new order. Two orders, two holds, all of them "correctly" idempotent.

So the outermost boundary needs its own key, generated by the app once per tap and reused on every retry, stored with the order under a unique constraint on `(customer_id, idempotency_key)`.

## Check-then-write loses races

The natural implementation of every one of these mechanisms is "look it up; if it's not there, do the work and save it". That works for retries that arrive one after another. It fails for duplicates that arrive at the same time: both requests look, both see nothing, both do the work.

The order idempotency test fires two requests with the same key simultaneously, twenty times. With only the lookup, it created two orders on the very first round. With the unique constraint in place, the second insert fails, its whole transaction rolls back (no order, no payment command), and the server returns the winner's order. The lookup is just the fast path; **the constraint is the guard.** The same is true of the inbox, whose primary key stops two consumers processing the same message concurrently.

A related trap: a retry with the same key but a *different* body. If the customer adds a drink to the cart and the app reuses the old key, silently returning the first order means the drink vanishes without an error. The server stores a fingerprint of the request (a hash of customer, restaurant, expected total and sorted lines) and answers a mismatch with `422`. A changed cart is a new tap and needs a new key.

## The other half: the outbox forgets

There is a second sense in which "the outbox guarantees delivery" overstates things. The relay stamps the row as soon as Kafka acknowledges the write. From that moment, the outbox has forgotten the message; its survival is entirely Kafka's responsibility.

With a single broker and replication factor 1, as in my test setup, losing that broker's disk loses the message, and nothing upstream will resend it. In production that means replication factor 3, `acks=all`, and `min.insync.replicas=2`, so that an ack means "written to at least two brokers", and a broker that has fallen behind cannot quietly accept writes alone.

Even my crash tests have a blind spot here. `docker kill` delivers SIGKILL to a process; the operating system and its page cache survive. That proves recovery from a *process* crash. It says nothing about a *machine* crash, where data that was acknowledged but not yet fsynced can disappear.

## How I convinced myself

Unit tests with fake neighbours could not support the claim "any service or the broker can die at any moment and nobody is charged twice". So the system tests run the five services as real containers alongside Postgres and Kafka, kill them with SIGKILL, and restart the same container (disk intact).

The chaos test places 24 orders with mixed scenarios (delivered, rejected, restaurant never answers, bank never answers) while six random kills happen, at least one of them Kafka. Afterwards an external auditor reads every service's database. There is no cross-database join, so it matches the rows itself and checks invariants like "a cancelled order holds no money" and "a delivered order was charged". Because the system is only *eventually* consistent, a single read can raise false alarms; the test asserts that violations reach zero within a bound derived from the longest timeout chain, and that the bank saw at most one hold per order.

All randomness comes from one seed, generated before the test starts and printed in the log. That paid off on one of the first runs. An order that should have been delivered was cancelled. Rerunning the same seed reproduced it. The cause was not in my code: a consumer killed with SIGKILL cannot say goodbye to its group, so Kafka waited the default 45-second session timeout before reassigning its partitions. The restarted restaurant service got its partitions about 80 seconds later, and the 90-second restaurant deadline expired one second after the ticket opened. The saga behaved exactly as designed, and no invariant broke; the customer simply did not get their food. Shortening the session timeout fixed it. The real lesson: **a saga's timeouts have to be longer than the infrastructure's worst recovery time.**

## Takeaways

- The outbox makes *state change + intent to publish* atomic. It delivers **at least once**, by design.
- Kafka's exactly-once covers Kafka-to-Kafka. Database writes and HTTP calls in your consumers are outside it.
- "Effectively once" means an idempotent effect at **every** boundary: client, relay, consumer, external API, recovery jobs.
- Idempotency keys must be **derivable** by whoever retries, including a process that just restarted. Random keys fail exactly when you need them.
- "Check, then write" loses concurrent races. Let a unique constraint have the final word.
- After the ack, durability belongs to the broker's replication settings, not to the outbox.
- If you want to know whether any of this works, kill real processes, and make the chaos reproducible.
