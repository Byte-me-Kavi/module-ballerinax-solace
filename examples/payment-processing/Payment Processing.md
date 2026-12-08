# Payment Processing

This example demonstrates negative acknowledgement (`nack`): the difference between rejecting a message outright and requeuing it for another attempt.

A `payment_publisher` sends payments to a `payments` queue, including one with an invalid (negative) amount - simulating bad data from an upstream system - and one that the `payment_worker` treats as hitting a transient downstream outage on its first delivery. The worker is a `solace:Listener` service with `ackMode: solace:CLIENT_ACK`. For the invalid payment it calls `caller->nack(message, requeue = false)`, which rejects the message instead of having it redelivered - retrying bad data would never make it valid - so the broker moves it to the `payments` queue's dead message queue. That needs a broker that lets the queue decide: the message VPN's `allowDmqEligibleEndpointOverrideEnabled` set to `true` (the default only on new installations of broker 10.25.10 and later) and the `payments` queue's `respectDmqEligibleEnabled` set to `false`, both of which the prerequisites below configure. Otherwise the broker honours the publisher's DMQ-eligible flag and discards the rejected payment, since the publisher does not mark payments as DMQ-eligible. For the payment simulating a transient failure the worker calls `caller->nack(message, requeue = true)` instead, so the broker redelivers it; the worker succeeds on that redelivered attempt (detected via `message.redelivered`).

This shows how `nack`'s `requeue` flag lets a service distinguish "this will never succeed, stop retrying" from "this might succeed if tried again" - a distinction plain acknowledgement (or leaving a message unacknowledged, as in the [Order Fulfillment](../order-fulfillment/Order%20Fulfillment.md) example) can't express.

## Prerequisites

Start a local Solace broker and provision the queues used by these examples (see the [examples README](../README.md#prerequisites)):

```bash
docker compose -f ../docker-compose.yaml up -d
```

Then configure the dead message queue. This setup needs broker 10.25.10 or later and permission to change the message VPN; without it, `PAY-2` is discarded instead of moved to `#DEAD_MSG_QUEUE`. Let the message VPN's queues, rather than the publisher's DMQ-eligible flag, decide whether a rejected message reaches the dead message queue:

```bash
curl --fail -X PATCH -u admin:admin -H 'Content-Type: application/json' \
  http://localhost:8080/SEMP/v2/config/msgVpns/default \
  -d '{"allowDmqEligibleEndpointOverrideEnabled":true}'
```

Create the dead message queue `#DEAD_MSG_QUEUE`:

```bash
curl --fail -X POST -u admin:admin -H 'Content-Type: application/json' \
  http://localhost:8080/SEMP/v2/config/msgVpns/default/queues \
  -d '{"queueName":"#DEAD_MSG_QUEUE","accessType":"exclusive","permission":"delete","ingressEnabled":true,"egressEnabled":true}'
```

Assign it to the `payments` queue, and make that queue ignore the publisher's DMQ-eligible flag:

```bash
curl --fail -X PATCH -u admin:admin -H 'Content-Type: application/json' \
  http://localhost:8080/SEMP/v2/config/msgVpns/default/queues/payments \
  -d '{"deadMsgQueue":"#DEAD_MSG_QUEUE","respectDmqEligibleEnabled":false}'
```

With Solace Cloud, make the same changes from the broker console: enable `allowDmqEligibleEndpointOverrideEnabled` on the message VPN, create `#DEAD_MSG_QUEUE`, and set the `payments` queue's dead message queue to it with `respectDmqEligibleEnabled` disabled. If your service does not let you change the message VPN setting, `PAY-2` is discarded.

## Running the Example

Run the publisher first to submit the payments:

```bash
cd payment_publisher
bal run
```

Then run the worker:

```bash
cd payment_worker
bal run
```

Expected log output: `PAY-1` is processed immediately. `PAY-2` is rejected with a warning and never seen again by the worker (moved to `#DEAD_MSG_QUEUE`, given the setup above). `PAY-3` logs a "simulating a transient downstream failure" warning on its first delivery, then is processed successfully once redelivered (`redelivered=true`). The worker keeps running afterwards - press Ctrl+C to stop it.
