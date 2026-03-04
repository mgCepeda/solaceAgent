"""
test_publish.py
---------------
Publishes test queries to app/query/<session_id> → q.user_query.
Also listens on app/response/test-001 to see the final answer.

Usage:
    python test_publish.py
    python test_publish.py --query "cuántas reservas hay en total" --session test-sql
    python test_publish.py --query "explica la política de cancelación" --session test-rag
"""

import os
import sys
import json
import time
import argparse
import logging
from dotenv import load_dotenv

from solace.messaging.messaging_service import MessagingService
from solace.messaging.resources.queue import Queue
from solace.messaging.resources.topic import Topic
from solace.messaging.resources.topic_subscription import TopicSubscription
from solace.messaging.config.retry_strategy import RetryStrategy
from solace.messaging.receiver.message_receiver import MessageHandler
from solace.messaging.publisher.persistent_message_publisher import MessagePublishReceiptListener

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [TEST] %(levelname)s %(message)s")
log = logging.getLogger(__name__)

BROKER_PROPS = {
    "solace.messaging.transport.host": os.getenv("SOLACE_HOST"),
    "solace.messaging.service.vpn-name": os.getenv("SOLACE_VPN"),
    "solace.messaging.authentication.scheme.basic.username": os.getenv("SOLACE_USERNAME"),
    "solace.messaging.authentication.scheme.basic.password": os.getenv("SOLACE_PASSWORD"),
    "solace.messaging.tls.trust-store-path": "/etc/ssl/certs",
}

# ── Default test queries ──────────────────────────────────────────────────────
TEST_CASES = [
    {"query": "cuántas reservas hay en total?",       "session_id": "test-001"},
    {"query": "explica la política de cancelación",   "session_id": "test-002"},
    {"query": "suma del precio total de todas las reservas", "session_id": "test-003"},
    {"query": "qué habitaciones incluye el desayuno?", "session_id": "test-004"},
]


class PrintReceiptListener(MessagePublishReceiptListener):
    def on_publish_receipt(self, publish_receipt):
        log.info("✔ ACK for published message")


class ResponseHandler(MessageHandler):
    def on_message(self, message):
        payload = message.get_payload_as_string() or ""
        try:
            data = json.loads(payload)
            print("\n" + "═" * 60)
            print(f"  Session : {data.get('session_id')}")
            print(f"  Agent   : {data.get('agent', '?').upper()}")
            print(f"  Query   : {data.get('query', '')}")
            print(f"  Answer  :\n{data.get('answer', '')}")
            print("═" * 60 + "\n")
        except json.JSONDecodeError:
            print(f"\nResponse (raw): {payload}\n")


def publish_query(messaging_service, publisher, query: str, session_id: str):
    payload = json.dumps({"query": query, "session_id": session_id})
    topic = f"app/query/{session_id}"
    msg = (
        messaging_service.message_builder()
        .with_application_message_id(f"test-{int(time.time()*1000)}")
        .build(payload)
    )
    publisher.publish(message=msg, destination=Topic.of(topic))
    log.info("▶ Published to '%s': %s", topic, query)


def main():
    parser = argparse.ArgumentParser(description="Publish test queries to Solace router")
    parser.add_argument("--query", help="Single query text")
    parser.add_argument("--session", default="test-001", help="Session ID")
    parser.add_argument("--all", action="store_true", help="Run all default test cases")
    parser.add_argument("--listen", action="store_true", default=True,
                        help="Listen for responses on app/response/>")
    args = parser.parse_args()

    log.info("Connecting…")
    messaging_service = (
        MessagingService.builder()
        .from_properties(BROKER_PROPS)
        .with_reconnection_retry_strategy(RetryStrategy.parametrized_retry(20, 3))
        .build()
    )
    messaging_service.connect()
    log.info("Connected ✔")

    publisher = messaging_service.create_persistent_message_publisher_builder().build()
    publisher.start()
    publisher.set_message_publish_receipt_listener(PrintReceiptListener())

    # ── Optional: Direct subscriber for responses ─────────────────────────────
    if args.listen:
        direct_receiver = (
            messaging_service.create_direct_message_receiver_builder()
            .with_subscriptions([TopicSubscription.of("app/response/>")])
            .build()
        )
        direct_receiver.start()
        direct_receiver.receive_async(ResponseHandler())
        log.info("Listening for responses on app/response/> …")

    # ── Publish ───────────────────────────────────────────────────────────────
    if args.query:
        publish_query(messaging_service, publisher, args.query, args.session)
    elif args.all or not args.query:
        for case in TEST_CASES:
            publish_query(messaging_service, publisher, case["query"], case["session_id"])
            time.sleep(0.5)

    log.info("Waiting for responses (10 s)… Ctrl+C to exit sooner")
    try:
        time.sleep(10)
    except KeyboardInterrupt:
        pass

    publisher.terminate()
    if args.listen:
        direct_receiver.terminate()
    messaging_service.disconnect()
    log.info("Done.")


if __name__ == "__main__":
    main()
