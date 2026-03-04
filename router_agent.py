"""
router_agent.py
---------------
Consumes messages from q.user_query, classifies the intent (RAG vs SQL),
and routes them to the appropriate downstream queue:
  - router/rag/<session_id>   → q.rag_request
  - router/sql/<session_id>   → q.sql_request
"""

import os
import json
import time
import logging
import re
from dotenv import load_dotenv

from solace.messaging.messaging_service import MessagingService
from solace.messaging.resources.queue import Queue
from solace.messaging.resources.topic import Topic
from solace.messaging.config.retry_strategy import RetryStrategy
from solace.messaging.receiver.message_receiver import MessageHandler
from solace.messaging.publisher.persistent_message_publisher import MessagePublishReceiptListener

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [ROUTER] %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ── Broker connection properties ────────────────────────────────────────────
BROKER_PROPS = {
    "solace.messaging.transport.host": os.getenv("SOLACE_HOST"),
    "solace.messaging.service.vpn-name": os.getenv("SOLACE_VPN"),
    "solace.messaging.authentication.scheme.basic.username": os.getenv("SOLACE_USERNAME"),
    "solace.messaging.authentication.scheme.basic.password": os.getenv("SOLACE_PASSWORD"),
    "solace.messaging.tls.trust-store-path": "/etc/ssl/certs",
}

# ── Intent classification ────────────────────────────────────────────────────
SQL_KEYWORDS = re.compile(
    r"\b(cuantos|cuántos|total|suma|promedio|media|máximo|mínimo|count|sum|average|"
    r"how many|list all|show me|número|numero|cantidad|precio|coste|cost|revenue|"
    r"ventas|bookings|reservas|registros|records|tabla|table|fecha|date|rango|range)\b",
    re.IGNORECASE,
)

RAG_KEYWORDS = re.compile(
    r"\b(qué es|que es|explica|explícame|describe|cómo funciona|como funciona|"
    r"política|politica|norma|regla|procedure|policy|documentación|documentacion|"
    r"what is|explain|how does|tell me about|describe)\b",
    re.IGNORECASE,
)


def classify_intent(text: str) -> str:
    """Returns 'sql' or 'rag' based on keyword heuristics."""
    sql_score = len(SQL_KEYWORDS.findall(text))
    rag_score = len(RAG_KEYWORDS.findall(text))
    log.info("Intent scores → RAG: %d  SQL: %d  | text: '%s'", rag_score, sql_score, text[:80])
    return "sql" if sql_score > rag_score else "rag"


# ── Receipt listener (ACK logging) ──────────────────────────────────────────
class PublishReceiptListener(MessagePublishReceiptListener):
    def on_publish_receipt(self, publish_receipt):
        if publish_receipt.user_context:
            log.info("✔ ACK received for topic: %s", publish_receipt.user_context)


# ── Main message handler ─────────────────────────────────────────────────────
class RouterHandler(MessageHandler):
    def __init__(self, publisher, messaging_service):
        self.publisher = publisher
        self.messaging_service = messaging_service
        self.receiver = None  # set after receiver creation

    def on_message(self, message):
        try:
            payload_str = message.get_payload_as_string() or ""
            # Support both plain text and JSON payloads
            try:
                payload = json.loads(payload_str)
                query_text = payload.get("query", payload_str)
                session_id = payload.get("session_id", "default")
            except json.JSONDecodeError:
                query_text = payload_str
                session_id = "default"

            intent = classify_intent(query_text)
            target_topic = f"router/{intent}/{session_id}"

            out_payload = json.dumps({
                "query": query_text,
                "session_id": session_id,
                "intent": intent,
                "source_topic": message.get_destination_name(),
            })

            outbound_msg = (
                self.messaging_service.message_builder()
                .with_application_message_id(f"router-{int(time.time()*1000)}")
                .build(out_payload)
            )
            self.publisher.publish(message=outbound_msg, destination=Topic.of(target_topic))
            log.info("▶ Routed to '%s': %s", target_topic, query_text[:60])
            if self.receiver:
                self.receiver.ack(message)

        except Exception as exc:
            log.error("Error processing message: %s", exc, exc_info=True)


# ── Entry point ──────────────────────────────────────────────────────────────
def main():
    log.info("Connecting to Solace broker…")
    messaging_service = (
        MessagingService.builder()
        .from_properties(BROKER_PROPS)
        .with_reconnection_retry_strategy(RetryStrategy.parametrized_retry(20, 3))
        .build()
    )
    messaging_service.connect()
    log.info("Connected ✔")

    # Persistent publisher
    publisher = (
        messaging_service.create_persistent_message_publisher_builder()
        .build()
    )
    publisher.start()
    publisher.set_message_publish_receipt_listener(PublishReceiptListener())

    # Persistent receiver on q.user_query
    queue = Queue.durable_non_exclusive_queue("q.user_query")
    handler = RouterHandler(publisher, messaging_service)
    receiver = (
        messaging_service.create_persistent_message_receiver_builder()
        .build(queue)
    )
    receiver.start()
    handler.receiver = receiver
    receiver.receive_async(handler)

    log.info("Router listening on q.user_query … (Ctrl+C to stop)")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Shutting down…")
    finally:
        receiver.terminate()
        publisher.terminate()
        messaging_service.disconnect()
        log.info("Disconnected.")


if __name__ == "__main__":
    main()
