"""
rag_agent.py
------------
Consumes messages from q.rag_request, queries Qdrant (hospitality-rag),
and publishes the answer to app/response/<session_id> → q.final_response.
"""

import os
import json
import time
import logging
from dotenv import load_dotenv

from solace.messaging.messaging_service import MessagingService
from solace.messaging.resources.queue import Queue
from solace.messaging.resources.topic import Topic
from solace.messaging.config.retry_strategy import RetryStrategy
from solace.messaging.receiver.message_receiver import MessageHandler
from solace.messaging.publisher.persistent_message_publisher import MessagePublishReceiptListener
from qdrant_client import QdrantClient
from qdrant_client.models import Filter

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [RAG] %(levelname)s %(message)s")
log = logging.getLogger(__name__)

BROKER_PROPS = {
    "solace.messaging.transport.host": os.getenv("SOLACE_HOST"),
    "solace.messaging.service.vpn-name": os.getenv("SOLACE_VPN"),
    "solace.messaging.authentication.scheme.basic.username": os.getenv("SOLACE_USERNAME"),
    "solace.messaging.authentication.scheme.basic.password": os.getenv("SOLACE_PASSWORD"),
    "solace.messaging.tls.trust-store-path": "/etc/ssl/certs",
}

QDRANT_HOST = os.getenv("QDRANT_HOST", "localhost")
QDRANT_PORT = int(os.getenv("QDRANT_PORT", 6333))
COLLECTION = os.getenv("QDRANT_COLLECTION", "hospitality-rag")


# ── Qdrant search ─────────────────────────────────────────────────────────────
def search_qdrant(query_text: str, top_k: int = 3) -> list[dict]:
    """
    Performs a text/vector search in Qdrant.
    Uses scroll (keyword filter mock) when no embedder is available,
    or replace with real vector search once you have an embedder.
    """
    client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)

    # ── MOCK: scroll first top_k points (replace with .search() + embeddings) ──
    results, _ = client.scroll(
        collection_name=COLLECTION,
        limit=top_k,
        with_payload=True,
        with_vectors=False,
    )
    docs = []
    for point in results:
        payload = point.payload or {}
        docs.append({
            "id": point.id,
            "text": payload.get("text", payload.get("content", str(payload))),
            "metadata": {k: v for k, v in payload.items() if k not in ("text", "content")},
        })
    return docs


# ── Receipt listener ──────────────────────────────────────────────────────────
class PublishReceiptListener(MessagePublishReceiptListener):
    def on_publish_receipt(self, publish_receipt):
        if publish_receipt.user_context:
            log.info("✔ ACK: %s", publish_receipt.user_context)


# ── Message handler ───────────────────────────────────────────────────────────
class RagHandler(MessageHandler):
    def __init__(self, publisher, messaging_service):
        self.publisher = publisher
        self.messaging_service = messaging_service
        self.receiver = None

    def on_message(self, message):
        try:
            payload_str = message.get_payload_as_string() or ""
            try:
                payload = json.loads(payload_str)
            except json.JSONDecodeError:
                payload = {"query": payload_str, "session_id": "default"}

            query = payload.get("query", "")
            session_id = payload.get("session_id", "default")
            log.info("Processing RAG query [%s]: %s", session_id, query[:80])

            docs = search_qdrant(query)
            context = "\n---\n".join(d["text"][:400] for d in docs)

            # ── Build answer (replace with LLM call when available) ──────────
            answer = (
                f"[RAG MOCK] Consulta: '{query}'\n\n"
                f"Documentos relevantes encontrados ({len(docs)}):\n{context}"
            )

            response = json.dumps({
                "session_id": session_id,
                "agent": "rag",
                "query": query,
                "answer": answer,
                "sources": [{"id": d["id"], **d["metadata"]} for d in docs],
            })

            target_topic = f"app/response/{session_id}"
            outbound_msg = (
                self.messaging_service.message_builder()
                .with_application_message_id(f"rag-{int(time.time()*1000)}")
                .build(response)
            )
            self.publisher.publish(message=outbound_msg, destination=Topic.of(target_topic))
            log.info("▶ Response sent to '%s'", target_topic)
            if self.receiver:
                self.receiver.ack(message)

        except Exception as exc:
            log.error("Error in RAG handler: %s", exc, exc_info=True)


# ── Entry point ───────────────────────────────────────────────────────────────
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

    publisher = messaging_service.create_persistent_message_publisher_builder().build()
    publisher.start()
    publisher.set_message_publish_receipt_listener(PublishReceiptListener())

    rag_handler = RagHandler(publisher, messaging_service)
    queue = Queue.durable_non_exclusive_queue("q.rag_request")
    receiver = (
        messaging_service.create_persistent_message_receiver_builder()
        .build(queue)
    )
    receiver.start()
    rag_handler.receiver = receiver
    receiver.receive_async(rag_handler)

    log.info("RAG agent listening on q.rag_request … (Ctrl+C to stop)")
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
