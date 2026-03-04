"""
sql_agent.py
------------
Consumes messages from q.sql_request, executes a mock SQL query
(replace SQLite mock with your real DB connection), and publishes
the answer to app/response/<session_id> → q.final_response.
"""

import os
import json
import time
import sqlite3
import logging
from dotenv import load_dotenv

from solace.messaging.messaging_service import MessagingService
from solace.messaging.resources.queue import Queue
from solace.messaging.resources.topic import Topic
from solace.messaging.config.retry_strategy import RetryStrategy
from solace.messaging.receiver.message_receiver import MessageHandler
from solace.messaging.publisher.persistent_message_publisher import MessagePublishReceiptListener

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [SQL] %(levelname)s %(message)s")
log = logging.getLogger(__name__)

BROKER_PROPS = {
    "solace.messaging.transport.host": os.getenv("SOLACE_HOST"),
    "solace.messaging.service.vpn-name": os.getenv("SOLACE_VPN"),
    "solace.messaging.authentication.scheme.basic.username": os.getenv("SOLACE_USERNAME"),
    "solace.messaging.authentication.scheme.basic.password": os.getenv("SOLACE_PASSWORD"),
    "solace.messaging.tls.trust-store-path": "/etc/ssl/certs",
}

DB_PATH = os.getenv("SQLITE_DB", ":memory:")  # replace with real DB path or connection string


# ── Mock SQLite DB (seed once per process) ────────────────────────────────────
def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    _seed_demo_data(conn)
    return conn


def _seed_demo_data(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS reservas (
            id INTEGER PRIMARY KEY,
            hotel TEXT,
            fecha TEXT,
            habitaciones INTEGER,
            precio_total REAL
        );
        INSERT OR IGNORE INTO reservas VALUES
            (1, 'Hotel Sol', '2026-03-01', 5, 1500.00),
            (2, 'Hotel Luna', '2026-03-02', 3, 900.50),
            (3, 'Hotel Sol', '2026-03-03', 7, 2100.00),
            (4, 'Hotel Mar', '2026-03-04', 2, 600.00),
            (5, 'Hotel Luna', '2026-03-05', 4, 1200.75);
    """)
    conn.commit()


def run_mock_sql(query_text: str) -> dict:
    """
    Simple keyword-based SQL dispatcher (mock).
    Replace this with a Text-to-SQL model (e.g., LangChain SQL Agent) for production.
    """
    conn = get_db()
    cursor = conn.cursor()
    q = query_text.lower()

    if any(k in q for k in ("total", "sum", "suma")):
        cursor.execute("SELECT SUM(precio_total) as total FROM reservas")
        row = cursor.fetchone()
        return {"sql": "SELECT SUM(precio_total) FROM reservas", "result": dict(row)}

    elif any(k in q for k in ("cuantos", "cuántos", "count", "how many")):
        cursor.execute("SELECT COUNT(*) as total FROM reservas")
        row = cursor.fetchone()
        return {"sql": "SELECT COUNT(*) FROM reservas", "result": dict(row)}

    elif any(k in q for k in ("hotel sol", "hotel luna", "hotel mar")):
        hotel = next(h for h in ("Hotel Sol", "Hotel Luna", "Hotel Mar") if h.lower() in q)
        cursor.execute("SELECT * FROM reservas WHERE hotel=?", (hotel,))
        rows = [dict(r) for r in cursor.fetchall()]
        return {"sql": f"SELECT * FROM reservas WHERE hotel='{hotel}'", "result": rows}

    else:
        cursor.execute("SELECT * FROM reservas LIMIT 5")
        rows = [dict(r) for r in cursor.fetchall()]
        return {"sql": "SELECT * FROM reservas LIMIT 5", "result": rows}


# ── Receipt listener ──────────────────────────────────────────────────────────
class PublishReceiptListener(MessagePublishReceiptListener):
    def on_publish_receipt(self, publish_receipt):
        if publish_receipt.user_context:
            log.info("✔ ACK: %s", publish_receipt.user_context)


# ── Message handler ───────────────────────────────────────────────────────────
class SqlHandler(MessageHandler):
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
            log.info("Processing SQL query [%s]: %s", session_id, query[:80])

            sql_result = run_mock_sql(query)
            answer = (
                f"[SQL MOCK] Consulta: '{query}'\n"
                f"SQL ejecutado: {sql_result['sql']}\n"
                f"Resultado: {json.dumps(sql_result['result'], ensure_ascii=False, indent=2)}"
            )

            response = json.dumps({
                "session_id": session_id,
                "agent": "sql",
                "query": query,
                "answer": answer,
                "sql_executed": sql_result["sql"],
                "raw_result": sql_result["result"],
            })

            target_topic = f"app/response/{session_id}"
            outbound_msg = (
                self.messaging_service.message_builder()
                .with_application_message_id(f"sql-{int(time.time()*1000)}")
                .build(response)
            )
            self.publisher.publish(message=outbound_msg, destination=Topic.of(target_topic))
            log.info("▶ Response sent to '%s'", target_topic)
            if self.receiver:
                self.receiver.ack(message)

        except Exception as exc:
            log.error("Error in SQL handler: %s", exc, exc_info=True)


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

    sql_handler = SqlHandler(publisher, messaging_service)
    queue = Queue.durable_non_exclusive_queue("q.sql_request")
    receiver = (
        messaging_service.create_persistent_message_receiver_builder()
        .build(queue)
    )
    receiver.start()
    sql_handler.receiver = receiver
    receiver.receive_async(sql_handler)

    log.info("SQL agent listening on q.sql_request … (Ctrl+C to stop)")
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
