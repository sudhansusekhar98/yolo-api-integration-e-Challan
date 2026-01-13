import asyncio
import aio_pika
import base64
import json
import logging

from core.service import ViolationDetectionService
from config import config

logger = logging.getLogger(__name__)


class RMQConsumer:
    def __init__(self):
        self.running = False
        self.task = None
        self.queue_name = config.RMQ_DEFAULT_QUEUE
        self.service = ViolationDetectionService()

    async def start(self, queue_name: str | None = None):
        """Starts the RMQ consumer in background."""
        if self.running:
            return False  # already running

        self.queue_name = queue_name or config.RMQ_DEFAULT_QUEUE
        self.running = True

        # Make sure YOLO + DB are initialized
        await self.service.initialize()

        self.task = asyncio.create_task(self._consume_loop())
        logger.info(f"RMQ consumer started on queue={self.queue_name}")
        return True

    async def stop(self):
        """Stops the consumer."""
        self.running = False
        if self.task:
            self.task.cancel()
        logger.info("RMQ consumer stopped")
        return True

    async def _consume_loop(self):
        """Background consumer loop."""
        connection = await aio_pika.connect_robust(
            host=config.RMQ_HOST,
            login=config.RMQ_USER,
            password=config.RMQ_PASSWORD
        )

        channel = await connection.channel()
        await channel.set_qos(prefetch_count=50)

        queue = await channel.declare_queue(self.queue_name, durable=True)

        async with queue.iterator() as q:
            async for message in q:
                if not self.running:
                    break

                await message.ack()

                try:
                    raw = message.body.decode("utf-8", errors="ignore")
                    payload = json.loads(raw)

                    raw_xml = payload.get("rawXml")
                    if not raw_xml:
                        continue

                    # Attempt base64 decode
                    try:
                        decoded = base64.b64decode(raw_xml)
                        if b"<" in decoded:
                            raw_xml = decoded.decode("utf-8")
                    except:
                        pass

                    await self.service.process_xml_content(raw_xml)

                except Exception as e:
                    logger.error(f"RMQ processing error: {e}")

        await connection.close()
        logger.info("RMQ consumer connection closed")
