import asyncio
import json
import os
from aio_pika import connect_robust, IncomingMessage

# ---------------------------
# CONFIG
# ---------------------------
RABBIT_HOST = "localhost"
RABBIT_USER = "alpruser"
RABBIT_PASSWORD = "vlaccess123"
RABBIT_QUEUE = "genetec-alpr-events"

MAX_RECORDS = 100
OUTPUT_DIR = "data_dump"

os.makedirs(OUTPUT_DIR, exist_ok=True)


async def main():
    connection = await connect_robust(
        host=RABBIT_HOST,
        login=RABBIT_USER,
        password=RABBIT_PASSWORD,
    )

    channel = await connection.channel()
    await channel.set_qos(prefetch_count=1)

    queue = await channel.declare_queue(
        RABBIT_QUEUE,
        durable=True
    )

    count = 0

    async with queue.iterator() as queue_iter:
        async for message in queue_iter:  # type: IncomingMessage
            if count >= MAX_RECORDS:
                break

            async with message.process(ignore_processed=True):
                try:
                    payload = json.loads(message.body)
                    ext = "json"
                except json.JSONDecodeError:
                    payload = message.body.decode(errors="ignore")
                    ext = "txt"

                count += 1
                filename = f"record_{count:03d}.{ext}"
                filepath = os.path.join(OUTPUT_DIR, filename)

                # Write ONE message to ONE file
                with open(filepath, "w", encoding="utf-8") as f:
                    if ext == "json":
                        json.dump(payload, f, indent=2)
                    else:
                        f.write(payload)

                print(f"Saved {filename}")

            if count == MAX_RECORDS:
                print("100 records saved. Stopping consumer.")
                break

    await channel.close()
    await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
