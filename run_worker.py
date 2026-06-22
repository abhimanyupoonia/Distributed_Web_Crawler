import asyncio
import socket
from workers.worker import CrawlWorker

async def main():
    hostname = socket.gethostname()
    worker_id = f"worker-{hostname}"
    worker = CrawlWorker(worker_id=worker_id)
    try:
        await worker.start()
    except KeyboardInterrupt:
        pass

if __name__ == "__main__":
    asyncio.run(main())