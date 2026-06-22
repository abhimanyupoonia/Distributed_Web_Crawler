import uvicorn
import os

if __name__ == "__main__":
    os.environ["REDIS_URL"] = ""
    os.environ["DATABASE_URL"] = "sqlite+aiosqlite:///./crawler.db"
    
    print("==========================================================")
    print("   🚀 STARTING DISTRIBUTED CRAWLER (STANDALONE MODE) 🚀")
    print("==========================================================")
    print(" - Database : SQLite (Local file: ./crawler.db)")
    print(" - Queue    : asyncio.PriorityQueue (In-Memory)")
    print(" - Locks    : Memory Domain Rate-Limiter Clock")
    print(" - UI Access: http://127.0.0.1:8000")
    print("==========================================================")
    
    uvicorn.run("api.main:app", host="127.0.0.1", port=8000, reload=False)