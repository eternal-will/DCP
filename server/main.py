# main.py

import asyncio
import uvicorn
from server import app


async def main():
    config = uvicorn.Config(app=app, host="0.0.0.0", port=9675, reload=True)
    server = uvicorn.Server(config)
    await server.serve()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Server shut down by user.")
