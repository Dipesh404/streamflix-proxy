import os
import mimetypes
from aiohttp import web
from pyrogram import Client

# Environment Variables (set these in Render.com or Hugging Face Spaces)
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
BIN_CHANNEL = int(os.environ["BIN_CHANNEL"])
PORT = int(os.environ.get("PORT", 8080))

CHUNK_SIZE = 1024 * 1024  # 1 MB chunks for smooth seeking

app_client = Client(
    "stream_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
)


def cors_headers():
    return {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
        "Access-Control-Allow-Headers": "Range, Content-Type",
        "Access-Control-Expose-Headers": "Content-Range, Accept-Ranges, Content-Length",
    }


async def health(request):
    return web.json_response({"status": "ok"}, headers=cors_headers())


async def stream_video(request):
    # Handle CORS preflight request
    if request.method == "OPTIONS":
        return web.Response(status=204, headers=cors_headers())

    try:
        message_id = int(request.match_info["message_id"])
    except ValueError:
        return web.Response(status=400, text="Invalid message_id", headers=cors_headers())

    try:
        msg = await app_client.get_messages(BIN_CHANNEL, message_id)
        if not msg or not (msg.video or msg.document):
            return web.Response(status=404, text="Video not found", headers=cors_headers())

        media = msg.video or msg.document
        file_size = media.file_size
        mime_type = getattr(media, "mime_type", None) or mimetypes.guess_type(
            getattr(media, "file_name", "video.mp4")
        )[0] or "video/mp4"

        range_header = request.headers.get("Range")
        if range_header:
            try:
                range_val = range_header.strip().replace("bytes=", "")
                parts = range_val.split("-")
                start = int(parts[0]) if parts[0] else 0
                end = int(parts[1]) if len(parts) > 1 and parts[1] else file_size - 1
            except ValueError:
                return web.Response(status=416, headers=cors_headers())

            if start >= file_size or end >= file_size or start > end:
                return web.Response(
                    status=416,
                    headers={**cors_headers(), "Content-Range": f"bytes */{file_size}"},
                )
            status = 206
        else:
            start = 0
            end = file_size - 1
            status = 200

        content_length = end - start + 1
        headers = {
            **cors_headers(),
            "Content-Type": mime_type,
            "Accept-Ranges": "bytes",
            "Content-Length": str(content_length),
            "Content-Range": f"bytes {start}-{end}/{file_size}",
            "Content-Disposition": "inline",
        }

        response = web.StreamResponse(status=status, headers=headers)
        await response.prepare(request)

        if request.method == "HEAD":
            return response

        offset_chunks = start // CHUNK_SIZE
        skip_bytes = start % CHUNK_SIZE
        bytes_remaining = content_length

        async for chunk in app_client.stream_media(msg, offset=offset_chunks):
            if skip_bytes:
                chunk = chunk[skip_bytes:]
                skip_bytes = 0
            if len(chunk) > bytes_remaining:
                chunk = chunk[:bytes_remaining]
            try:
                await response.write(chunk)
            except (ConnectionResetError, BrokenPipeError):
                break
            bytes_remaining -= len(chunk)
            if bytes_remaining <= 0:
                break

        await response.write_eof()
        return response
    except Exception as e:
        return web.Response(
            status=500,
            text=f"Proxy Error: {type(e).__name__}: {e}",
            headers=cors_headers(),
        )


async def on_startup(app):
    await app_client.start()


async def on_cleanup(app):
    await app_client.stop()


def create_app():
    app = web.Application()
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    app.router.add_get("/stream/{message_id}", stream_video)
    app.router.add_route("OPTIONS", "/stream/{message_id}", stream_video)
    return app


if __name__ == "__main__":
    web.run_app(create_app(), host="0.0.0.0", port=PORT)
