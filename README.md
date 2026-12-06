# Creater Work YT API V1

Lightweight, production-ready, API-only REST service built with **FastAPI** and **Python** for **Vercel**.

- No frontend / HTML pages
- No database / Firebase
- SSRF protection, safe redirect checks, strict timeouts, and rate limiting
- Official metadata handling for YouTube & Vimeo; verified direct download metadata for permitted public video files

---

## Endpoints

### `GET /api/url?url=VIDEO_URL`

Validates a video URL, checks source download permissions, retrieves available metadata, and returns authorized direct media download details when permitted.

#### Query Parameters

| Parameter | Required | Description |
| :--- | :--- | :--- |
| `url` | Yes | Public `http://` or `https://` video URL |

#### Example Request

```bash
curl "https://creater-work-yt-api-v1.vercel.app/api/url?url=https://commondatastorage.googleapis.com/gtv-videos-bucket/sample/BigBuckBunny.mp4"
