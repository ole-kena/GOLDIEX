GOLDIE V3.2.1 — RENDER BACKEND DIAGNOSTIC PATCH

Purpose
- Adds a JSON homepage at GET /
- Keeps GET /health
- Adds GET /__routes to show all registered API routes
- Adds version marker 3.2.1-diagnostic
- Preserves the existing MT5 journal and Intelligence API routes

IMPORTANT DEPLOYMENT NOTE
Upload/replace the backend files in the GitHub repository root, where Render runs:
  main.py
  intelligence.py
  requirements.txt

Do not upload this ZIP as a nested ZIP and expect Render to execute its contents.
The files must be extracted into the repository root (or configure Render Root Directory
if your backend files are intentionally in a subfolder).

Render settings:
Build Command: pip install -r requirements.txt
Start Command: uvicorn main:app --host 0.0.0.0 --port $PORT

After deployment, test:
  https://YOUR-SERVICE.onrender.com/
  https://YOUR-SERVICE.onrender.com/health
  https://YOUR-SERVICE.onrender.com/__routes

Expected /health response includes version "3.2.1-diagnostic" and status "ok".
The intelligence data collectors and live forecasts are NOT included in this diagnostic patch.
