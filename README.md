# Travel Buddy Finder

A two-page interactive **3D Earth Travel Companion Network** built with **Three.js + Vanilla HTML/CSS/JS** on the frontend and **Flask + SQLite** on the backend.

## Features
- **2D Animated Welcome Landing & Quick Trip Q&A**:
  - Opens to an illustrated 2D animated travel scene asking *"Are you searching for a companion to travel?"*
  - Interactive 3-step Trip Q&A (origin city, destination city, and preferred travel vibe) that launches your personalized 3D flight path on the globe.
- **Interactive 3D Satellite Earth**:
  - Real-time Three.js 3D Earth with NASA Blue Marble imagery, topology bump map, drifting cloud layer, and atmospheric halo over a light-mode spatial gradient mesh background.
  - Clickable city pins and spherical great-circle flight arcs connecting destinations, plus an animated 3D airplane flying from your starting city to any selected traveler's destination.
- **Authentication, Compatibility & In-App Chat**:
  - **Log In / Sign Up** with Email & Mobile OTP verification, live camera / photo upload, and `localStorage` session persistence.
  - **Compatibility Scoring** (`GET /api/match/<user_id>`) combining destination proximity, travel style, date overlap, and age.
  - **Login-Gated Connections & Trip Chat**: Connect with travelers, accept or decline pending requests, and chat directly inside the app (`GET/POST /api/messages`) with real-time Server-Sent Events (`/api/stream`).
- **Safety Centre**: Pre-meetup safety tips and user reporting (`POST /api/reports`), with private contact/emergency fields stripped from public endpoints.

## Project Structure
```
.
├── travel_buddy_finder.html  # Frontend (2-page 2D landing + 3D Earth app)
├── backend.py                # Flask API, SSE stream, SQLite persistence
├── requirements.txt          # Flask, Flask-Cors, gunicorn
├── Procfile                  # Render / Gunicorn start command
└── README.md
```
