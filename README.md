# Live Location Tracker

A real-time live location tracking application built with Express, Socket.IO, Kafka, and Leaflet.

The app lets authenticated users share their browser location, sends location updates through Socket.IO, publishes every update to Kafka, consumes those Kafka events for live broadcasting, and processes the same events for location history logging.

## Features

- OIDC/OAuth 2.0 login support with PKCE.
- Local demo login when OIDC environment variables are not configured.
- Only authenticated users can connect to the Socket.IO location flow.
- Socket connections are tied to the authenticated user session.
- Browser sends location updates at a configurable interval.
- Backend validates location payloads before publishing.
- Kafka is part of the actual event path, not just an installed dependency.
- Kafka producer publishes location events to `location-events`.
- Kafka consumer broadcasts live updates to connected users.
- Separate Kafka consumer simulates database/history persistence.
- Frontend displays users on a Leaflet/OpenStreetMap map.
- Markers update when new location events arrive.
- Basic handling for disconnects, invalid data, unavailable Kafka, and duplicate events.

## Architecture Flow

```text
User logs in
  -> Browser asks for location permission
  -> Browser sends location through Socket.IO
  -> Socket server validates authenticated user and payload
  -> Server publishes location event to Kafka
  -> Kafka broadcast consumer receives event
  -> Socket server broadcasts location update to connected users
  -> Kafka history consumer receives same event
  -> History processor stores/logs the event
  -> Frontend updates map markers
```

## Tech Stack

- Node.js
- Express
- Socket.IO
- KafkaJS
- Apache Kafka through Docker Compose
- Leaflet with OpenStreetMap tiles
- JOSE for OIDC ID token verification

## Project Structure

```text
.
|-- docker-compose.yml
|-- index.js
|-- package.json
|-- pnpm-lock.yaml
|-- public/
|   `-- index.html
`-- README.md
```

## Requirements

- Node.js 18 or newer
- npm or pnpm
- Docker Desktop

Docker Desktop must be running before Kafka can start.

## Installation

Install dependencies:

```powershell
npm install
```

or, if you prefer pnpm:

```powershell
pnpm install
```

## Run Locally

Start Kafka:

```powershell
npm run kafka:up
```

Start the backend:

```powershell
npm start
```

Open the app:

```text
http://localhost:8000
```

Expected backend output:

```text
Server running at http://localhost:8000
Kafka connected. Publishing and consuming topic "location-events" via localhost:9092
```

## Testing Live Location

1. Open `http://localhost:8000`.
2. Click `Log in`.
3. Click `Share location`.
4. Allow browser location permission.
5. Open the app in another browser or an incognito window.
6. Log in there too.
7. Share location from both windows.
8. Each user should appear in the connected users list.
9. Location markers should appear and move when new updates arrive.

If browser GPS times out on desktop, use Chrome DevTools:

1. Press `F12`.
2. Press `Ctrl + Shift + P`.
3. Search for `Sensors`.
4. Open `Show Sensors`.
5. Set a custom location.
6. Click `Share location` again.
7. Change the coordinates to simulate movement.

## Verify Kafka Events

You can inspect raw location events from Kafka:

```powershell
docker exec -it live-location-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic location-events --from-beginning
```

You should see JSON events like:

```json
{
  "id": "event-id",
  "userId": "dev-user-id",
  "userName": "Demo User 123",
  "latitude": 28.6139,
  "longitude": 77.209,
  "accuracy": 50,
  "speed": null,
  "heading": null,
  "createdAt": "2026-05-03T16:22:21.000Z"
}
```

The backend also logs processed history events:

```text
[history] stored location for Demo User 123 (28.6139, 77.209)
```

## Environment Variables

The app works with demo login by default. To use a real OIDC/OAuth provider, configure these variables:

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `8000` | HTTP server port. |
| `PUBLIC_URL` | `http://localhost:PORT` | Public callback/base URL. |
| `SESSION_SECRET` | dev secret | Secret used to sign auth cookies. Change in production. |
| `OIDC_ISSUER` | none | OIDC issuer URL. Required for real OIDC login. |
| `OIDC_CLIENT_ID` | none | OIDC client ID. Required for real OIDC login. |
| `OIDC_CLIENT_SECRET` | none | Optional OIDC client secret. |
| `OIDC_SCOPE` | `openid profile email` | Login scopes. |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka broker list. |
| `KAFKA_LOCATION_TOPIC` | `location-events` | Kafka topic for location events. |
| `LOCATION_INTERVAL_MS` | `5000` | Browser location send interval. |
| `KAFKA_RETRY_MS` | `5000` | Backend retry delay when Kafka is unavailable. |

Example:

```powershell
$env:SESSION_SECRET="replace-with-a-long-random-secret"
$env:OIDC_ISSUER="https://your-provider.example.com"
$env:OIDC_CLIENT_ID="your-client-id"
$env:PUBLIC_URL="http://localhost:8000"
npm start
```

## Useful Commands

Start Kafka:

```powershell
npm run kafka:up
```

Stop Kafka:

```powershell
npm run kafka:down
```

Start app:

```powershell
npm start
```

Check backend syntax:

```powershell
node --check index.js
```

## Notes

- Kafka must be running for location sharing to work.
- The frontend may show `Timeout expired` if the browser cannot detect your location. Use Chrome DevTools Sensors for reliable local testing.
- Location history is currently stored in memory to simulate persistence. Replace the `locationHistory` array in `index.js` with a real database write for production.
- `node_modules`, `.pnpm-store`, logs, and `.env` files are ignored by Git.
