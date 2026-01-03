# Velora Backend

    

The robust server-side infrastructure for **Velora** — an AI-powered market research and investing platform built on the Pathway framework. This backend orchestrates real-time financial data streaming, user authentication, portfolio management, and algorithmic strategy execution.

## Key Features

  * **Authentication:** Secure session management using **Better-Auth** with Google OAuth integration.
  * **Real-Time Data Streaming:** High-performance **WebSocket** feeds for Live Stocks, News, and Market Alerts.
  * **Event-Driven Architecture:** Ingests processed stock data via **Apache Kafka** consumers with automatic connection recovery.
  * **Portfolio Management:** Integration with **Zerodha** (or mock providers) to fetch holdings, positions, and orders.
  * **Algorithmic Backtesting:** Proxy layer to execute Python-based trading strategies and forward results to the frontend.
  * **Observability:** Built-in **Prometheus** metrics (`/metrics`) and structured **Winston** logging.
  * **Containerized:** Fully optimized Docker support for production deployment.

-----

## Tech Stack

  * **Runtime:** Node.js (ES Modules)
  * **Framework:** Express.js
  * **Database:**
      * **MongoDB:** For historical stock data and user sessions.
      * **Prisma ORM:** For type-safe interactions with User/Dashboard data.
  * **Real-time:** `ws` (WebSockets), `kafka-node` (Messaging).
  * **DevOps:** Docker, Alpine Linux.

-----

## Prerequisites

Ensure you have the following installed locally:

  * **Node.js** (v18 or higher)
  * **npm**
  * **MongoDB** (Local instance or Atlas URI)
  * **Apache Kafka** (Optional for local dev, but required for live data features)

-----

## Installation & Setup

1.  **Clone the Repository**

    ```bash
    git clone https://github.com/raj-jaiswal/pathway-be
    cd pathway-be
    ```

2.  **Install Dependencies**

    ```bash
    # Clean install based on lockfile (Recommended)
    npm ci
    ```

3.  **Environment Configuration**
    Create a `.env` file in the root directory. You can copy the example:

    ```bash
    cp .env.example .env
    ```

    *Update the variables in `.env` with your actual MongoDB URI, Google Auth credentials, and Kafka URL.*

4.  **Generate Prisma Client**
    Initialize the ORM bindings:

    ```bash
    npx prisma generate
    ```

-----

## Running the Server

### Development Mode

Runs the server with standard Node output.

```bash
node app.js
```

*Server defaults to: `http://localhost:4000`*

### Production Mode (Docker)

Build and run the containerized version using the optimized Dockerfile.

1.  **Build the Image**

    ```bash
    docker build -t velora-backend .
    ```

2.  **Run the Container**

    ```bash
    # Runs on port 4000, requires a .env file in the current directory
    docker run -p 4000:4000 --env-file .env velora-backend
    ```

-----

## Project Structure

```text
├── config/             # Configuration for DB, Logger, Auth, Email
├── middleware/         # Express middlewares (Auth, Validation)
├── managers/           # Logic for WS Subscriptions and History
├── routes/             # API Route definitions (Auto-loaded)
├── ws/                 # WebSocket Servers & Kafka Consumers
│   ├── alerts.js       # Market Alerts Feed
│   ├── livestocks.js   # Real-time Candle Aggregation
│   ├── news.js         # News Feed with History
│   ├── predictions.js  # AI Prediction Feed
│   └── kafka.js        # Kafka Consumer Logic
├── prisma/             # Prisma Schema and Migrations
├── email_templates/    # EJS templates for transactional emails
├── app.js              # Application Entry Point
└── Dockerfile          # Production Docker Configuration
```

-----

## API Endpoints Overview

### Authentication

  * `POST /api/auth/*` - Handled by Better-Auth (Login, Register, OAuth).
  * `POST /verify` - Session verification for external chatbots.

### Portfolio & User Data

  * `GET /zerodha/profile/:sessionId` - Fetch user profile.
  * `GET /zerodha/holdings/:sessionId` - Fetch current holdings.
  * `GET /list` - Get user's starred/watchlisted stocks.
  * `POST /toggle` - Add/Remove stock from watchlist.

### Dashboard Persistence

  * `GET /v1/dashboard/load` - Load user's saved dashboard layout.
  * `POST /v1/dashboard/save` - Save current layout.

### Market Data

  * `GET /historicalData/:symbol` - Fetch historical candles.
  * `GET /lastDayData` - Fetch latest closing prices for all tickers.
  * `GET /marketAnalystData/:symbol` - Fetch AI-generated analysis.

### Developer Tools

  * `POST /backtest/:strategy` - Proxy request to Python Backtesting Engine.
  * `POST /developers/upload` - Upload custom Python strategy files.

### Operations

  * `GET /metrics` - Prometheus metrics for monitoring.
  * `GET /` - Health check.

-----

## WebSocket Feeds

| Path | Description |
| :--- | :--- |
| `/ws/livestocks_feed/` | Real-time OHLCV candle updates (15m aggregation). |
| `/ws/news_feed/` | Real-time news stream with history replay. |
| `/ws/predictions/` | AI-driven stock price predictions. |
| `/ws/alerts_feed/` | System-generated market alerts (RSI, Volume, etc.). |
| `/ws/totalStocks_feed/` | High-level snapshot of all tracked stocks. |

-----

## Contributing

1.  Fork the repository.
2.  Create your feature branch (`git checkout -b feature/AmazingFeature`).
3.  Commit your changes (`git commit -m 'Add some AmazingFeature'`).
4.  Push to the branch (`git push origin feature/AmazingFeature`).
5.  Open a Pull Request.

-----

## License

Distributed under the MIT License. See `LICENSE` for more information.