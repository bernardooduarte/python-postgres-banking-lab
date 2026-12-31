# Python PostgreSQL Banking Lab

A banking system built with Python and PostgreSQL, covering SQL fundamentals through a REST API.

## Stack

- Python 3.12
- PostgreSQL
- psycopg2
- FastAPI
- ReportLab
- pytest

## Setup

1. Clone the repository
2. Create and activate a virtual environment:
   ```bash
   python -m venv .venv
   .venv\Scripts\activate  # Windows
   source .venv/bin/activate  # Linux/Mac
   ```
3. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
4. Copy `.env.example` to `.env` and fill in your PostgreSQL credentials:
   ```bash
   cp .env.example .env
   ```
5. Create the database and run the schema:
   ```bash
   psql -U postgres -c "CREATE DATABASE banking_lab;"
   python -m src.schema
   ```

## Running the API

```bash
uvicorn src.api:app --reload
```

Access the interactive docs at `http://localhost:8000/docs`.

## Running the tests

The tests need a PostgreSQL database with the schema applied (steps 4 and 5). They clean up after themselves, but use a database of your own for them.

```bash
python -m pytest --cov=src
```

GitHub Actions runs the same suite against PostgreSQL 16 on every push and pull request.

## Design notes

- **Stable ordering:** `NOW()` returns the same value for a whole database transaction, so rows written together tie on `created_at`. The `seq` identity column breaks the tie by insertion order. In databases created before this column, existing ties are numbered in no particular order.
- **Concurrency:** withdrawals and transfers lock the account rows (`SELECT ... FOR UPDATE`), and transfers lock both accounts in a fixed order to avoid deadlocks.
- **Scope:** study project. The API is read-only and has no authentication, so do not expose it.

## Project structure

- `src/`
  - `database.py` - Database connection
  - `schema.py` - DDL - creates tables and constraints
  - `operations.py` - Deposit, withdraw, transfer
  - `queries.py` - Account queries
  - `reports.py` - Window function reports
  - `exporters.py` - CSV and PDF export
  - `api.py` - REST API
- `tests/`
  - `test_schema.py`
  - `test_operations.py`
  - `test_queries.py`
  - `test_reports.py`
  - `test_exporters.py`
  - `test_api.py`
  - `test_concurrency.py`
