# ETL Pipeline & Web Scraping API

A comprehensive data processing platform built with FastAPI, featuring ETL pipelines, web scraping automation, and API consumption.

## Features

- **ETL Pipeline**: Extract data from files, APIs, databases, and web pages
- **Data Transformation**: Clean, map, filter, and aggregate data
- **Web Scraping**: Automated scraping with CSS selectors and pagination
- **API Automation**: Consume external APIs with retry logic and rate limiting
- **Task Scheduling**: Schedule recurring jobs with cron expressions
- **RESTful API**: Full CRUD operations for all resources

## Quick Start

### Installation

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # Linux/Mac
# or
.\venv\Scripts\activate  # Windows

# Install dependencies
pip install -r requirements.txt
```

### Running the Server

```bash
# Development mode
uvicorn app.main:app --reload --port 8000

# Production mode
uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 4
```

### API Documentation

- Swagger UI: http://localhost:8000/docs
- ReDoc: http://localhost:8000/redoc

## API Endpoints

### Health Check
- `GET /api/v1/health` - Basic health check
- `GET /api/v1/health/detailed` - Detailed health with DB status

### ETL Pipeline
- `POST /api/v1/etl` - Create and run ETL job
- `GET /api/v1/etl` - List all ETL jobs
- `GET /api/v1/etl/{job_id}` - Get job status
- `POST /api/v1/etl/{job_id}/cancel` - Cancel running job
- `DELETE /api/v1/etl/{job_id}` - Delete job

### Web Scraping
- `POST /api/v1/scraper` - Create scraping task
- `GET /api/v1/scraper` - List scraping tasks
- `GET /api/v1/scraper/{task_id}` - Get task details
- `POST /api/v1/scraper/{task_id}/run` - Run task manually
- `GET /api/v1/scraper/{task_id}/data` - Get scraped data
- `POST /api/v1/scraper/scrape-now` - Instant scrape (no persistence)

### Data Management
- `POST /api/v1/data` - Create data record
- `POST /api/v1/data/bulk` - Bulk create records
- `GET /api/v1/data` - List records with pagination
- `GET /api/v1/data/sources` - List data sources
- `GET /api/v1/data/stats` - Get statistics
- `GET /api/v1/data/{record_id}` - Get specific record
- `PUT /api/v1/data/{record_id}` - Update record
- `DELETE /api/v1/data/{record_id}` - Delete record

## Usage Examples

### Create an ETL Job (API to Database)

```python
import httpx

job_config = {
    "name": "Import Users from API",
    "source_type": "api",
    "source_config": {
        "url": "https://jsonplaceholder.typicode.com/users",
        "method": "GET"
    },
    "transformations": [
        {
            "type": "mapping",
            "config": {
                "field_mapping": {
                    "id": "user_id",
                    "name": "full_name",
                    "email": "email_address"
                }
            }
        },
        {
            "type": "filter",
            "config": {
                "conditions": [
                    {"field": "email_address", "operator": "is_not_null"}
                ]
            }
        }
    ],
    "destination_type": "database",
    "destination_config": {
        "connection_string": "sqlite:///./data/app.db",
        "table_name": "users"
    }
}

response = httpx.post("http://localhost:8000/api/v1/etl", json=job_config)
print(response.json())
```

### Create a Web Scraping Task

```python
import httpx

scraping_config = {
    "name": "Scrape News Headlines",
    "url": "https://news.ycombinator.com",
    "selectors": {
        "_container": ".athing",
        "title": ".titleline > a",
        "link": ".titleline > a::href",
        "score": ".score"
    }
}

response = httpx.post("http://localhost:8000/api/v1/scraper", json=scraping_config)
print(response.json())
```

### Instant Scrape (No Persistence)

```python
import httpx

response = httpx.post(
    "http://localhost:8000/api/v1/scraper/scrape-now",
    params={
        "url": "https://example.com",
    },
    json={
        "title": "h1",
        "paragraphs": "p"
    }
)
print(response.json())
```

## ETL Source Types

| Type | Description | Required Config |
|------|-------------|-----------------|
| `file` | CSV, JSON, JSONL files | `file_path` |
| `api` | REST API endpoints | `url`, optional: `method`, `headers`, `pagination` |
| `database` | SQL databases | `connection_string`, `query` |
| `web` | Web page scraping | `url`, `selectors` |

## Transformation Types

| Type | Description | Config Options |
|------|-------------|----------------|
| `cleaning` | Clean and normalize data | `strip_whitespace`, `lowercase_fields`, `default_values` |
| `mapping` | Rename/restructure fields | `field_mapping`, `computed_fields` |
| `filter` | Filter records by conditions | `conditions`, `match_all` |
| `typecast` | Convert field types | `type_mapping` |
| `aggregation` | Aggregate data | `group_by`, `aggregations` |

## Configuration

Create a `.env` file:

```env
# Application
APP_NAME="ETL Pipeline API"
DEBUG=true

# Database
DATABASE_URL=sqlite:///./data/app.db

# Scraping
SCRAPER_TIMEOUT=30
SCRAPER_RATE_LIMIT=1.0
```

## Project Structure

```
app/
├── __init__.py
├── main.py              # FastAPI application
├── config.py            # Configuration
├── api/
│   └── routes/
│       ├── etl.py       # ETL endpoints
│       ├── scraper.py   # Scraping endpoints
│       ├── data.py      # Data endpoints
│       └── health.py    # Health checks
├── core/
│   ├── database.py      # Database setup
│   └── security.py      # Auth utilities
├── models/
│   ├── schemas.py       # Pydantic models
│   └── db_models.py     # SQLAlchemy models
├── etl/
│   ├── extractors.py    # Data extraction
│   ├── transformers.py  # Data transformation
│   ├── loaders.py       # Data loading
│   └── pipeline.py      # Pipeline orchestration
├── scrapers/
│   ├── base.py          # Base scraper class
│   ├── web_scraper.py   # Web scraper
│   └── api_client.py    # API client
└── tasks/
    └── scheduler.py     # Task scheduling
```

