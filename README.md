# Real-Time Streaming Analytics Pipeline

A recruiter-friendly project that simulates live events and processes them with **PySpark Structured Streaming**.

## Why this project matters
This project shows:
- real-time event processing
- streaming data pipeline design
- windowed aggregations
- event simulation and analytics

## Architecture

```text
Simulated Events
    ↓
JSON files written to stream_input/
    ↓
PySpark Structured Streaming
    ↓
Cleansing + aggregation
    ↓
Console analytics
```

## Tech Stack
- Python
- PySpark Structured Streaming
- JSON
- Event simulation

## How to run

Terminal 1:
```bash
pip install -r requirements.txt
python src/generate_events.py
```

Terminal 2:
```bash
python src/streaming_pipeline.py
```

## Demo video
Have the working model.

## Overview
- Built a real-time analytics pipeline using PySpark Structured Streaming to process event data and compute rolling metrics.
- Simulated streaming event ingestion and applied schema validation, timestamp parsing, and category-level aggregations.
- Demonstrated near real-time analytics design aligned with event-driven data engineering patterns.


## Output File

The pipeline generates:

- `docs/streaming_results.csv`

This file contains aggregated event counts by **page** and **event type**.