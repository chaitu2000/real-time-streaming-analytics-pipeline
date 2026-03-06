# Demo Script

This project demonstrates a real-time streaming analytics pipeline using PySpark Structured Streaming.

On the left, I run an event generator that continuously writes JSON events into a streaming input folder.
On the right, the streaming job reads those events, parses timestamps, validates records, and computes rolling analytics grouped by event type.

This project shows real-time ingestion, event processing, and near real-time analytics design.
