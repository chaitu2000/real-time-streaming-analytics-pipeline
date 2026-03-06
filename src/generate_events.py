import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path

EVENT_TYPES = ["click", "view", "purchase", "add_to_cart"]
PAGES = ["home", "search", "product", "checkout"]
USERS = [f"user_{i:03d}" for i in range(1, 21)]


def generate_event() -> dict:
    return {
        "event_time": datetime.now(timezone.utc).isoformat(),
        "user_id": random.choice(USERS),
        "event_type": random.choice(EVENT_TYPES),
        "page": random.choice(PAGES),
        "value": round(random.uniform(5, 500), 2),
    }


def main() -> None:
    output_dir = Path(__file__).resolve().parent.parent / "stream_input"
    output_dir.mkdir(exist_ok=True)

    print("Writing events to:", output_dir)
    batch_id = 1

    while batch_id <= 10:
        events = [generate_event() for _ in range(10)]
        file_path = output_dir / f"batch_{batch_id:03d}.json"

        with file_path.open("w", encoding="utf-8") as f:
            for event in events:
                f.write(json.dumps(event) + "\n")

        print(f"Wrote {len(events)} events to {file_path.name}")
        batch_id += 1
        time.sleep(2)


if __name__ == "__main__":
    main()
