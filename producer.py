"""Générateur reproductible de l'historique du jalon 1 (pas de streaming)."""
import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITIES = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
}
CATEGORIES = ("Pizza", "Tacos", "Sushi", "Marocain", "Burgers")
START = datetime(2026, 11, 15, tzinfo=timezone.utc)


def generate(n, out):
    rng = random.Random(2027)
    out.mkdir(parents=True, exist_ok=True)
    cities = list(CITIES)
    restaurants = [
        {
            "restaurant_id": f"R-{i + 1:03d}",
            "name": f"Restaurant {i + 1:03d}",
            "city": cities[i % len(cities)],
            "category": CATEGORIES[i % len(CATEGORIES)],
            "latitude": round(CITIES[cities[i % len(cities)]][0] + rng.uniform(-0.04, 0.04), 6),
            "longitude": round(CITIES[cities[i % len(cities)]][1] + rng.uniform(-0.04, 0.04), 6),
        }
        for i in range(200)
    ]
    (out / "restaurants.json").write_text(json.dumps(restaurants, ensure_ascii=False, indent=2), encoding="utf-8")
    previous = None
    with (out / "orders_history.jsonl").open("w", encoding="utf-8") as data:
        for i in range(n):
            if previous is not None and rng.random() < 0.02:
                event = previous
            else:
                restaurant = rng.choice(restaurants)
                city = restaurant["city"]
                event_time = START + timedelta(seconds=3 * i)
                if rng.random() < 0.05:
                    event_time -= timedelta(seconds=rng.randint(1, 900))
                event = {
                    "order_id": f"ORD-{i + 1:07d}",
                    "restaurant_id": restaurant["restaurant_id"],
                    "customer_id": f"C-{rng.randint(1, 1600):05d}",
                    "city": city,
                    "status": rng.choices(["CREATED", "PICKED_UP", "DELIVERED", "CANCELLED"], [9, 8, 77, 6])[0],
                    "amount_mad": rng.randint(2500, 35000) / 100,
                    "items_count": rng.randint(1, 7),
                    "distance_km": rng.randint(20, 1200) / 100,
                    "courier_id": f"L-{city[:3].upper()}-{rng.randint(1, 30):02d}",
                    "event_time": event_time.isoformat().replace("+00:00", "Z"),
                }
                previous = event
            data.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
    print(f"{n} événements et {len(restaurants)} restaurants dans {out}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["file"], default="file")
    parser.add_argument("--n", type=int, default=50000)
    parser.add_argument("--output", type=Path, default=Path("data"))
    args = parser.parse_args()
    if args.n <= 0:
        parser.error("--n doit être positif")
    generate(args.n, args.output)
