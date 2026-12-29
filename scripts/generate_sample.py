"""Generate the self-contained 20-column example without downloading a dataset."""
import csv
import json
from pathlib import Path

GENRES = ["Drama", "Comedy", "Thriller", "Action", "Animation", "Fantasy", "Horror",
          "Music", "Documentary", "Science Fiction", "Romance", "Family"]
TAGS = ["lantern", "moon", "travel", "forest", "paper", "clock", "city", "planet"]
STUDIOS = ["Paper Hill", "Silver Coast", "Copper Pine", "Indigo Sun"]
LANGUAGES = ["English", "Spanish", "Japanese", "French"]

def names(values):
    return json.dumps([{"name": x} for x in values], separators=(",", ":"))

def movies():
    for i in range(112):
        year = 1960 + i // 2
        title = f"Studio Sample {i + 1:03d}"
        if i == 0:
            title = 'A Paper Moon, "Demo"'
        genres = [GENRES[i % 12]]
        if i % 3 == 0:
            genres.append("Drama")
        if i % 5 == 0:
            genres.append("Comedy")
        budget = (1 + i % 8) * 250000
        yield [
            0 if i % 17 == 0 else budget, names(genres), "", i + 1,
            names([TAGS[i % 8], TAGS[(i * 3 + 1) % 8]]), "en", title,
            "Line one\nLine two" if i == 2 else "Fictional row",
            round((i * 29 % 127) / 3.0, 2), names([STUDIOS[i % 4]]), "[]",
            f"{year}-{i % 12 + 1:02d}-15",
            0 if i % 19 == 0 else budget + (i * 179 % 311) * 12000,
            95 if i < 103 else 111, names([LANGUAGES[(i // 3) % 4]]),
            "Released", "", title, round(3.0 + (i * 13 % 65) / 10, 1),
            100 if i % 7 == 0 else 110 + i * 3
        ]

if __name__ == "__main__":
    data = Path(__file__).resolve().parents[1] / "data" / "sample.csv"
    data.parent.mkdir(exist_ok=True)
    with data.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream, lineterminator="\n").writerows(movies())
