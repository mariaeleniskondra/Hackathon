
import json

from pathlib import Path
from datetime import datetime, timezone


ROOT_DIR = Path(__file__).resolve().parents[1]

SOURCE_PATH = (
    ROOT_DIR / "tests" / "fixtures" / "similarity_sample.json"
)

EXPORT_PATH = (
    ROOT_DIR / "tests" / "fixtures" / "export_sample.json"
)


def create_test_export():

    with open(SOURCE_PATH, "r", encoding="utf-8") as file:
        profiles = json.load(file)

    export_data = {
        "metadata": {
            "format_version": 1,
            "data_revision": 1,
            "exported_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "profile_count": len(profiles)
        },
        "profiles": profiles
    }

    with open(EXPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(
            export_data,
            file,
            indent=4,
            ensure_ascii=False
        )

    print("Export sample created successfully!")
    print("File:", EXPORT_PATH)
    print("Number of profiles:", len(profiles))
    print("Data revision:", export_data["metadata"]["data_revision"])


if __name__ == "__main__":
    create_test_export()
