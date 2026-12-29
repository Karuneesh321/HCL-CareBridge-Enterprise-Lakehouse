
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_required_project_directories_exist():
    required_directories = [
        "config",
        "data/raw",
        "data/bronze",
        "data/silver",
        "data/gold",
        "data/quarantine",
        "src/ingestion",
        "src/processing",
        "src/lakehouse",
        "src/cdc",
        "src/quality",
        "src/database",
        "src/orchestration",
        "dashboard",
        "tests",
        "sql",
    ]

    for directory in required_directories:
        assert (ROOT / directory).is_dir(), (
            f"Missing project directory: {directory}"
        )


def test_required_configuration_files_exist():
    required_files = [
        "requirements.txt",
        ".env.example",
        "README.md",
        ".github/workflows/ci.yml",
    ]

    for file in required_files:
        assert (ROOT / file).is_file(), (
            f"Missing project file: {file}"
        )


def test_requirements_file_is_not_empty():
    requirements = ROOT / "requirements.txt"

    assert requirements.stat().st_size > 0

