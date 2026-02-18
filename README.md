# Data Engineering Case Study

This repository contains the solution for the Data Engineering Case Study, implemented in Python using PySpark and Delta Lake.

## Prerequisites

-   **Python 3.8+**
-   **Java 8, 11, or 17** (Required for PySpark/Delta Lake)
    -   Verify with `java -version`

## Setup

1.  **Clone the repository** (if not already done)
2.  **Create a virtual environment**:
    ```bash
    python3 -m venv .venv
    source .venv/bin/activate
    ```
3.  **Install dependencies**:
    ```bash
    pip install -r requirements.txt
    ```

## Usage

1.  Ensure you are in the project root directory.
2.  Run the main script:
    ```bash
    python src/main.py
    ```

## Testing

To run the unit tests, use `pytest`:

1.  Ensure you have installed the test dependencies (part of `requirements.txt`).
2.  Run the tests from the project root:
    ```bash
    python -m pytest
    ```

## Output

The script will:
1.  Load raw CSV data from `data/input/`.
2.  Process and transform the data using PySpark.
3.  Save the transformed data as **Delta Tables** in `data/output/`:
    -   `publish_product`
    -   `publish_orders`
4.  Print the answers to the case study analysis questions in the console.

## Project Structure

-   `src/main.py`: Main processing script.
-   `data/input/`: Source CSV files.
-   `data/output/`: Generated Delta Lake tables.
-   `tests/`: Unit tests.
-   `requirements.txt`: Python dependencies (`pyspark`, `delta-spark`, `pytest`, `pandas`).
