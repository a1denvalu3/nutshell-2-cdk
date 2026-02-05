# Nutshell to CDK Migration - Agent Guide

This repository contains scripts for migrating Cashu Mints from Nutshell (Python implementation) to CDK (Cashu Development Kit, Rust implementation). The primary focus is on SQLite database migration.

## Project Structure

- `mint/sqlite/`: Contains the main SQLite migration scripts and documentation.
  - `nutshell_to_cdk_sqlite_migration_noauth.py`: The core migration logic.
  - `guide.md`: User instructions.
- `auth/`: (Currently empty/placeholder).
- `README.md`: Root documentation.

## Build, Lint, and Test Commands

Since this is a Python script-based repository with no external dependencies, there is no complex build process.

### Environment Setup

The scripts are designed to run with **Python 3** using only the standard library.
No `pip install` is required for the main script.

### Linting

We adhere to standard Python coding conventions.

*   **Linter:** `ruff` or `flake8` (recommended).
*   **Formatter:** `black` or `ruff format`.

```bash
# Example linting command (if tools are installed)
ruff check mint/sqlite/nutshell_to_cdk_sqlite_migration_noauth.py
```

### Testing

There are no separate unit test files (e.g., `pytest`). Testing is performed by:
1.  **Integration/Manual Testing:** Running the migration against actual (or dummy) Nutshell SQLite databases.
2.  **Built-in Verification:** The script has a `--verify-only` flag and a verification step after migration.

**To run the migration (Test Mode):**

```bash
# Syntax
python3 mint/sqlite/nutshell_to_cdk_sqlite_migration_noauth.py <source_nutshell.db> <target_cdk.db>
```

**To run verification only:**

```bash
python3 mint/sqlite/nutshell_to_cdk_sqlite_migration_noauth.py <source_nutshell.db> <target_cdk.db> --verify-only
```

*Note: You will need sample SQLite databases to execute these commands.*

## Code Style Guidelines

Agents modifying this codebase must adhere to the following strict guidelines to ensure reliability and maintainability.

### 1. Dependencies
*   **Zero External Dependencies:** The script MUST depend *only* on the Python Standard Library (e.g., `sqlite3`, `json`, `pathlib`, `logging`).
*   **Reasoning:** This ensures portability and ease of use for end-users who may not want to manage a virtual environment just to run a migration script.
*   **Forbidden:** Do not import `pandas`, `requests`, `sqlalchemy`, etc.

### 2. Typing and Documentation
*   **Type Hints:** All functions and methods must have full type hints.
    ```python
    # Correct
    def parse_version(self, version: str) -> Tuple[int, int, int]:
        ...
    
    # Incorrect
    def parse_version(self, version):
        ...
    ```
*   **Docstrings:** Every class and function must have a docstring explaining its purpose, arguments, and return values. Use Google or NumPy style.
*   **Comments:** Use comments to explain *why* a specific transformation is happening, especially regarding schema differences (e.g., "Nutshell uses 'proof', CDK uses 'payment_preimage'").

### 3. File Handling
*   **Pathlib:** Use `pathlib.Path` for all file path manipulations. Do not use `os.path` unless absolutely necessary.
    ```python
    from pathlib import Path
    
    # Correct
    db_path = Path(path_str)
    if not db_path.exists(): ...
    ```

### 4. Database Interaction
*   **sqlite3.Row:** Always use `row_factory = sqlite3.Row` to access columns by name. This prevents errors if column order changes.
*   **Transactions:** Use explicit transaction management (`BEGIN`, `COMMIT`, `ROLLBACK`) to ensure data integrity.
*   **Parametrized Queries:** NEVER interpolate strings into SQL queries. ALWAYS use `?` placeholders.
    ```python
    # Correct
    cur.execute("SELECT * FROM table WHERE id = ?", (my_id,))
    
    # Incorrect (Security Risk)
    cur.execute(f"SELECT * FROM table WHERE id = {my_id}")
    ```

### 5. Logging and Output
*   **Logging:** Use the `logging` module for status updates, errors, and debugging info.
    ```python
    logger.info("Migrating keysets...")
    logger.error(f"Failed to migrate: {e}")
    ```
*   **User Interaction:** Use `print()` only for CLI prompts (e.g., "Do you wish to proceed?") or final summary tables.

### 6. Error Handling
*   **Graceful Failure:** The script should never crash with a raw stack trace for expected errors (like missing files). Catch specific exceptions.
*   **Rollback:** If an error occurs during migration, ensure the destination database is rolled back to a clean state if possible (or use a try/except/rollback block).

### 7. Naming Conventions
*   **Variables/Functions:** `snake_case` (e.g., `migrate_keysets`, `nutshell_conn`).
*   **Classes:** `PascalCase` (e.g., `NutshellToCDKMigrator`).
*   **Constants:** `UPPER_CASE` (though rarely used in this script).

### 8. Schema Logic
*   **Nutshell vs. CDK:** Be explicitly aware of schema differences.
    *   Nutshell `proof` -> CDK `payment_preimage` (in melt quotes).
    *   Nutshell `y` -> CDK `blinded_message` (in blind signatures/promises).
    *   Nutshell `0.15+` check: Ensure we strictly filter for compatible keyset versions.

## Codebase Context

*   **Current State:** The repo is primarily a utility script collection.
*   **Target Audience:** Node operators migrating from Python Mint (Nutshell) to Rust Mint (CDK).
*   **Critical Constraint:** Data integrity is paramount. Losing funds (proofs) or corrupting the DB is unacceptable. Double-check all mapping logic.
