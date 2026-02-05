## How to perform a Postgres to Postgres migration:

### Before you start:

1. **Versions**: This migration is verified for **Nutshell 0.18.2** and **CDK 0.15.0**. Using other versions may work but is not guaranteed.
2. **Nutshell keysets that were produced using a version of < 0.15 will be ignored**: "pre 0.15" keysets are fundamentally incompatible with the derivation process the CDK uses. Be sure you've already rotated out of any "pre 0.15" keysets and some time has passed, allowing users time to swap their ecash out of those keysets.
3. **Install Dependencies**: This script requires `psycopg2` to connect to PostgreSQL.
   ```bash
   pip install psycopg2-binary
   ```

### Preparations

1. In the `config.toml`, under the [info] section, set `seed` to your `MINT_PRIVATE_KEY` value used for Nutshell. Alternatively you could set the `CDK_MINTD_SEED` environment variable. For migrated mints, you do not need the mnemonic key in config.toml.
2. The Postgres database for your `cdk-mintd` Mint has to exist and schemas must be initialized. Run `cdk-mintd` with the postgres engine configuration at least once to create tables.

### Run the script

1. Run the script with connection strings (DSNs) for both databases:
   ```bash
   python3 nutshell_to_cdk_postgres_migration_noauth.py "postgresql://user:pass@host:port/nutshell_db" "postgresql://user:pass@host:port/cdk_db"
   ```

2. Say yes to the prompt:
   ```
   IMPORTANT NOTES:
   ==================================================
    1. This migration only includes keysets with version >= 0.15 from Nutshell
    2. This migration does NOT include auth tables
    3. This is a PostgreSQL-to-PostgreSQL migration
    4. Ensure 'psycopg2' is installed
    5. Please verify the migrated data before using it in production

   Do you wish to proceed with migration? [Y/n]: Y
   ```

3. Once the migration terminates, say yes to verify it.

4. If the verification succeeded, your migrated database is ready.
   ```
   --------------------------------------------------------------------------------
   Overall Status: ✓ ALL VERIFIED
   ```

5. Start the cdk-mintd and smoketest functionality such as send, receive, mint, melt, and checking transaction histories.
