"""Worker-local execution constants for the standalone connector runtime.

The customer-hosted worker image does not ship the Tenarie Core
`connectors.workflows` package, so any constants needed at execution time must
be mirrored locally at the worker boundary.
"""

MAX_ITERATION_SOURCE_RECORDS_PER_STEP = 50
MAX_OUTPUT_RECORDS_PER_STEP = 500
MAX_FIELD_ALLOWLIST_ENTRIES_PER_STEP = 100
MAX_PRESERVED_PARENT_FIELDS_PER_STEP = 25
MAX_CONTINUATION_PARTITIONS_PER_EXECUTION = 20
MAX_OAUTH_TOKEN_RESPONSE_BYTES = 65536
DEFAULT_EXECUTION_MAX_REQUESTS = 400
HARD_EXECUTION_MAX_REQUESTS = 400
DEFAULT_EXECUTION_MAX_SECONDS = 600
HARD_EXECUTION_MAX_SECONDS = 600
