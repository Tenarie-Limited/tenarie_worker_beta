"""Worker-local execution constants for the standalone connector runtime.

The customer-hosted worker image does not ship the Tenarie Core
`connectors.workflows` package, so any constants needed at execution time must
be mirrored locally at the worker boundary.
"""

MAX_ITERATION_SOURCE_RECORDS_PER_STEP = 50
MAX_OUTPUT_RECORDS_PER_STEP = 500
MAX_OAUTH_TOKEN_RESPONSE_BYTES = 65536
