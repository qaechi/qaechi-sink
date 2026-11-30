"""qaechi-sink: load finished Qaechi jobs into your database or webhook.

Consumes result events (qaechi.parse.results), fetches the values with their evidence from the
parser API, and writes them idempotently to PostgreSQL (Supabase, Neon, ...), MySQL, MongoDB or
an HTTPS webhook.
"""

__version__ = "1.0.0"  # x-release-please-version
