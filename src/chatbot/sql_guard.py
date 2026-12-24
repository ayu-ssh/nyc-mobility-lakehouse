"""Read-only SQL validator (single SELECT/WITH, blocks DDL/DML/chaining, LIMIT 100 & 5s timeout).
Single responsibility: defense-in-depth SQL safety guard before querying Postgres.
See CHATBOT_DEVELOPMENT_GUIDE.md before implementing."""
