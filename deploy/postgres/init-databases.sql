-- Database per service. All four live in one Postgres server for local
-- development, but no service queries another's tables: they share data
-- only through gRPC calls and Kafka events. Each service creates its own
-- schema at startup.
CREATE DATABASE gateway;
CREATE DATABASE exchange;
CREATE DATABASE markets;
CREATE DATABASE stats;
