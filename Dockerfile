FROM node:20-alpine

# Install PostgreSQL client tools (pg_dump, pg_restore, psql).
# Note: pg_dump must be >= your SOURCE Postgres server major version.
# On Alpine, you can pin a specific version if needed, e.g. postgresql16-client or postgresql17-client.
RUN apk add --no-cache postgresql-client

WORKDIR /app

COPY package.json sync.mjs ./

# Ensure work directory exists for backups, dumps, and logs
RUN mkdir -p /app/work

ENV WORK_DIR=/app/work
ENV YES=true

# Run immediately on container start without interactive prompt
CMD ["node", "sync.mjs", "--yes"]
