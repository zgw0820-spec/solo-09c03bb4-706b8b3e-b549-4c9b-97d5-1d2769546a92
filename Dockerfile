# Shared image for all six services. Zero npm dependencies: the stack uses only
# Node.js built-ins, so the build needs no package install and works offline
# once the base image is present.
FROM node:22-alpine

WORKDIR /app

# Copy manifests first (kept for tooling/metadata; no install required).
COPY package.json ./package.json
COPY services ./services
COPY web ./web

RUN mkdir -p /data /reports \
    && addgroup -S app && adduser -S -G app app \
    && chown -R app:app /data /reports /app

USER app

ENV NODE_ENV=production \
    DATA_DIR=/data \
    REPORT_FILE=/reports/stress-report.json

EXPOSE 8080

# Default command runs a gateway; compose overrides the command per service.
CMD ["node", "services/gateway/server.js"]
