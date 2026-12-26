FROM python:3.12-slim

LABEL io.modelcontextprotocol.server.name="io.github.R7lab/hn-radar" \
      org.opencontainers.image.title="HN-Radar MCP Server" \
      org.opencontainers.image.description="Zero-dependency Hacker News feed, Algolia search, comment tree & structured Who Is Hiring MCP server" \
      org.opencontainers.image.url="https://r7ai.xyz/hn" \
      org.opencontainers.image.source="https://github.com/R7lab/hn-radar" \
      org.opencontainers.image.licenses="MIT"

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY LICENSE hn_client.py hn_radar.py /app/

RUN useradd --system --no-create-home --uid 10001 appuser && \
    chown -R 10001:10001 /app

USER 10001:10001

ENTRYPOINT ["python3", "hn_radar.py", "--stdio"]
CMD []
