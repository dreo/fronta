"""The server: REST, dashboard and MCP. `create_app(client)` builds the FastAPI application."""

try:
    from fronta.server.app import create_app, serve
except ModuleNotFoundError as exc:
    if exc.name not in ("fastapi", "uvicorn"):
        raise  # a broken installation, not a missing extra
    raise ImportError(
        "the Fronta server needs pip install 'fronta[server]'", name=exc.name
    ) from exc

__all__ = ["create_app", "serve"]
