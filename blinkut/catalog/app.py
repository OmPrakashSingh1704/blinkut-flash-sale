import os

os.environ.setdefault("SERVICE_NAME", "catalog")

from fastapi import Query  # noqa: E402
from fastapi.responses import Response  # noqa: E402

from ..common.config import settings  # noqa: E402
from ..common.http import create_app  # noqa: E402
from ..common.metrics import metrics  # noqa: E402
from .schemas import Product, ProductPage, ProductUpsert  # noqa: E402
from .live import live_board  # noqa: E402
from .service import catalog_projector, catalog_service as service  # noqa: E402

app = create_app("Blinkut catalog service", background=[catalog_projector.run, live_board.run])


@app.get("/stores/{store_id}/products", response_model=ProductPage)
async def list_products(store_id: str, limit: int = Query(default=50, ge=1, le=settings.catalog_max_page),
                        cursor: str | None = Query(default=None, max_length=100)):
    body, cache_status = await service.list_products(store_id, limit, cursor)
    metrics.page_cache.labels("catalog", cache_status).inc()
    return Response(body, media_type="application/json", headers={"x-catalog-cache": cache_status})


@app.get("/internal/products/{store_id}/{product_id}", response_model=Product)
async def get_product(store_id: str, product_id: str):
    return await service.get_product(store_id, product_id)


@app.put("/internal/products", response_model=Product)
async def upsert_product(body: ProductUpsert):
    return await service.upsert_product(body)
