import requests
import logging
import os
import pandas as pd
from dotenv import load_dotenv
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log
)

# ─────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

load_dotenv()

EMAIL    = os.getenv("EMAIL")
API_KEY  = os.getenv("API_KEY")
BASE_URL = os.getenv("BASE_URL")


# ─────────────────────────────────────────
# EXTRACT — con reintentos automáticos
# ─────────────────────────────────────────
@retry(
    stop=stop_after_attempt(3),              # máximo 3 intentos
    wait=wait_exponential(min=2, max=10),    # espera 2s, 4s, 8s...
    retry=retry_if_exception_type((
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError
    )),
    before_sleep=before_sleep_log(logger, logging.WARNING)
)
def extract(dataset_type: str = "ecommerce", rows: int = 1000) -> dict:
    """
    Consume la API REST y retorna los datos crudos.
    Reintenta automáticamente ante errores de red.
    """
    logger.info(f"Iniciando extracción — tipo: {dataset_type}, filas: {rows}")

    params = {
        "email":  EMAIL,
        "key":    API_KEY,
        "type":   dataset_type,
        "rows":   rows,
        "format": "json"
    }

    try:
        response = requests.get(BASE_URL, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Extracción exitosa — {len(data)} registros recibidos")
        return data

    except requests.exceptions.Timeout:
        logger.error("Timeout: la API no respondió en 30 segundos")
        raise

    except requests.exceptions.ConnectionError:
        logger.error("Error de conexión: verificá tu internet o la URL")
        raise

    except requests.exceptions.HTTPError as e:
        logger.error(f"Error HTTP {response.status_code}: {e}")
        raise


# ─────────────────────────────────────────
# TRANSFORM
# ─────────────────────────────────────────
def transform(raw_data: dict) -> dict:
    logger.info("Iniciando transformación de datos...")

    tables = raw_data["tables"]

    categories  = pd.DataFrame(tables["categories"])
    brands      = pd.DataFrame(tables["brands"])
    suppliers   = pd.DataFrame(tables["suppliers"])
    products    = pd.DataFrame(tables["products"])
    inventory   = pd.DataFrame(tables["inventory"])
    customers   = pd.DataFrame(tables["customers"])
    promotions  = pd.DataFrame(tables["promotions"])
    orders      = pd.DataFrame(tables["orders"])
    order_items = pd.DataFrame(tables["order_items"])

    logger.info("DataFrames creados correctamente")

    # orders_enriched
    orders_enriched = (
        orders
        .merge(
            customers[["customer_id", "first_name", "last_name",
                        "email", "city", "country", "segment"]],
            on="customer_id", how="left"
        )
        .merge(
            promotions[["promotion_id", "promotion_code", "promotion_type"]],
            on="promotion_id", how="left"
        )
    )
    orders_enriched["customer_full_name"] = (
        orders_enriched["first_name"] + " " + orders_enriched["last_name"]
    )
    orders_enriched["order_date"] = pd.to_datetime(orders_enriched["order_date"])
    orders_enriched["year"]  = orders_enriched["order_date"].dt.year
    orders_enriched["month"] = orders_enriched["order_date"].dt.month
    logger.info(f"orders_enriched: {len(orders_enriched)} filas")

    # products_enriched
    stock_by_product = (
        inventory
        .groupby("product_id")["quantity"]
        .sum()
        .reset_index()
        .rename(columns={"quantity": "total_stock"})
    )
    products_enriched = (
        products
        .merge(categories[["category_id", "category_name"]], on="category_id", how="left")
        .merge(brands[["brand_id", "brand_name"]],           on="brand_id",    how="left")
        .merge(suppliers[["supplier_id", "supplier_name"]],  on="supplier_id", how="left")
        .merge(stock_by_product,                             on="product_id",  how="left")
    )
    products_enriched["margin_pct"] = (
        ((products_enriched["price"] - products_enriched["cost"])
         / products_enriched["price"] * 100)
        .round(2)
    )
    logger.info(f"products_enriched: {len(products_enriched)} filas")

    # sales_summary
    sales_summary = (
        order_items
        .merge(products[["product_id", "product_name"]], on="product_id", how="left")
        .merge(orders[["order_id", "order_date", "status"]], on="order_id", how="left")
        .groupby(["product_id", "product_name"])
        .agg(
            total_units_sold=("quantity", "sum"),
            total_revenue   =("subtotal", "sum"),
            total_orders    =("order_id", "nunique")
        )
        .reset_index()
        .sort_values("total_revenue", ascending=False)
    )
    logger.info(f"sales_summary: {len(sales_summary)} filas")
    logger.info("Transformación completada exitosamente")

    return {
        "orders_enriched":   orders_enriched,
        "products_enriched": products_enriched,
        "sales_summary":     sales_summary
    }


# ─────────────────────────────────────────
# LOAD
# ─────────────────────────────────────────
def load(transformed_data: dict, output_dir: str = "data") -> None:
    logger.info("Iniciando carga de datos...")
    os.makedirs(output_dir, exist_ok=True)

    for nombre, df in transformed_data.items():
        if nombre == "orders_enriched":
            for (year, month), partition_df in df.groupby(["year", "month"]):
                partition_path = os.path.join(
                    output_dir, nombre,
                    f"year={year}", f"month={month:02d}"
                )
                os.makedirs(partition_path, exist_ok=True)
                filepath = os.path.join(partition_path, "data.parquet")
                partition_df.to_parquet(filepath, index=False)
                logger.info(f"Guardado: {filepath} ({len(partition_df)} filas)")
        else:
            folder = os.path.join(output_dir, nombre)
            os.makedirs(folder, exist_ok=True)
            filepath = os.path.join(folder, "data.parquet")
            df.to_parquet(filepath, index=False)
            logger.info(f"Guardado: {filepath} ({len(df)} filas)")

    logger.info("Carga completada exitosamente")


# ─────────────────────────────────────────
# PIPELINE COMPLETO
# ─────────────────────────────────────────
def run_pipeline(dataset_type: str = "ecommerce", rows: int = 1000) -> None:
    """
    Orquesta el pipeline completo: Extract → Transform → Load
    Esta es la función que se llamaría desde un scheduler
    como Airflow, cron, o GitHub Actions.
    """
    logger.info("=" * 50)
    logger.info("INICIANDO PIPELINE ETL")
    logger.info("=" * 50)

    try:
        raw_data    = extract(dataset_type=dataset_type, rows=rows)
        transformed = transform(raw_data)
        load(transformed)

        logger.info("=" * 50)
        logger.info("PIPELINE COMPLETADO EXITOSAMENTE")
        logger.info("=" * 50)

    except Exception as e:
        logger.error(f"PIPELINE FALLIDO: {e}")
        raise


if __name__ == "__main__":
    run_pipeline(dataset_type="ecommerce", rows=1000)