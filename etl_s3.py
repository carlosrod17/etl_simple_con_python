"""
etl_s3.py
===========
Versión con aws-s3 del script etl de datos de e-commerce.

Pasos que ejecuta:
  1. Carga y valida cada tabla (facts + dimensiones)
  2. Aplica correcciones de tipado
  3. Ejecuta chequeos de calidad (nulos, duplicados, rangos)
  4. Genera analítica agregada  →  output/csv/
  5. Escribe el modelo en estrella limpio  →  output/parquet/

Uso:
  python etl_s3.py
  python etl_s3.py --log-level DEBUG
"""

import argparse
import io
import logging
import os
import sys
from pathlib import Path

import pandas as pd
import boto3

# ---------------------------------------------------------------------------
# AWS-S3 Session
# ---------------------------------------------------------------------------

session = boto3.Session(
    aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
    region_name=os.environ.get("BUCKET_REGION")
)

s3 = session.client('s3')

bucket = os.environ.get("BUCKET")

# ---------------------------------------------------------------------------
# Rutas (modificar aquí si cambia la estructura de directorios)
# ---------------------------------------------------------------------------

INPUT_DIR   = "raw"
OUT_CSV     = "processed/csv"
OUT_PARQUET = "processed/parquet"

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="E-commerce data scouting & export")
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Nivel de logging (default: INFO)",
    )
    return parser.parse_args()


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

def setup_logging(level: str) -> logging.Logger:
    logging.basicConfig(
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
        level=getattr(logging, level),
    )
    return logging.getLogger("scouting")


# ---------------------------------------------------------------------------
# Carga de tablas
# ---------------------------------------------------------------------------

def load_table_s3(key: str, bucket: str, s3_client, log: logging.Logger) -> pd.DataFrame | None:
    """Carga un CSV desde S3. Devuelve None si falla."""
    try:
        resp = s3_client.get_object(Bucket=bucket, Key=key)
        df = pd.read_csv(resp['Body'])
        log.info("Cargado %-35s  %d filas × %d cols", key, *df.shape)
        return df
    except s3_client.exceptions.NoSuchKey:
        log.error("Fichero no encontrado en S3: s3://%s/%s", bucket, key)
        return None
    except Exception as exc:
        log.error("Error al cargar %s: %s", key, exc)
        return None


# ---------------------------------------------------------------------------
# Correcciones de tipado
# ---------------------------------------------------------------------------

def fix_types(df: pd.DataFrame, date_cols: list[str] | None = None) -> pd.DataFrame:
    """Convierte a datetime las columnas indicadas."""
    if date_cols:
        for col in date_cols:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors="coerce")
    return df


# ---------------------------------------------------------------------------
# Chequeos de calidad
# ---------------------------------------------------------------------------

def check_quality(
    df: pd.DataFrame,
    name: str,
    log: logging.Logger,
    pk_col: str | None = None,
) -> None:
    """Loguea un resumen de calidad de la tabla."""
    n_rows, n_cols = df.shape
    log.info("── %s ──────────────────────────────────────", name)
    log.info("  Forma        : %d filas × %d columnas", n_rows, n_cols)

    # Duplicados fila completa
    n_dup = df.duplicated().sum()
    pct_dup = n_dup / n_rows * 100 if n_rows else 0
    if n_dup:
        log.warning("  Duplicados   : %d (%.2f%%)", n_dup, pct_dup)
    else:
        log.info("  Duplicados   : 0")

    # Duplicados en PK
    if pk_col and pk_col in df.columns:
        n_dup_pk = df.duplicated(subset=[pk_col]).sum()
        if n_dup_pk:
            log.warning("  Dup en PK '%s': %d", pk_col, n_dup_pk)
        else:
            log.info("  PK '%s' es única", pk_col)

    # Nulos por columna
    null_series = df.isna().sum()
    null_cols = null_series[null_series > 0]
    if null_cols.empty:
        log.info("  Nulos        : ninguno")
    else:
        for col, n in null_cols.items():
            pct = n / n_rows * 100
            log.warning("  Nulos en '%-20s': %d (%.2f%%)", col, n, pct)


def check_numeric_range(
    df: pd.DataFrame,
    cols: list[str],
    name: str,
    log: logging.Logger,
    low: float | None = None,
    high: float | None = None,
) -> None:
    """Loguea valores fuera de rango [low, high] en las columnas indicadas."""
    for col in cols:
        if col not in df.columns:
            continue
        col_num = pd.to_numeric(df[col], errors="coerce")
        n_non_numeric = col_num.isna().sum() - df[col].isna().sum()
        if n_non_numeric:
            log.warning(
                "  [%s] '%s': %d valores no numéricos", name, col, n_non_numeric
            )
        mask = pd.Series(False, index=df.index)
        if low is not None:
            mask |= col_num < low
        if high is not None:
            mask |= col_num > high
        n_out = mask.sum()
        if n_out:
            log.warning(
                "  [%s] '%s': %d valores fuera de rango [%s, %s]",
                name, col, n_out, low, high,
            )
        else:
            log.debug("  [%s] '%s': rango OK", name, col)


# ---------------------------------------------------------------------------
# Escritura de resultados
# ---------------------------------------------------------------------------

def write_csv_s3(df: pd.DataFrame, key: str, bucket: str, s3_client, log: logging.Logger) -> None:
    """Escribe *df* como CSV en S3. Loguea el error pero nunca lanza excepción."""
    try:
        buffer = io.StringIO()
        df.to_csv(buffer, index=False)
        s3_client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
        log.info("CSV escrito      → s3://%s/%s  (%d filas)", bucket, key, len(df))
    except Exception as exc:
        log.warning("No se pudo escribir CSV s3://%s/%s: %s — se continúa", bucket, key, exc)


def write_parquet_s3(df: pd.DataFrame, key: str, bucket: str, s3_client, log: logging.Logger) -> None:
    """Escribe *df* como Parquet en S3. Loguea el error pero nunca lanza excepción."""
    try:
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False)
        buffer.seek(0)
        s3_client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
        log.info("Parquet escrito  → s3://%s/%s  (%d filas)", bucket, key, len(df))
    except Exception as exc:
        log.warning("No se pudo escribir Parquet s3://%s/%s: %s — se continúa", bucket, key, exc)


# ---------------------------------------------------------------------------
# Analítica
# ---------------------------------------------------------------------------

def build_analytics(
    orders: pd.DataFrame,
    order_items: pd.DataFrame,
    customers: pd.DataFrame,
    products: pd.DataFrame,
    log: logging.Logger,
) -> dict[str, pd.DataFrame]:
    """
    Construye las tablas analíticas agregadas.

    Retorna un dict {nombre_fichero: DataFrame}.
    """
    results: dict[str, pd.DataFrame] = {}

    # -- 1. Top 5 clientes por gasto total ------------------------------------
    # Agrega total_amount de orders por cliente y hace join con el perfil
    # del cliente (email, phone, country, segment) para facilitar acciones
    # de retención sobre los clientes de mayor valor (HVC).
    try:
        top_customers = (
            pd.merge(
                orders
                .groupby("customer_id", as_index=False)
                .agg(total_amount=("total_amount", "sum"))
                .sort_values("total_amount", ascending=False)
                .head(5),
                customers[["customer_id", "email", "phone", "country", "segment"]],
                on="customer_id",
                how="inner",
            )
        )
        results["top_customers"] = top_customers
        log.info("Analítica 'top_customers'   → %d filas", len(top_customers))
    except Exception as exc:
        log.warning("Analítica top_customers no disponible: %s — se continúa", exc)

    # -- 2. Producto más vendido por unidades ---------------------------------
    # Suma quantity de order_items por producto y recupera el detalle completo
    # del producto con mayor demanda. Punto de partida para análisis de stock
    # y estrategia de compra.
    try:
        top_product = (
            pd.merge(
                order_items
                .groupby("product_id", as_index=False)
                .agg(quantity=("quantity", "sum"))
                .sort_values("quantity", ascending=False)
                .head(1),
                products,
                on="product_id",
                how="inner",
            )
        )
        results["top_product"] = top_product
        log.info("Analítica 'top_product'     → %d filas", len(top_product))
    except Exception as exc:
        log.warning("Analítica top_product no disponible: %s — se continúa", exc)

    # -- 3. Evolución mensual de ventas ---------------------------------------
    # Deriva order_yyyymm (YYYYMM) a partir de order_date y agrega
    # total_amount por mes en orden cronológico. Permite detectar
    # estacionalidad, tendencias de crecimiento y caídas puntuales.
    try:
        monthly_sales = (
            orders
            .assign(
                order_yyyymm=lambda df_: (
                    df_["order_date"].dt.year.astype(str)
                    + df_["order_date"].dt.month.astype(str).str.zfill(2)
                )
            )
            .groupby("order_yyyymm", as_index=False)
            .agg(total_amount=("total_amount", "sum"))
            .sort_values("order_yyyymm")
        )
        results["monthly_sales"] = monthly_sales
        log.info("Analítica 'monthly_sales'   → %d filas", len(monthly_sales))
    except Exception as exc:
        log.warning("Analítica monthly_sales no disponible: %s — se continúa", exc)

    return results


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    args = parse_args()
    log = setup_logging(args.log_level)

    log.info("=== INICIO SCOUTING ===")
    log.info("Input  : %s", INPUT_DIR)
    log.info("Output : csv=%s  parquet=%s", OUT_CSV, OUT_PARQUET)

    # ------------------------------------------------------------------ #
    # 1. CARGA                                                            #
    # ------------------------------------------------------------------ #
    log.info("--- CARGA DE TABLAS ---")

    # Tablas de hechos
    order_items = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_order_items.csv"), bucket, s3, log)
    orders      = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_orders.csv"), bucket, s3, log)

    # Dimensiones
    customers   = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_customers.csv"), bucket, s3,  log)
    products    = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_products.csv"), bucket, s3,   log)
    brands      = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_brands.csv"), bucket, s3,     log)
    categories  = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_categories.csv"), bucket, s3, log)
    inventory   = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_inventory.csv"), bucket, s3,  log)
    promotions  = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_promotions.csv"), bucket, s3, log)
    reviews     = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_reviews.csv"), bucket, s3,    log)
    suppliers   = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_suppliers.csv"), bucket, s3,  log)
    warehouses  = load_table_s3(os.path.join(INPUT_DIR, "ecommerce_warehouses.csv"), bucket, s3, log)

    # ------------------------------------------------------------------ #
    # 2. CORRECCIONES DE TIPADO                                           #
    # ------------------------------------------------------------------ #
    log.info("--- CORRECCIONES DE TIPADO ---")

    if orders is not None:
        orders = fix_types(orders, date_cols=["order_date"])
        log.debug("orders: 'order_date' convertida a datetime")

    if promotions is not None:
        date_cols_promo = [
            c for c in promotions.columns
            if any(k in c.lower() for k in ("date", "start", "end"))
        ]
        promotions = fix_types(promotions, date_cols=date_cols_promo)
        log.debug("promotions: columnas de fecha convertidas → %s", date_cols_promo)

    # ------------------------------------------------------------------ #
    # 3. CHEQUEOS DE CALIDAD                                              #
    # ------------------------------------------------------------------ #
    log.info("--- CHEQUEOS DE CALIDAD ---")

    table_meta = [
        (order_items, "order_items", "order_item_id"),
        (orders,      "orders",      "order_id"),
        (customers,   "customers",   "customer_id"),
        (products,    "products",    "product_id"),
        (brands,      "brands",      "brand_id"),
        (categories,  "categories",  "category_id"),
        (inventory,   "inventory",   "inventory_id"),
        (promotions,  "promotions",  "promotion_id"),
        (reviews,     "reviews",     "review_id"),
        (suppliers,   "suppliers",   "supplier_id"),
        (warehouses,  "warehouses",  "warehouse_id"),
    ]

    for df, name, pk in table_meta:
        if df is None:
            log.warning("Tabla '%s' no disponible, se omite el chequeo", name)
            continue
        check_quality(df, name, log, pk_col=pk)

    # Chequeos específicos por tabla
    if inventory is not None:
        qty_cols = [
            c for c in inventory.columns
            if any(k in c.lower() for k in ("quantity", "stock"))
        ]
        check_numeric_range(inventory, qty_cols, "inventory", log, low=0)

    if promotions is not None:
        disc_cols = [
            c for c in promotions.columns
            if any(k in c.lower() for k in ("discount", "pct"))
        ]
        check_numeric_range(promotions, disc_cols, "promotions", log, low=0, high=100)

    if reviews is not None:
        rating_cols = [
            c for c in reviews.columns
            if any(k in c.lower() for k in ("rating", "score"))
        ]
        check_numeric_range(reviews, rating_cols, "reviews", log, low=1, high=5)

    # ------------------------------------------------------------------ #
    # 4. ANALÍTICA AGREGADA  →  CSV                                      #
    # ------------------------------------------------------------------ #
    log.info("--- ANALÍTICA AGREGADA (CSV) ---")

    analytics = build_analytics(orders, order_items, customers, products, log)
    for fname, df_agg in analytics.items():
        write_csv_s3(df_agg, os.path.join(OUT_CSV, f"{fname}.csv"), bucket, s3, log)

    # ------------------------------------------------------------------ #
    # 5. MODELO EN ESTRELLA LIMPIO  →  PARQUET                           #
    # ------------------------------------------------------------------ #
    log.info("--- MODELO EN ESTRELLA (PARQUET) ---")

    star_schema = {
        "fact_order_items": order_items,
        "fact_orders":      orders,
        "dim_customers":    customers,
        "dim_products":     products,
        "dim_brands":       brands,
        "dim_categories":   categories,
        "dim_inventory":    inventory,
        "dim_promotions":   promotions,
        "dim_reviews":      reviews,
        "dim_suppliers":    suppliers,
        "dim_warehouses":   warehouses,
    }

    for table_name, df in star_schema.items():
        if df is None:
            log.warning("Tabla '%s' no disponible, no se escribe parquet", table_name)
            continue
        write_parquet_s3(df, os.path.join(OUT_PARQUET, f"{table_name}.parquet"), bucket, s3, log)

    log.info("=== FIN ETL S3 ===")


if __name__ == "__main__":
    main()