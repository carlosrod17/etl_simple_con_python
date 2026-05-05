# E-Commerce Data Scouting

Proyecto de exploración y validación de calidad sobre un modelo de datos de e-commerce.  
Incluye un notebook de scouting interactivo y un script Python listo para ejecutarse en pipeline.

```
data/                         ← CSVs de entrada
output/
  csv/                        ← Tablas analíticas agregadas
  parquet/                    ← Modelo en estrella limpio
scouting.ipynb                ← Notebook de exploración
etl.py                        ← Script de producción
```

---

## Fuentes de datos

Todos los ficheros de entrada son CSV ubicados en `data/`. El modelo sigue una arquitectura en estrella con dos tablas de hechos y nueve dimensiones.

**Tablas de hechos**

| Fichero | Descripción | Clave |
|---|---|---|
| `ecommerce_order_items.csv` | Líneas de producto dentro de cada pedido | `order_item_id` |
| `ecommerce_orders.csv` | Cabecera de pedidos con fecha, estado y cliente | `order_id` |

**Tablas dimensionales**

| Fichero | Descripción | Clave |
|---|---|---|
| `ecommerce_customers.csv` | Perfil de clientes | `customer_id` |
| `ecommerce_products.csv` | Catálogo de productos | `product_id` |
| `ecommerce_brands.csv` | Marcas | `brand_id` |
| `ecommerce_categories.csv` | Jerarquía de categorías (padre-hijo) | `category_id` |
| `ecommerce_inventory.csv` | Stock por producto y almacén | `inventory_id` |
| `ecommerce_promotions.csv` | Descuentos y promociones | `promotion_id` |
| `ecommerce_reviews.csv` | Valoraciones de productos | `review_id` |
| `ecommerce_suppliers.csv` | Proveedores | `supplier_id` |
| `ecommerce_warehouses.csv` | Almacenes de distribución | `warehouse_id` |

---

## Scouting (notebook)

El fichero `scouting.ipynb` realiza una exploración interactiva tabla a tabla.  
Para cada tabla se ejecutan los siguientes chequeos mediante la función `scout()`:

- **Forma** — número de filas y columnas
- **Tipos de dato** — dtype por columna
- **Nulos** — recuento absoluto y porcentaje por columna
- **Duplicados** — filas completas y duplicados sobre la clave primaria
- **Estadísticas descriptivas** — para columnas numéricas
- **Vista previa** — primeras 5 filas

Chequeos adicionales específicos por tabla:

| Tabla | Chequeo extra |
|---|---|
| `inventory` | Cantidades negativas en columnas de stock |
| `promotions` | Descuentos fuera del rango `[0, 100]` |
| `reviews` | Ratings fuera del rango `[1, 5]` y distribución de valores |

Al final del notebook hay una sección **13. Analítica de datos** con las primeras consultas de negocio (ver sección Analítica más abajo).

---

## Correcciones aplicadas

Durante la carga se aplican las siguientes transformaciones de tipado:

| Tabla | Columna(s) | Corrección |
|---|---|---|
| `orders` | `order_date` | `object` → `datetime64` |
| `promotions` | Columnas que contienen `date`, `start` o `end` en el nombre | `object` → `datetime64` |

Las conversiones usan `errors='coerce'`: los valores que no pueden parsearse se convierten en `NaT` y quedan registrados como advertencia en el log.

Para los chequeos de rango numérico (inventory, promotions, reviews) se aplica `pd.to_numeric(..., errors='coerce')` antes de comparar, lo que evita errores de tipo cuando una columna numérica se ha leído como `object`.

---

## Analítica

Las siguientes tablas agregadas se generan a partir de las tablas de hechos y se escriben en `output/csv/`:

### `top_customers.csv`
Top 5 clientes por gasto total (`total_amount` acumulado en `orders`).  
Incluye atributos de perfil: `email`, `phone`, `country`, `segment`.  
Útil para identificar clientes de alto valor (HVC) y segmentar acciones de retención.

### `top_product.csv`
Producto con mayor número de unidades vendidas (`quantity` acumulada en `order_items`).  
Incluye el detalle completo de `products`.  
Punto de partida para análisis de demanda y gestión de inventario.

### `monthly_sales.csv`
Evolución del `total_amount` agrupado por mes (`YYYYMM`) en orden cronológico.  
Permite detectar estacionalidad, tendencias de crecimiento y caídas puntuales.

---

## Guardado

El script `scouting.py` escribe dos tipos de salida:

### Tablas analíticas — `output/csv/`

```
output/csv/
  top_customers.csv
  top_product.csv
  monthly_sales.csv
```

### Modelo en estrella — `output/parquet/`

```
output/parquet/
  fact_order_items.parquet
  fact_orders.parquet
  dim_customers.parquet
  dim_products.parquet
  dim_brands.parquet
  dim_categories.parquet
  dim_inventory.parquet
  dim_promotions.parquet
  dim_reviews.parquet
  dim_suppliers.parquet
  dim_warehouses.parquet
```

Los directorios de salida se crean automáticamente si no existen.  
Si una tabla no pudo cargarse, se omite su fichero de salida y se registra un warning en el log.

---

## Ejecución

```bash
pip install -r requirements.txt

python scouting.py                    # log nivel INFO
python scouting.py --log-level DEBUG  # log detallado
```

Las rutas de entrada y salida están definidas como constantes al inicio de `scouting.py`:

```python
INPUT_DIR   = Path("data")
OUT_CSV     = Path("output/csv")
OUT_PARQUET = Path("output/parquet")
```