# Pipeline ETL — API REST con Python

Pipeline de datos que consume una API REST de ecommerce, transforma los datos y los persiste en formato Parquet particionado. Construido siguiendo patrones profesionales de Data Engineering.

## Arquitectura

```
API REST → Extract → Transform → Load → Parquet (particionado)
```

## Stack tecnológico

| Tecnología | Uso |
|---|---|
| Python 3.x | Lenguaje principal |
| requests | Consumo de API REST |
| pandas | Transformación de datos |
| pyarrow | Serialización Parquet |
| tenacity | Reintentos automáticos |
| python-dotenv | Manejo de secrets |

## Estructura del proyecto

```
pipeline-api-rest/
├── src/
│   └── pipeline.py      # ETL completo (Extract, Transform, Load)
├── data/                # Output — generado al correr el pipeline
│   ├── orders_enriched/ # Particionado por year/month
│   ├── products_enriched/
│   └── sales_summary/
├── .env                 # Secrets locales (no versionado)
├── .gitignore
├── requirements.txt
└── README.md
```

## Dataset

La API provee un dataset completo de ecommerce con 11 tablas relacionadas:

| Tabla | Descripción |
|---|---|
| orders | Órdenes de compra |
| order_items | Ítems por orden |
| customers | Clientes |
| products | Catálogo de productos |
| categories / brands | Clasificación de productos |
| inventory | Stock por depósito |
| promotions | Campañas y descuentos |
| suppliers / warehouses | Cadena de suministro |
| reviews | Reseñas de productos |

## Tablas analíticas generadas

**orders_enriched** — Órdenes enriquecidas con datos del cliente y promoción aplicada. Particionado por `year/month` para consultas eficientes.

**products_enriched** — Catálogo completo con categoría, marca, proveedor, stock consolidado de todos los depósitos y margen de ganancia calculado.

**sales_summary** — Ranking de productos por revenue total, unidades vendidas y cantidad de órdenes.

## Patrones implementados

- ✅ Variables de entorno para secrets (nunca hardcodeados)
- ✅ Logging profesional con timestamps y niveles
- ✅ Manejo de errores HTTP y de red
- ✅ Reintentos automáticos con backoff exponencial (tenacity)
- ✅ Timeouts en todas las requests
- ✅ Almacenamiento en Parquet particionado

## Instalación y uso

```bash
# 1. Clonar el repositorio
git clone https://github.com/Pirez10/pipeline-api-rest.git
cd pipeline-api-rest

# 2. Instalar dependencias
pip install -r requirements.txt

# 3. Configurar credenciales
cp .env.example .env
# Editar .env con tus credenciales

# 4. Correr el pipeline
py src/pipeline.py
```

## Variables de entorno

Crear un archivo `.env` en la raíz con las siguientes variables:

```
EMAIL=tu-email@ejemplo.com
API_KEY=tu-api-key
BASE_URL=https://iansaura.com/api/datasets.php
```

## Autor

Franco Pirez — [LinkedIn](www.linkedin.com/in/ing-franco-pirez) · [GitHub](https://github.com/Pirez10)