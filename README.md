![Olist Marketplace Banner](docs/banner_olist.jpg)

<h1 align="left">
🛒 Olist Marketplace — End-to-End Data Analytics
</h1>

<p align="left">
Solución analítica <em>end-to-end</em> sobre los <strong>11 datasets públicos de Olist</strong> (e-commerce brasileño y embudo de marketing, 2016–2018), construida con <strong>Databricks (Python, Spark SQL y Unity Catalog)</strong>, <strong>Power BI</strong> y <strong>Power Automate</strong>.
</p>

<p align="left">
  <strong>👥 Colaboradores:</strong> Diego Gamero · Cynthia Falero
</p>

---

## 📖 Resumen

Olist es un marketplace brasileño que conecta pequeños vendedores con grandes tiendas en línea. Este proyecto integra, limpia y modela los **11 archivos CSV públicos** de e-commerce y marketing bajo una **arquitectura Medallion** en Databricks, publica un **modelo estrella** (4 dimensiones y 3 tablas de hechos) en Power BI y automatiza una **alerta diaria en Power Automate** cuando el porcentaje de entregas tardías supera el **10 %**.

---

## 🎯 Objetivo del Proyecto

Construir un flujo analítico completo de punta a punta que permita a la dirección responder cuatro preguntas clave del negocio:

- **Facturación vs. cobranza:** medir cuánto se factura en ítems frente a lo que realmente se cobra en pagos.
- **Desempeño logístico:** identificar dónde y cuándo fallan las entregas y detectar picos de retraso.
- **Satisfacción del cliente:** cuantificar cómo afectan las entregas tardías el puntaje de reseñas.
- **Embudo comercial:** unificar vendedores de e-commerce y marketing sin perder registros (`id_fuente`) y medir la conversión de *leads* a vendedores activos.
- **Monitoreo automatizado:** registrar incidencias en Excel (OneDrive) y enviar alertas por Outlook cuando las entregas tardías superen el **10 %**.

---

## 🛠 Herramientas utilizadas

<p align="center">

<img src="https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white" alt="Databricks">
<img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python">
<img src="https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white" alt="Pandas">
<img src="https://img.shields.io/badge/Apache_Spark_SQL-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="Spark SQL">
<img src="https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black" alt="Power BI">
<img src="https://img.shields.io/badge/Power_Automate-0066FF?style=for-the-badge&logo=powerautomate&logoColor=white" alt="Power Automate">
<img src="https://img.shields.io/badge/GitHub-181717?style=for-the-badge&logo=github&logoColor=white" alt="GitHub">

</p>

---

## 📂 Estructura del Proyecto

- [🏗 Arquitectura de la solución](#2-arquitectura-de-la-solución)
- [🚀 Instrucciones para reproducir](#4-instrucciones-para-reproducir)
- [🔍 Hallazgos clave del EDA y reglas de calidad](#5-hallazgos-clave-del-eda-y-reglas-de-calidad)
- [📚 Diccionario de datos — Capa Oro](#6-diccionario-de-datos--capa-oro-workspaceolist_oro)
- [📊 KPIs del negocio (Power BI — Medidas DAX)](#7-kpis-del-negocio-power-bi--medidas-dax)
- [📌 Evidencia de ejecución y resultados](#8-evidencia-de-ejecución-y-resultados)
- [📌 Conclusiones](#-conclusiones)

---

## 2. Arquitectura de la solución

```mermaid
flowchart LR
    subgraph Fuentes["📦 Origen y Landing"]
        direction TB
        K["🌐 Kaggle\n9 CSV E-commerce + 2 CSV Marketing"]
        L["📁 Unity Catalog Volume\n/Volumes/workspace/olist_bronce/archivos"]
        K --> L
    end

    subgraph Medallion["⚙️ Databricks Lakehouse (Medallion)"]
        direction LR
        B[("🥉 Bronze\nolist_bronce\n11 tablas texto")]
        S[("🥈 Silver\nolist_plata\nLimpieza + id_fuente")]
        G[("🥇 Gold\nolist_oro\n4 dim_ + 3 fact_")]
        C["🛡️ 04_controles\nVista v_cuarentena"]

        B -->|"02_plata_*"| S
        S -->|"03_oro_*"| G
        S -->|"Filas marcadas"| C
    end

    subgraph Consumo["📊 Consumo y Alerta"]
        direction TB
        PBI["📈 Power BI Service\nModelo Importar + DAX"]
        PA["🚨 Power Automate\n9:00 a. m. UTC-5 (KPI > 10 %)"]
        OUT["📨 Excel (OneDrive) + Outlook"]
        PBI --> PA --> OUT
    end

    L -->|"01_carga_bronce"| B
    G -->|"SQL Warehouse"| PBI

    classDef source fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef bronze fill:#EFEBE9,stroke:#6D4C41,stroke-width:2px,color:#3E2723
    classDef silver fill:#ECEFF1,stroke:#455A64,stroke-width:2px,color:#263238
    classDef gold fill:#FFF8E1,stroke:#F9A825,stroke-width:2px,color:#5D4037
    classDef control fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px,color:#1B5E20
    classDef bi fill:#EDE7F6,stroke:#5E35B1,stroke-width:2px,color:#311B92
    classDef alert fill:#FFEBEE,stroke:#C62828,stroke-width:2px,color:#7F0000

    class K,L source
    class B bronze
    class S silver
    class G gold
    class C control
    class PBI bi
    class PA,OUT alert
```

---

## 3. Estructura de carpetas y notebooks

```text
Project_Marketplace/
├── README.md
├── docs/
│   ├── banner_olist.jpg                  # Banner principal del repositorio
│   ├── job_exitoso.jpg                   # Evidencia de ejecución del Job en Databricks
│   └── dashboard/                        # Capturas de las páginas del dashboard
├── notebooks/
│   ├── 00_eda_python.ipynb               # EDA y calidad de datos con pandas
│   ├── 01_carga_bronce.ipynb             # Ingesta de los 11 CSV a workspace.olist_bronce
│   ├── 02_plata_clientes.ipynb           # Limpieza de clientes, geolocalización, pagos y reseñas
│   ├── 02_plata_vendedores.ipynb         # Unificación de vendedores (e-commerce + marketing) con id_fuente
│   ├── 02_plata_ventas.ipynb             # Limpieza de pedidos, ítems y productos
│   ├── 03_oro_clientes.ipynb             # dim_clientes, fact_pagos, fact_resenas
│   ├── 03_oro_vendedores.ipynb           # dim_vendedores, dim_fecha
│   ├── 03_oro_ventas.ipynb               # dim_productos, fact_ventas
│   └── 04_controles.ipynb                # Vista olist_plata.v_cuarentena
├── powerbi/
│   ├── BI_OLIST.pbix                     # Archivo del informe Power BI
│   └── modelo_estrella.png               # Captura del modelo estrella
├── power_automate/                       # Capturas del flujo, Excel y alerta Outlook
└── .gitignore                            # Excluye *.csv y credenciales
```

---

## 4. Instrucciones para reproducir

### Paso 1: Descargar los 11 CSV
Descarga los dos datasets públicos de Kaggle y súbelos al volumen de Unity Catalog `/Volumes/workspace/olist_bronce/archivos`:
- **Brazilian E-Commerce Public Dataset by Olist** (9 CSV: `orders`, `order_items`, `order_payments`, `order_reviews`, `customers`, `products`, `sellers`, `geolocation`, `product_category_name_translation`).
- **Marketing Funnel by Olist** (2 CSV: `marketing_qualified_leads`, `closed_deals`).

### Paso 2: Crear esquemas en Unity Catalog
Crea en Databricks SQL:
- `workspace.olist_bronce`
- `workspace.olist_plata`
- `workspace.olist_oro`

### Paso 3: Orden de ejecución (Job diario 8:00 a. m. UTC-5)
*(Nota: `00_eda_python.ipynb` es exploratorio, previo al pipeline, y no forma parte del Job diario).*

1. `01_carga_bronce`
2. En paralelo: `02_plata_ventas` y `02_plata_clientes`
3. `02_plata_vendedores`
4. En paralelo: `03_oro_ventas`, `03_oro_clientes` y `03_oro_vendedores`
5. `04_controles`

---

## 5. Hallazgos clave del EDA y reglas de calidad

- **Unificación de vendedores (`seller_id`):** `2,715` solo en e-commerce, `462` solo en marketing y `380` en ambas fuentes = **`3,557` vendedores únicos** conservados en `olist_plata.vendedores` mediante `FULL OUTER JOIN` y la columna `id_fuente`.
- **Cuarentena en Silver (`en_cuarentena = TRUE`):**
  - `pedidos`: `197` registros (`8` pedidos `delivered` sin fecha de entrega, `166` con envío al transportista anterior a la compra y `23` con entrega al cliente anterior al envío al transportista).
  - `resenas`: `814` registros con `review_id` duplicado marcados mediante `ROW_NUMBER()` (se conserva la primera ocurrencia).
  - `pagos`: `11` registros (`tipo_pago = 'not_defined'`, `monto <= 0` o `cuotas < 1`).
- **Categorías sin traducción:** `610` productos sin categoría (`'sin_categoria'`) y `13` productos en `2` categorías sin traducción (`pc_gamer` y `portateis_cozinha_e_preparadores_de_alimentos` → `'sin_traduccion'`).
- **Umbral de alerta de entregas tardías:** En el análisis mensual, los meses regulares oscilan entre `3 %` y `8 %`, mientras que los picos críticos superan el `10 %` (`2018-03`: **21.36 %**, `2018-02`: **16.00 %**, `2017-11`: **14.31 %**, `2018-08`: **10.39 %**). Por ello se fija un **umbral del 10 %**.
- **Metas definidas con negocio:**

  | KPI | Meta | Origen |
  | :--- | :--- | :--- |
  | `% entregas tardías` | ≤ 10 % | Análisis mensual (EDA) |
  | `Tiempo promedio de entrega` | ≤ 12 días | Definida con negocio |
  | `Puntaje promedio de reseña` | ≥ 4.0 | Definida con negocio |
  | `% reseñas negativas` (1–2) | ≤ 15 % | Definida con negocio |

---

## 6. Diccionario de datos — Capa Oro (`workspace.olist_oro`)

```mermaid
flowchart TB
    DC["👤 dim_clientes\n96,096 filas"]
    DF["📅 dim_fecha\n1,096 filas"]
    DP["📦 dim_productos\n32,951 filas"]
    DV["🏪 dim_vendedores\n3,557 filas"]

    FV["🛒 fact_ventas\n1 fila / ítem"]
    FP["💳 fact_pagos\n1 fila / pago"]
    FR["⭐ fact_resenas\n1 fila / reseña"]

    DP -->|"1 : *"| FV
    DV -->|"1 : *"| FV
    DC -->|"1 : *"| FV
    DC -->|"1 : *"| FP
    DC -->|"1 : *"| FR
    DF -->|"1 : *"| FV
    DF -->|"1 : *"| FP
    DF -->|"1 : *"| FR

    classDef dim fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef fact fill:#FFF8E1,stroke:#EF6C00,stroke-width:2px,color:#4E342E

    class DC,DF,DP,DV dim
    class FV,FP,FR fact
```

### Resumen de tablas Gold

| Tabla | Tipo | Granularidad | Llave primaria |
| :--- | :--- | :--- | :--- |
| `dim_clientes` | Dimensión | 1 fila por cliente real (96,096 filas) | `customer_unique_id` |
| `dim_productos` | Dimensión | 1 fila por producto (32,951 filas) | `product_id` |
| `dim_vendedores` | Dimensión | 1 fila por vendedor (3,557 filas) | `seller_id` |
| `dim_fecha` | Dimensión | 1 fila por día (1,096 filas) | `fecha` |
| `fact_ventas` | Hecho | 1 fila por ítem de pedido | `order_id` + `order_item_id` |
| `fact_pagos` | Hecho | 1 fila por pago de pedido | `order_id` + `secuencia_pago` |
| `fact_resenas` | Hecho | 1 fila por reseña única | `review_id` |

### Dimensiones (4)

#### `dim_clientes`
| Columna | Tipo | Rol | Descripción | Origen |
| :--- | :--- | :--- | :--- | :--- |
| `customer_unique_id` | STRING | PK | Identificador único del cliente real | `olist_customers_dataset` |
| `codigo_postal` | STRING | Atributo | Prefijo postal de 5 dígitos | `olist_customers_dataset` |
| `ciudad` | STRING | Atributo | Ciudad normalizada | `olist_customers_dataset` |
| `estado` | STRING | Atributo | Sigla del estado (UF) | `olist_customers_dataset` |
| `lat` | DOUBLE | Atributo | Latitud promedio del código postal | `olist_geolocation_dataset` |
| `lng` | DOUBLE | Atributo | Longitud promedio del código postal | `olist_geolocation_dataset` |

#### `dim_productos`
| Columna | Tipo | Rol | Descripción | Origen |
| :--- | :--- | :--- | :--- | :--- |
| `product_id` | STRING | PK | Identificador único del producto | `olist_products_dataset` |
| `categoria_pt` | STRING | Atributo | Categoría en portugués (`'sin_categoria'` si nula) | `olist_products_dataset` |
| `categoria_en` | STRING | Atributo | Categoría en inglés (`'sin_traduccion'` si falta) | `product_category_name_translation` |
| `longitud_nombre` | BIGINT | Atributo | Largo del nombre del producto | `olist_products_dataset` |
| `longitud_descripcion` | BIGINT | Atributo | Largo de la descripción | `olist_products_dataset` |
| `fotos` | BIGINT | Atributo | Cantidad de fotos | `olist_products_dataset` |
| `peso_g` | DOUBLE | Atributo | Peso en gramos | `olist_products_dataset` |
| `largo_cm` | DOUBLE | Atributo | Largo en centímetros | `olist_products_dataset` |
| `alto_cm` | DOUBLE | Atributo | Alto en centímetros | `olist_products_dataset` |
| `ancho_cm` | DOUBLE | Atributo | Ancho en centímetros | `olist_products_dataset` |

#### `dim_vendedores`
| Columna | Tipo | Rol | Descripción | Origen |
| :--- | :--- | :--- | :--- | :--- |
| `seller_id` | STRING | PK | Identificador único del vendedor | `olist_sellers_dataset` + `olist_closed_deals_dataset` |
| `id_fuente` | STRING | Atributo | Origen (`e-commerce`, `marketing`, `ambas`) | Derivada (`FULL OUTER JOIN`) |
| `zip_code` | STRING | Atributo | Prefijo postal como texto | `olist_sellers_dataset` |
| `city` | STRING | Atributo | Ciudad normalizada | `olist_sellers_dataset` + `olist_geolocation_dataset` |
| `state` | STRING | Atributo | Sigla del estado (UF) | `olist_sellers_dataset` |
| `lat` | DOUBLE | Atributo | Latitud promedio del código postal | `olist_geolocation_dataset` |
| `lng` | DOUBLE | Atributo | Longitud promedio del código postal | `olist_geolocation_dataset` |
| `won_date` | DATE | Atributo | Fecha de cierre comercial (B2B) | `olist_closed_deals_dataset` |
| `first_contact_date` | DATE | Atributo | Fecha de primer contacto del lead | `olist_marketing_qualified_leads_dataset` |
| `business_segment` | STRING | Atributo | Segmento de negocio del vendedor | `olist_closed_deals_dataset` |
| `lead_type` | STRING | Atributo | Tipo de lead | `olist_closed_deals_dataset` |
| `business_type` | STRING | Atributo | Tipo de negocio | `olist_closed_deals_dataset` |
| `origin` | STRING | Atributo | Canal de adquisición del lead | `olist_marketing_qualified_leads_dataset` |

#### `dim_fecha`
| Columna | Tipo | Rol | Descripción | Origen |
| :--- | :--- | :--- | :--- | :--- |
| `fecha` | DATE | PK | Fecha calendario (`2016-01-01` a `2018-12-31`) | Generada (`SEQUENCE` / `EXPLODE`) |
| `anio` | INT | Atributo | Año calendario | Derivada |
| `mes_num` | INT | Atributo | Número de mes (1–12) | Derivada |
| `nombre_mes` | STRING | Atributo | Nombre del mes | Derivada |
| `anio_mes` | STRING | Atributo | Periodo en formato `yyyy-MM` | Derivada |
| `trimestre` | INT | Atributo | Trimestre (1–4) | Derivada |
| `dia_semana_num` | INT | Atributo | Número del día de la semana | Derivada |
| `dia_semana` | STRING | Atributo | Nombre del día de la semana | Derivada |

### Tablas de Hechos (3)

#### `fact_ventas`
| Columna | Tipo | Rol | Descripción | Origen |
| :--- | :--- | :--- | :--- | :--- |
| `order_id` | STRING | PK | Identificador del pedido | `olist_order_items_dataset` |
| `order_item_id` | BIGINT | PK | Número secuencial del ítem dentro del pedido | `olist_order_items_dataset` |
| `customer_unique_id` | STRING | FK | Llave hacia `dim_clientes` | `olist_customers_dataset` |
| `product_id` | STRING | FK | Llave hacia `dim_productos` | `olist_order_items_dataset` |
| `seller_id` | STRING | FK | Llave hacia `dim_vendedores` | `olist_order_items_dataset` |
| `fecha_compra` | DATE | FK | Llave hacia `dim_fecha` | `olist_orders_dataset` |
| `order_status` | STRING | Atributo | Estado del pedido | `olist_orders_dataset` |
| `fecha_estimada_entrega` | DATE | Atributo | Fecha estimada de entrega al cliente | `olist_orders_dataset` |
| `fecha_entrega_cliente` | DATE | Atributo | Fecha real de entrega al cliente | `olist_orders_dataset` |
| `dias_entrega` | INT | Métrica | Días entre compra y entrega al cliente | Derivada (`DATEDIFF`) |
| `es_tardia` | BOOLEAN | Atributo | `TRUE` si se entregó después de la fecha estimada | Derivada |
| `price` | DOUBLE | Métrica | Precio del ítem | `olist_order_items_dataset` |
| `freight_value` | DOUBLE | Métrica | Costo de flete del ítem | `olist_order_items_dataset` |
| `monto_total` | DOUBLE | Métrica | Suma de precio y flete | Derivada (`price + freight_value`) |

#### `fact_pagos`
| Columna | Tipo | Rol | Descripción | Origen |
| :--- | :--- | :--- | :--- | :--- |
| `order_id` | STRING | PK | Identificador del pedido | `olist_order_payments_dataset` |
| `secuencia_pago` | BIGINT | PK | Número secuencial del pago en el pedido | `olist_order_payments_dataset` |
| `customer_unique_id` | STRING | FK | Llave hacia `dim_clientes` | `olist_orders_dataset` + `olist_customers_dataset` |
| `fecha_compra` | DATE | FK | Llave hacia `dim_fecha` | `olist_orders_dataset` |
| `tipo_pago` | STRING | Atributo | Método de pago (`credit_card`, `boleto`, etc.) | `olist_order_payments_dataset` |
| `cuotas` | BIGINT | Métrica | Número de cuotas del pago | `olist_order_payments_dataset` |
| `monto` | DOUBLE | Métrica | Valor pagado | `olist_order_payments_dataset` |

#### `fact_resenas`
| Columna | Tipo | Rol | Descripción | Origen |
| :--- | :--- | :--- | :--- | :--- |
| `review_id` | STRING | PK | Identificador único de la reseña | `olist_order_reviews_dataset` |
| `order_id` | STRING | Atributo | Identificador del pedido asociado | `olist_order_reviews_dataset` |
| `customer_unique_id` | STRING | FK | Llave hacia `dim_clientes` | `olist_orders_dataset` + `olist_customers_dataset` |
| `fecha_resena` | DATE | FK | Llave hacia `dim_fecha` (fecha de creación) | `olist_order_reviews_dataset` |
| `puntaje` | BIGINT | Métrica | Calificación del cliente (1 a 5) | `olist_order_reviews_dataset` |
| `tiene_comentario` | BOOLEAN | Atributo | Indica si el cliente dejó comentario escrito | Derivada |
| `dias_respuesta` | INT | Métrica | Días hasta la respuesta de la encuesta | Derivada (`DATEDIFF`) |

---

## 7. KPIs del negocio (Power BI — Medidas DAX)

| KPI | Definición y cálculo (DAX) | Pregunta de negocio que responde |
| :--- | :--- | :--- |
| **Monto facturado** | `SUM(fact_ventas[monto_total])` | ¿Cuánto vende la plataforma en bruto por periodo y categoría? |
| **Monto cobrado** | `SUM(fact_pagos[monto])` | ¿Cuánto dinero ingresa efectivamente por pagos? |
| **Brecha facturado vs cobrado** | `[Monto facturado] - [Monto cobrado]` | ¿Existe diferencia entre lo facturado en ítems y lo cobrado? |
| **Ticket promedio** | `DIVIDE([Monto cobrado], DISTINCTCOUNT(fact_ventas[order_id]))` | ¿Cuál es el gasto promedio por pedido? |
| **Tiempo promedio de entrega** | `AVERAGEX(VALUES(fact_ventas[order_id]), ...)` sobre pedidos entregados | ¿Cuántos días tarda en llegar un pedido al cliente? |
| **% entregas tardías** | `DIVIDE([Pedidos tardíos], [Pedidos entregados])` *(meta ≤ 10 %)* | ¿Qué proporción de entregas supera la fecha prometida? |
| **Puntaje promedio de reseña** | `AVERAGE(fact_resenas[puntaje])` | ¿Cuál es el nivel general de satisfacción del cliente (1 a 5)? |
| **% reseñas negativas** | `DIVIDE([Reseñas puntaje 1–2], COUNTROWS(fact_resenas))` | ¿Qué porcentaje de clientes reporta mala experiencia? |
| **Cuotas promedio** | `AVERAGE(fact_pagos[cuotas])` | ¿En cuántas cuotas financian sus compras los clientes? |

---

## 8. Evidencia de ejecución y resultados

### Orquestación del Job en Databricks (8 tareas, ejecución satisfactoria en 2m 46s)
![Job Databricks exitoso](docs/job_exitoso.jpg)

**Por qué el grafo tiene estas dependencias:**
1. **`02_plata_clientes` y `02_plata_ventas` en paralelo:** ambas leen únicamente de `olist_bronce`, por lo que pueden ejecutarse al mismo tiempo tras `01_carga_bronce`.
2. **`02_plata_vendedores` espera a `02_plata_clientes`:** enriquece a los vendedores mediante `LEFT JOIN` con `olist_plata.geolocalizacion`, generada en `02_plata_clientes`.
3. **Capa Oro (`03_oro_*`) espera a toda la capa Plata y corre en paralelo:** `fact_ventas` requiere `clientes_pedido` (de `02_plata_clientes`), mientras que `fact_pagos` y `fact_resenas` requieren `pedidos` (de `02_plata_ventas`). Como las 3 tareas de Oro solo consumen de Plata, se ejecutan en paralelo.
4. **`04_controles` al final:** valida `v_cuarentena`, cero duplicados en dimensiones y cero huérfanos en hechos sobre la capa Oro recién actualizada.

### Modelo estrella en Power BI (`4 dim_ + 3 fact_`, relaciones `1 → *` unidireccionales)
![Modelo estrella Power BI](powerbi/modelo_estrella.png)

### Dashboard en Power BI (5 páginas + detalle)

Todas las páginas comparten la misma estructura: menú lateral de navegación, selector de **año** (2018 por defecto), una línea con los **filtros aplicados** y la fecha de **última actualización**, **8 tarjetas KPI por página** con su variación frente al año anterior y su meta (en rojo cuando se incumple y como línea punteada en los gráficos mensuales), y los visuales propios de cada área. Las capturas están en [`docs/dashboard/`](docs/dashboard/).

#### 1. Resumen ejecutivo — ¿cuánto se factura frente a lo que se cobra?
En **2018** (datos hasta el 29/08/2018), se facturaron **R$ 9 mill.** (`+143.0 %` vs. 2017) y se cobraron **R$ 9 mill.** (`+140.5 %` vs. 2017), dejando una **brecha mínima de -R$ 51 mil** sobre **54 mil pedidos** (ticket promedio de **R$ 161.75**). En el mismo periodo, las entregas tardías promedian **9.39 %** (dentro de la meta de 10 %, aunque con picos en febrero y marzo), mientras que las reseñas negativas alcanzan **15.13 %** (por encima de la meta de 15 %).

![Resumen ejecutivo](docs/dashboard/01_resumen.png)

#### 2. Desempeño de entregas — ¿dónde y cuándo fallan las entregas?
El **cuándo** en la línea mensual (pico de **21.36 %** en `2018-03`) y el **dónde** por estado del cliente (AL, MA, CE) y por categoría de producto.

![Desempeño de entregas](docs/dashboard/02_entregas.png)

#### 3. Satisfacción del cliente — ¿cómo afectan los retrasos a la satisfacción?
Una entrega tardía baja el puntaje de reseña de **4.30 a 2.57**; se acompaña con la evolución mensual frente a la meta de 4.0 y la distribución de reseñas.

![Satisfacción del cliente](docs/dashboard/03_satisfaccion.png)

#### 4. Pagos y cobranza
Monto cobrado por mes, por tipo de pago (78.8 % con tarjeta) y por número de cuotas.

![Pagos y cobranza](docs/dashboard/04_pagos.png)

#### 5. Vendedores y embudo — ¿qué % de leads se convierte en vendedor activo?
Embudo comercial de captación de vendedores (cifras históricas, coinciden con los cruces del EDA):

| Etapa | Vendedores | Conversión |
| :--- | ---: | :--- |
| Leads calificados por marketing (MQL) | 8,000 | — |
| Cerraron trato con Olist | 842 | 10.5 % de los leads |
| Realizaron al menos una venta | 380 | 45.1 % de los cerrados · **4.75 % de los leads** |

> La base del embudo (8,000 leads) se lee de `olist_bronce.marketing_qualified_leads`: los 7,158 leads que no cerraron trato nunca llegaron a ser vendedores, por lo que no forman parte de `dim_vendedores` ni del modelo estrella de Oro.

![Vendedores y embudo](docs/dashboard/05_vendedores.png)

#### Panel de filtros
El ícono de filtro del menú lateral despliega un panel horizontal (año-mes, estado del cliente, categoría y tres filtros propios de cada página) que se aplica a todas las páginas; el botón inferior restablece los filtros.

![Panel de filtros](docs/dashboard/06_filtros.png)

#### Detalle de pedidos (*drillthrough*)
Clic derecho sobre un mes de cualquier gráfico → **Obtener detalles** abre la lista de pedidos de ese mes (ejemplo: `2018-03`, 7,188 pedidos por R$ 1,155,127) para validar las cifras.

![Detalle de pedidos](docs/dashboard/07_detalle.png)

### Automatización y alertas en Power Automate (`Alerta entregas tardias Olist`)
Flujo programado que consulta el modelo publicado en Power BI Service mediante DAX; al superar el umbral del **10 %** (valor registrado en el periodo evaluado: **14.31 %**), registra la incidencia en Excel (`incidencias_entregas` en OneDrive) y envía una alerta por Outlook con el enlace directo al informe:

- **Flujo en ejecución:**
  ![Flujo Power Automate](power_automate/01_flujo_ejecucion.png)

- **Historial de ejecuciones:**
  ![Historial de ejecuciones](power_automate/02_historial_ejecuciones.png)

- **Registro en Excel (OneDrive):**
  ![Registro en Excel](power_automate/03_excel_incidencias.png)

- **Correo de alerta en Outlook:**
  ![Correo de alerta Outlook](power_automate/04_correo_alerta.png)

---

## 📌 Conclusiones

- **Facturación y cobranza alineadas:** En 2018 (hasta el 29/08/2018), el volumen facturado (**R$ 9 mill.**, `+143.0 %` vs. 2017) y el cobrado (**R$ 9 mill.**, `+140.5 %`) crecieron de forma paralela con una brecha mínima de **-R$ 51 mil** y un ticket promedio de **R$ 161.75**, con **78.8 %** de los pagos realizados mediante tarjeta.
- **Los retrasos concentran el riesgo en satisfacción:** Aunque el promedio de entregas tardías de 2018 (**9.39 %**) se mantiene bajo la meta del 10 %, existen picos críticos (`2018-03`: **21.36 %**, `2018-02`: **16.00 %**, `2017-11`: **14.31 %**) y mayor incidencia en estados como AL, MA y CE. Cada entrega tardía desploma la calificación promedio de **4.30 a 2.57**, elevando las reseñas negativas a **15.13 %** (por encima de la meta de ≤ 15 %).
- **Embudo de vendedores y trazabilidad:** Solo **4.75 %** de los 8,000 *leads* de marketing llegan a realizar ventas (380 vendedores activos), mientras 2,715 vendedores operan sin pasar por ese embudo. La unificación mediante `FULL OUTER JOIN` e `id_fuente` preserva los **3,557 vendedores únicos** (incluidos los 462 que aún no registran ventas).
- **Arquitectura *end-to-end* automatizada:** La separación Medallion en Databricks (`Job_Marketplace_Olist`, ejecución completa en **2m 46s**) junto con `v_cuarentena` aísla anomalías de origen (`197` pedidos, `814` reseñas duplicadas, `11` pagos) sin romper el modelo estrella de Power BI, mientras la alerta diaria de Power Automate garantiza respuesta oportuna cuando las entregas tardías superan el **10 %**.
