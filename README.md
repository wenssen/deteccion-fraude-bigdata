# Detección de transacciones potencialmente fraudulentas con Big Data

Sistema que analiza el historial de transacciones de cada tarjeta de crédito, identifica operaciones potencialmente fraudulentas y les asigna un nivel de riesgo, usando **Hadoop HDFS**, **Apache Spark** y **Apache Cassandra**.

> Proyecto de la asignatura **Big Data (IF1026-1)**, Universidad de Aysén.

---

## Problema

El fraude con tarjetas de crédito causa pérdidas importantes a clientes y emisores. Detectarlo requiere procesar grandes volúmenes de transacciones y reconocer comportamientos que se alejan de lo habitual.

El sistema busca cuatro patrones de fraude:

1. **Compras fuera de la zona habitual:** transacciones realizadas lejos de la ubicación normal del cliente.
2. **Ráfagas de transacciones:** muchas compras con la misma tarjeta en un período muy corto.
3. **Pruebas de tarjetas robadas:** compras de bajo monto seguidas, poco después, de compras de alto monto.
4. **Uso anómalo de la cuenta:** montos muy superiores al comportamiento histórico del cliente.

> El sistema identifica transacciones **potencialmente** fraudulentas: pueden existir falsos positivos.

---

## Datos

**Credit Card Transactions Fraud Detection Dataset** (Kaggle): transacciones simuladas de 2019 y 2020, generadas con Sparkov.

| Archivo | Transacciones |
|---|---|
| `fraudTrain.csv` | 1.296.675 |
| `fraudTest.csv` | 555.719 |
| **Total** | **1.852.394** |

Cada registro incluye número de tarjeta, fecha y hora, monto, comercio, categoría, ubicación del cliente y del comercio, y la etiqueta `is_fraud` (1 = fraude, 0 = legítima). Solo el **0,58%** de las transacciones son fraude.

- Dataset: https://www.kaggle.com/datasets/kartik2112/fraud-detection
- Generador Sparkov (para crear volúmenes mayores): https://github.com/namebrandon/Sparkov_Data_Generation

> Los CSV **no están en el repositorio** por su tamaño (~480 MB). Ver [Instalación](#instalación-y-ejecución).

---

## Arquitectura

```
CSV (Kaggle)
   │  ingesta
   ▼
HDFS  (NameNode + 2 DataNodes)      ← almacenamiento distribuido de los datos
   │
   ▼
Spark (Master + 2 Workers)          ← cálculo de patrones con funciones de ventana
   │
   ▼
Cassandra                           ← transacciones clasificadas, consultables por tarjeta
   │
   ▼
Dashboard                           ← estadísticas y alertas
```

---

## Tecnologías

| Tecnología | Uso en el proyecto |
|---|---|
| **Hadoop HDFS** | Almacena los datos divididos en bloques repartidos entre los DataNodes, lo que permite a Spark procesarlos en paralelo. |
| **Apache Spark** | Procesa los datos de forma distribuida y calcula los patrones de cada tarjeta mediante funciones de ventana. |
| **Apache Cassandra** | Guarda las transacciones analizadas con su nivel de riesgo, particionadas por tarjeta y ordenadas por fecha, para consultar rápidamente el historial y las alertas de una tarjeta. |
| **Docker Compose** | Levanta todo el cluster en contenedores. |
| **Jupyter** | Notebooks con PySpark para el desarrollo y análisis. |

---

## Instalación y ejecución

### 1. Requisitos

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (debe estar abierto y en estado *Engine running*)
- [Git](https://git-scm.com/downloads)
- ~2 GB libres en disco

### 2. Clonar el repositorio

```bash
git clone https://github.com/wenssen/deteccion-fraude-bigdata.git
cd deteccion-fraude-bigdata
```

### 3. Descargar los datos

1. Descargar el dataset desde [Kaggle](https://www.kaggle.com/datasets/kartik2112/fraud-detection) (requiere cuenta gratuita).
2. Descomprimir y dejar `fraudTrain.csv` y `fraudTest.csv` en una carpeta `datos/` en la raíz del proyecto:

```
deteccion-fraude-bigdata/
├── datos/
│   ├── fraudTrain.csv
│   └── fraudTest.csv
└── docker-compose.yaml
```

La carpeta `datos/` se monta dentro del contenedor `namenode` en la ruta `/input`.

### 4. Levantar el cluster

```bash
docker compose up -d --build
```

La primera vez tarda varios minutos porque descarga las imágenes. Comprobar que los 7 contenedores estén corriendo:

```bash
docker compose ps
```

### 5. Cargar los datos en HDFS

Entrar al contenedor del NameNode:

```bash
docker exec -it namenode bash
```

Dentro del contenedor:

```bash
hdfs dfs -mkdir -p /fraude/raw
hdfs dfs -chmod -R 777 /fraude
hdfs dfs -copyFromLocal /input/fraudTrain.csv /fraude/raw/
hdfs dfs -copyFromLocal /input/fraudTest.csv /fraude/raw/
hdfs dfs -ls /fraude/raw
```

El último comando debe mostrar los dos archivos. Para salir del contenedor: `exit`.

### 6. Verificar el cluster

| Servicio | Dirección | Qué revisar |
|---|---|---|
| HDFS (NameNode) | http://localhost:9870 | Pestaña *Datanodes*: 2 nodos activos |
| Spark Master | http://localhost:8080 | 2 workers en estado `ALIVE` |
| Jupyter Lab | http://localhost:8889 | Se abre sin pedir contraseña |

### 7. Ejecutar los notebooks

Abrir Jupyter en http://localhost:8889, entrar a `notebooks/` y ejecutar en orden:

| Notebook | Contenido |
|---|---|
| `01_exploracion.ipynb` | Conexión al cluster, exploración del dataset y primeros patrones |

> Usar el kernel **PySpark 3.5.9**. Si una celda falla al crear la sesión de Spark, reiniciar el kernel (*Kernel → Restart Kernel*) y ejecutar de nuevo.

### Detener el cluster

```bash
docker compose down
```

Los datos de HDFS se conservan en la carpeta `data/` y siguen disponibles al volver a levantar el cluster.

---

## Estructura del repositorio

```
├── apps/                  # Scripts para ejecutar con spark-submit
├── config/hadoop/         # Configuración de HDFS (core-site, hdfs-site)
├── notebooks/             # Notebooks de análisis con PySpark
├── docker-compose.yaml    # Definición del cluster
├── Dockerfile.jupyter     # Imagen de Jupyter con PySpark
└── README.md
```

Carpetas generadas localmente (no incluidas en el repositorio): `datos/` (CSV del dataset) y `data/` (bloques de HDFS).

---

## Resultados

*En desarrollo.*

---

## Integrantes

- Edgar Santana
- Martin Abarca
