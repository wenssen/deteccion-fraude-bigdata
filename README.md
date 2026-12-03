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

La primera vez tarda varios minutos porque descarga las imágenes. Comprobar que los 8 contenedores estén corriendo (NameNode, 2 DataNodes, Spark Master, 2 Workers, Cassandra y Jupyter):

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

Cassandra tarda alrededor de 1 minuto en iniciar después de levantar el cluster.

### 7. Ejecutar los notebooks

Abrir Jupyter en http://localhost:8889, entrar a `notebooks/` y ejecutar en orden:

| Notebook | Contenido |
|---|---|
| `01_exploracion.ipynb` | Conexión al cluster, exploración del dataset y primeros patrones |
| `02_patrones.ipynb` | Cálculo de los 4 patrones, nivel de riesgo y evaluación (precision/recall). Guarda el resultado en HDFS como Parquet |
| `03_cassandra_dashboard.ipynb` | Carga en Cassandra, comparación de tiempos HDFS vs Cassandra, buscador por tarjeta y dashboard |

En cada notebook: *Kernel → Restart Kernel and Run All Cells*.
Antes de abrir el siguiente, apagar el kernel del anterior (*Kernel → Shut Down Kernel*). Si un notebook se queda pegado al crear la sesión de Spark (mensajes `Initial job has not accepted any resources`), es porque el notebook anterior sigue ocupando el cluster: apagar su kernel y la celda continuará sola.

> - Usar el kernel **PySpark 3.5.9**.
> - **Apagar el kernel de un notebook antes de abrir el siguiente** (*Kernel → Shut Down Kernel*): cada sesión de Spark ocupa todos los núcleos del cluster y la siguiente queda esperando.
> - Si una celda falla al crear la sesión de Spark, reiniciar el kernel y ejecutar de nuevo.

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

### Dashboard

![Dashboard](notebooks/dashboard.png)

### Datos

El dataset completo tiene **9.651 fraudes de 1.852.394 transacciones (0,52%)**. Ese es el punto de comparación: elegir transacciones al azar encontraría fraude el 0,52% de las veces. Por el fuerte desbalance de clases, el sistema se evalúa con **precision** y **recall**, no con el porcentaje de acierto.

- El fraude se concentra en compras por internet (`shopping_net`, `misc_net`) y en supermercados (`grocery_pos`).
- El fraude se dispara entre las **22:00 y las 03:00** (~1,3–2,6% de las transacciones, contra ~0,1% el resto del día).
- El monto promedio de un fraude es ~8 veces el de una compra normal, pero las compras más grandes del dataset son legítimas.

### Evaluación de las reglas

| Regla | Precision | Recall |
|---|---|---|
| P1 Zona inusual | 0,6% | 0,6% |
| P2 Ráfaga | 2,0% | 17,1% |
| P3 Prueba de tarjeta | 9,9% | 20,6% |
| P4 Monto anómalo | 15,9% | 42,4% |
| Contexto nocturno | 1,9% | 84,6% |
| **Riesgo ALTO (2 o más señales)** | **12,2%** | **52,3%** |
| Riesgo MEDIO o ALTO | 1,7% | 93,5% |

| Nivel de riesgo | Transacciones | % de fraude |
|---|---|---|
| Bajo | 1.325.561 | 0,05% |
| Medio | 485.620 | 0,82% |
| **Alto** | **41.213** | **12,24%** |

- El nivel **alto** tiene **~23 veces más fraude** que el promedio y detecta **más de la mitad** de los fraudes, marcando solo el 2,2% de las transacciones.
- **Combinar señales funciona mejor** que cualquier regla por separado: el horario nocturno solo no sirve (precision 1,9%), pero sumado a otro patrón es muy efectivo.
- **P1 (zona inusual) no aportó:** su precision es igual a elegir al azar. En este dataset la distancia al comercio no se relaciona con el fraude.

### HDFS vs Cassandra: buscar el historial de una tarjeta

| Método | Filas | Tiempo |
|---|---|---|
| HDFS (CSV) + Spark | 2.192 | 5,47 s |
| HDFS (Parquet) + Spark | 2.192 | 0,93 s |
| **Cassandra** | 2.192 | **0,076 s** |

Cassandra responde **~70 veces más rápido** que leer el CSV desde HDFS, porque va directo a la partición de la tarjeta en vez de recorrer todos los datos. Por eso **HDFS + Spark** se usa para procesar el dataset completo y **Cassandra** para consultar tarjetas puntuales. Spark cargó las 1,85 millones de transacciones en Cassandra en 54 segundos.

> El sistema identifica transacciones **potencialmente** fraudulentas: las alertas son para revisión, no una confirmación de fraude.

---

## Integrantes

- Edgar Santana
- Martin Abarca
