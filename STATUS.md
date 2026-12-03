# Status — 2026-10-22

Servicio de tablas Lance sobre S3 Express One Zone, en AWS Lambda arm64 (Graviton), con cliente Go.
Detalle de diseño y verificaciones: `docs/decisions.md` (ADR-001 … ADR-009).

## Hecho y verificado

### Infraestructura (cuenta <aws-account-id>, us-west-2, perfil `<aws-cli-profile>`)
- Bucket S3 Express: `smartberry-lance-data--usw2-az1--x-s3` (sin VPC en el MVP).
- DynamoDB `smartberry-lance-ledger` (on-demand, TTL en `ttl`): estado de batches + registro de particiones.
- Lambdas `smartberry-lance-control` (1 GB, 120 s) y `smartberry-lance-ingest` (3 GB, 900 s, 2 GB /tmp),
  `provided.al2023` arm64, mismo binario.
- Bucket policy en el bucket de datos que da `s3express:CreateSession` al rol compartido
  `<lambda-role>` (sin cambios de IAM).
- El zip (56 MB) supera el límite de subida directa (50 MB): se despliega desde
  `s3://smartberry-artifacts/lance-lambda/function.zip`.
- Todo valor de entorno del servicio y del despliegue vive en `config.toml` (la librería Go no lo lee).

### Restricciones de la cuenta y cómo se resolvieron
- **Sin SQS** (no se pueden crear colas): Go invoca `smartberry-lance-ingest` de forma síncrona; la
  respuesta llega después del commit, así que un error nil significa que la data ya está visible.
  `SaveOptions.NoWait` usa invocación asíncrona + `Wait` (polling de `get_batch`).
- **Una escritura por tabla a la vez:** lock lease en el mismo bucket (`locks/<tabla>.json`) con
  escrituras condicionales de S3 Express, renovado mientras trabaja. Si otro lo tiene, espera hasta
  300 s y luego `TABLE_BUSY` con el dueño en `details`.
- **Idempotencia:** reenviar el mismo `batch_id` no duplica (`already_applied`); Go reintenta solo
  cuando el resultado es incierto (red, `INTERNAL`, `LOCK_LOST`).
- Sin CloudFormation ni creación de roles IAM; nombres de Lambda deben empezar con `smartberry`.

### Servicio Rust (`service/`)
- Ops: `create_table`, `replace_partitions` (delete + insert atómico en un solo commit Lance),
  `ingest` (append, tablas sin particiones), `compact`, `table_info`, `describe_table`,
  `list_tables`, `list_partitions`, `get_batch`, `query`, `explain`.
- `query` / `explain` (ADR-009): SQL de solo lectura con DataFusion; las tablas se resuelven por
  nombre en cada consulta (sin catálogo que refrescar), con caché de datasets y chequeo de versión
  cada `query.freshness_seconds` o al pedir `min_versions`. Límites de filas, de bytes de respuesta
  (`truncated`), timeout y memoria; stats con bytes leídos, GETs y versión leída por tabla.
- `compact`: agrupa archivos pequeños contiguos respetando a la vez max MB por archivo y max
  archivos por grupo; además limpia versiones de más de 24 h (lo que borra archivos reemplazados).
- `table_info`: versión, filas y filas borradas; cantidad y tamaño de archivos por rangos; archivos no
  usados por la versión actual y versiones limpiables; cobertura de índices y los que faltan;
  preview de compactación; resumen del registro de particiones; lock y últimas 20 operaciones
  (pendientes / fallidas). Con `detail=true`: por archivo min/max de columnas de partición y orden
  (calidad de pruning) y en cuántos archivos queda cada partición.
- `lance-cli`: mismo handler en local contra el bucket y DynamoDB reales.

### Cliente Go (`lancego/`, módulo `github.com/ivanjoz/athena-lance/lancego`)
- `TableDef` + `NewTable[T]` con tags `lance:"col"` / `lance:"*"` (snake_case).
- `Save` por partición con hash de 8 bytes (salta particiones sin cambios), `DeletePartitions`,
  `Partitions`, `Insert`, `Compact`, `TableInfo`, `ListTables`.
- La librería no lee archivos ni variables de entorno: el backend arma `lancego.Config` (funciones,
  bucket, región, límites) desde su propia configuración y lo pasa a `New` / `NewWithAWS`.
  `Config.LocalCLI=<ruta a lance-cli>` ejecuta el servicio en local en vez de Lambda; el ejemplo
  `examples/sales` lo toma de `LANCEGO_CLI` y lee el `config.toml` del repo como lo haría un backend.

### Pruebas
- Local con `lance-cli` contra el bucket y DynamoDB: Save de 6 particiones / 3000 filas en un commit;
  re-save sin cambios no envía nada (0.7 s); cambiar una fila reemplaza solo su partición; borrado de
  partición; compactación 4 → 1 archivo con índices remapeados; `batch_id` repetido →
  `already_applied`; `TABLE_BUSY` y toma de lock vencido; dos escrituras concurrentes serializadas.
  Historial de versiones verificado aparte con pylance.
- Desde Go contra las Lambdas desplegadas: `table_info` 2.0 s con cold start (init 260 ms); Save de 3
  particiones 3.4 s en el cliente (commit 0.8–1.1 s dentro de la Lambda, 114 MB); `compact` 3 → 1.
- 14 tests unitarios Rust (4 de query sobre una tabla Lance local) y tests Go (fake del servicio y
  decodificación de filas de query) pasan.

### Por qué dos Lambdas
Mismo binario; se separan por configuración: timeout (900 s escrituras vs 120 s metadata), memoria y
costo (3 GB vs 1 GB, Lambda cobra por GB·ms), concurrencia aislada (si el ingest se satura, las
consultas de estado siguen respondiendo) y logs/métricas separados. Se pueden unificar sin tocar
código apuntando `control_function` e `ingest_function` al mismo nombre en `config.toml`.

## Pendiente

### Lectura de tablas con buckets: planear los scans en paralelo (2026-12-03)
- Contexto: DataGrip daba `SocketTimeoutException` al abrir `evaluaciones_columnas` (435 columnas,
  100 buckets). Su `SELECT t.* ... LIMIT 501` tardaba 10,3 s en la Lambda y el driver JDBC de Trino
  corta a los 10 s. `BucketedTable::scan` (`service/src/ops/buckets.rs`) arma el scan de cada bucket
  **en serie**, y con `SELECT *` sobre 435 columnas cada uno cuesta ~100 ms.
- Ya resuelto: los buckets vacíos no se planean, y un `LIMIT` sin filtros se detiene en los buckets
  que ya tienen filas suficientes (`only_buckets_with_rows_are_planned`).
- [ ] **Planear los scans en paralelo.** Una consulta con filtro sobre otra columna que no sea la llave
  del bucket (p. ej. `SELECT * FROM evaluaciones_columnas WHERE semana = 48`) sigue planeando un scan
  por bucket con datos; con los 100 buckets llenos (después de la carga histórica) volvería a ~10 s.
  - Primero medir si los ~100 ms son CPU (proyección de 435 columnas) o I/O (metadatos de índices por
    bucket): con I/O basta `buffer_unordered` sobre los `scan()`; con CPU hace falta repartirlos en
    hilos (`tokio::spawn` con el `SessionState` clonado), porque un `join_all` en la misma tarea no
    los paraleliza.
  - Medir con `SELECT * FROM evaluaciones_columnas WHERE semana = <n> LIMIT 501` por la API Trino.

### Escrituras concurrentes por partición y buckets (ADR-017, ADR-018; 2026-12-02)
- Hecho y probado en local (`cargo test -p lance-service`, `go test ./lancego`, y
  `lancego/examples/concurrent` con `lance-cli` contra el bucket y DynamoDB): `replace_partitions`
  toma un lock por partición en vez del lock de tabla, los índices se refrescan después del commit sin
  hacer fallar la escritura, y `TableDef.Buckets` reparte una tabla en N tablas independientes.
- [ ] **Desplegar el servicio** (`deploy/deploy.sh`) para ADR-017. `index_lock_wait_seconds` tiene
  valor por defecto; no hace falta tocar `config.toml`.
- [ ] **Medir dentro de AWS** la etapa de commit con varios escritores sobre una misma tabla (línea
  `write stages` del log: `lock_ms`, `commit_ms`, `index_ms`). Desde una estación de trabajo el commit
  del último de 6 escritores esperó 29 s; en la región debería ser mucho menos.
- [ ] **Release de lancego** (ADR-018 no necesita deploy) y bump de `go.mod` en smartberry.
- [ ] **smartberry:** usar `Buckets: 100` con `BucketKey: "cartilla_id"` en la tabla de evaluaciones
  (`handlers_evaluaciones/datalake/sync-evaluaciones.go`). `Create` crea las 100 tablas: hoy
  `aws/lance.go` (`tablaLance`) lo llama en cada arranque de proceso, que pasarían a ser 100 llamadas.
  Las consultas usan el nombre de la tabla (`evaluaciones`), como hoy: el servicio lee solo el
  bucket de la cartilla filtrada (ADR-019), y la API Trino la muestra como una sola tabla.
- [ ] **Desplegar el servicio** también para ADR-019 (tabla lógica sobre los buckets). El servicio
  desplegado hoy ignora el campo `bucket_of`: el `Create` de lancego funciona igual, pero la tabla
  lógica solo queda registrada cuando se crea o actualiza con el servicio nuevo (`CreateOrUpdate`).

### Archivo por partición (ADR-012, `docs/plan-archivo-por-particion.md`)
- Código escrito en el servicio (`write.rs`, `spec.rs`, `compact.rs`, `info.rs`, `control.rs`,
  `ledger.rs`), **sin compilar ni desplegar**. Falta:
  `cargo test -p lance-service`, `deploy/deploy.sh`, recrear las tablas de meteorología
  (`agroclima/cmd lance -recrear -ejecutar`, que ahora debe usar `DropTable` + `Create` porque
  `CreateOptions.Replace` ya no existe) y repetir las queries de prueba.

### Cambios de esquema (ADR-015)
- `update_schema`, `create_or_update`, `drop_table` en el servicio (`ops/schema.rs`) y
  `UpdateSchema`, `CreateOrUpdate`, `Client.DropTable` en lancego; `Replace` eliminado. Tests Go
  pasan; Rust **sin compilar ni desplegar**. Falta `cargo test -p lance-service`, desplegar y probar
  contra una tabla real: agregar una columna, quitar otra, cambiar un tipo (debe rechazarse), y
  que un Save con el struct nuevo funcione sobre los archivos viejos.

### Funcionalidad
- **Query en AWS**: el código está hecho (servicio + Go: `Query`, `Explain`,
  `Table.Query` → `[]T`, `DecodeRows`, `MinVersions` con `SaveResult.Version()`). Las queries
  corren en `smartberry-lance-ingest` (ADR-011: dos funciones, timeout de 30 s interno); falta
  redesplegar (`deploy/deploy.sh`, pasa a 4096 MB) y medir latencia real dentro de AWS.
  Ya verificado en local contra S3 Express con `lance-cli` y con el ejemplo Go
  (`LANCEGO_CLI=… go run ./examples/sales -query -explain`): agregados, `[]Venta` tipado,
  truncado, DML rechazado, y el `explain` muestra el índice BTREE en `WHERE id = 42`.
- **Limpieza de staging**: los archivos `.arrows` subidos a `staging/` no se borran después del commit
  (borrarlos al confirmar el batch o con una expiración).
- **Compactación periódica**: hoy solo corre cuando Go llama `Compact`; la limpieza de versiones viejas
  depende de eso. Evaluar un disparo programado (EventBridge) si la cuenta lo permite, o llamarlo desde
  el backend Go tras los Save.
- **Escrituras async (`NoWait`)**: configurar un destino on-failure / reintentos para invocaciones
  asíncronas fallidas.
- Carrera a nivel de aplicación: dos `Save` concurrentes del mismo conjunto de filas pueden re-enviar
  la partición del otro (último en escribir gana). El servicio serializa correctamente; evitarlo es
  responsabilidad del backend (un solo proceso por tabla) o comparar hash/versión antes de enviar.

### Limpieza de versiones e índices viejos (medido el 2026-12-02)
- [ ] **Correr `compact` en cada tabla**, empezando por `san_monitoreos_semana`. En tablas
  particionadas no fusiona nada: solo ejecuta `cleanup_old_versions` (versiones de más de
  `service.version_retention_hours` = 24 h) y borra los archivos que ya nadie referencia.
  - Por qué: la limpieza solo corre dentro de `compact` (`service/src/ops/compact.rs`), y `table_info`
    dejó de recomendarlo para tablas particionadas (ADR-012), así que nadie lo llama. Hay manifiestos
    desde el 2026-10-23.
  - Lo acumulado en el bucket:

    | Tabla | `data` | `_versions` | `_indices` |
    |---|---|---|---|
    | `san_monitoreos_semana` | 5,3 GB | 1,3 GB (5.542 obj) | 1.230 GB (18.291 obj) |
    | `san_monitoreos_detalle` | 4,9 GB | 1,5 GB (5.521 obj) | 8,1 GB |
    | `meteorologia_mediciones_climaticas` | 1,1 GB | 1,9 GB (11.057 obj) | 0,16 GB |
    | `meteorologia_resumen_diario` | 0,18 GB | 1,8 GB (11.081 obj) | 0,39 GB |
    | `car_evaluaciones_detalle` | 0,37 GB | 0,67 GB | 0,07 GB |

  - Los 1,2 TB de `_semana` son 4.494 `page_data.lance` de BTREE (hasta 865 MB cada uno) de la carga
    masiva del 2026-10-23, anteriores al cambio a ZONEMAP (ADR-016).
  - Riesgo: en `_semana` son ~16.000 objetos; puede no terminar en una invocación de 900 s. Si corta,
    volver a llamar con otro `operation_id`. Mientras corre retiene el lock de la tabla.
  - Verificar después: volver a listar `_versions/` e `_indices/` y comparar con la tabla de arriba;
    `table_info` debe seguir reportando los cinco ZONEMAP sin fragmentos sin indexar.
- [ ] **Dejarlo programado a diario** (ver "Compactación periódica" arriba), o separar la limpieza en
  una op propia que `table_info` sí recomiende para tablas particionadas.

### Calidad y operación
- Tests de integración automatizados del servicio (hoy son pruebas manuales con `lance-cli` y el
  ejemplo `lancego/examples/sales`) y CI.
- Alarmas / métricas en CloudWatch (errores, duración, `TABLE_BUSY`).
- Pruebas de carga: particiones grandes (cerca de `max_rows_per_request`), muchas tablas, memoria real
  necesaria en ingest.
- Binario de 139 MB (límite de Lambda 250 MB descomprimido): vigilar el tamaño si se agregan
  dependencias.

### Limpieza y administración
- Push del repo a GitHub (`origin` = github.com/ivanjoz/athena-lance) — no hecho.
- Borrar datos de prueba del bucket: `spike-a/`, `spike-compaction/`, `spike-partitions/`, `staging/`,
  tabla `ventas`.
- Bucket antiguo `lance-data--use1-az4--x-s3` (cuenta personal <personal-aws-account-id>, us-east-1): ya no se usa,
  se puede eliminar.
- Las credenciales MFA del perfil `<aws-cli-profile>` son temporales; renovarlas cuando venzan.
