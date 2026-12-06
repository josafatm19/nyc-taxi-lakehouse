# Deuda técnica

Decisiones conscientes de no resolver algo todavía. Deuda documentada no es
deuda oculta.

---

## TD-001 — El landing crece sin límite

**Qué pasa**

`validate_landing()` y el directory listing de Auto Loader recorren todos los
archivos del landing en cada corrida. Es O(n) y el landing solo crece.

Con ~500,000 archivos, el listado toma minutos aunque no haya nada nuevo.

**Mitigación actual**

Ninguna. A 5 archivos no se nota.

Parche disponible: filtrar por `modificationTime` para no revalidar archivos
viejos. Reduce las lecturas, pero el listado sigue siendo O(n).

**Solución correcta**

Archivar los archivos procesados fuera del directorio vigilado:

```
landing/_staging/     llega el archivo
       ↓              validación: ¿se puede leer?
landing/trips/        Auto Loader vigila aquí  ← se mantiene chico
       ↓              después de ingerir
landing/_archive/     histórico, nadie lo lista
```

El `_run_id` que ya está en cada fila de Bronze permite saber qué archivos
procesó cada corrida, que es lo que hace falta para archivarlos.

> Un directorio vigilado por un proceso de ingesta no es un repositorio de
> histórico. Es una bandeja de entrada.

**Prioridad:** baja mientras el volumen sea mensual.

---

## TD-002 — Validar dentro del directorio vigilado llega tarde

**Qué pasa**

`validate_landing()` corre sobre `landing/trips/`, que es el mismo directorio
que Auto Loader observa. Si Auto Loader ya escaneó antes de la validación, el
archivo malo ya está en su cola y moverlo no lo saca de ahí (ver INC-001).

**Solución correcta**

El mismo patrón de staging de TD-001: validar en `_staging/` y promover solo lo
bueno. El archivo malo nunca entra al directorio vigilado.

**Prioridad:** media. Se manifiesta en cada archivo corrupto.

---

## TD-003 — Migrar `total_amount` a STRING en Bronze

**Qué pasa**

El origen cambió a mandar montos con formato (`"$1,234.56"`). Bronze tiene la
columna inferida como `double`, así que los valores se rescatan a
`_rescued_data` y la columna queda nula (ver INC-002).

**Por qué no se arregló**

Bronze debería guardar lo que llegó (string) y Silver convertir. Pero hay 14.6M
filas ya escritas como `double`, y `mergeSchema` agrega columnas, **no cambia
tipos**. Poner `cloudFiles.schemaHints` ahora produce un schema mismatch.

**Solución correcta**

Migración de tipo: tabla sombra, reproceso, swap. Estrategias a evaluar:
shadow table, dual write, blue/green.

**Mitigación actual**

Regla `monto_nulo` en Silver + alerta sobre `_rescued_data`. Detecta el problema
pero no lo elimina.

**Prioridad:** alta si el cambio del origen es permanente.

---

## TD-004 — Silver usa append, no MERGE

**Qué pasa**

Silver escribe en append. La no-duplicación depende **enteramente** del
checkpoint de Silver.

**Riesgo aceptado**

Si se pierde el checkpoint, Silver reprocesa Bronze completo y duplica 14.5M
filas.

**Por qué se aceptó**

La fuente TLC es inmutable: un viaje de enero no se modifica después. No hay
updates que reconciliar. MERGE por `trip_sk` protegería contra el
reprocesamiento, pero cuesta un join contra 14.5M filas en cada micro-batch —
pagado en cada corrida para cubrir un evento raro.

**Mitigación**

El checkpoint se trata como estado crítico, junto con la tabla (ver runbook).

Ver ADR 002.

---

## TD-005 — Ruta de configuración hardcodeada ✅ RESUELTA

**Qué pasaba**

`CONFIG_PATH` era una ruta absoluta del workspace de un usuario específico. Si
otra persona clonaba el repo, tronaba.

Resultó ser dos problemas en uno. Además de romper la portabilidad, la ruta
contenía el correo corporativo del autor y la estructura interna del workspace
de la empresa — es decir, era también una fuga de información en un repo
destinado a ser público.

**Lección:** el hardcode de configuración de ambiente suele ser al mismo tiempo
un defecto de calidad y uno de seguridad. No son dos revisiones distintas.

**Cómo se resolvió**

`ruta_config()` en los tres módulos de `src/pipelines/`: busca `configs/dev.yaml`
subiendo desde la ubicación del propio archivo, con `NYC_CONFIG_PATH` como
override para los entornos donde `__file__` no existe (notebooks de Databricks).

Los notebooks de `notebooks/` recibieron el mismo tratamiento: deducen la raíz
del repo desde `notebookPath()` en vez de llevar la ruta escrita.

El `cluster_id` del bundle pasó a variable sin default, y el host del workspace
salió de `databricks.yml` a favor del perfil del CLI.

**Estado:** cerrada. El barrido `git grep` de identificadores internos sale vacío.

---

## TD-006 — Los marts de Gold se reconstruyen completos

**Qué pasa**

`write_mart` usa `mode("overwrite")`. A 1.7M filas es trivial; a 100M deja de
serlo.

**Solución**

Incremental por `pickup_date`, con `replaceWhere` sobre la ventana reprocesada.

**Prioridad:** baja. Es la decisión correcta a la escala actual.
