# ADR 002 — Tratamiento de datos de baja calidad en Silver

**Fecha:** 2026-11-08
**Estado:** Aceptada

## Contexto

El perfilado de 14.6M viajes (4 meses) encontró ocho anomalías. Silver tiene que
decidir qué hacer con cada una antes de que lleguen a Gold.

| Hallazgo | Volumen |
|---|---|
| `payment_type = 0` con 5 columnas nulas | 29.2% (11.6% en 2024, ~29% en 2026) |
| `total_amount` negativo | 1.07%, concentrado en pt 3/4 del vendor 2 |
| Duración ≤ 0 (dropoff antes que pickup) | 1.21% |
| Distancia = 0 | 3.4% |
| Distancia > 150 millas (máx 269,097) | 514 filas |
| `passenger_count = 0` | 0.4% |
| Viajes fuera del mes del archivo | 7 filas |
| Registros exactamente duplicados | 47 en un mes |

## Decisión

El criterio es la distinción entre **imposible** e **incompleto**:

```
¿Es físicamente imposible?    →  CUARENTENA
¿Le falta información?        →  PASA + bandera
¿Es sospechoso pero posible?  →  PASA + bandera
¿Es válido aunque raro?       →  PASA
```

| Hallazgo | Acción | Razón |
|---|---|---|
| `payment_type = 0` | Pasa + `has_payment_info` | Su mediana de distancia es idéntica al resto: son viajes reales. Solo la pregunta 4 usa `payment_type`; las otras cinco no. |
| Negativos | Pasa + `is_reversal` | Correcciones contables, no errores. Gold las excluye con la bandera. |
| Duración ≤ 0 | **Cuarentena** | Imposible. Las preguntas 2 y 5 dividen entre duración: cero da error, negativo da una métrica invertida que parece válida. |
| Distancia = 0 | Pasa + `is_zero_distance` | Posible (cancelación, viaje muy corto). La pregunta 2 divide entre distancia; la bandera deja que solo esa la excluya. |
| Distancia > umbral | **Cuarentena** | Imposible. Ver ADR 003 para el umbral. |
| `passenger_count = 0` | Pasa | Ninguna de las seis preguntas lo usa. |
| Fuera del mes | Pasa | Viajes válidos. La fecha sale del dato, no del nombre del archivo. |
| Duplicados exactos | Pasa + surrogate key | No se probó que sean errores. Dos viajes reales pueden coincidir en todos sus atributos. |
| `total_amount` nulo | **Cuarentena** | Agregado tras INC-002. La regla cubre la clase (monto nulo), no la causa puntual. |

### Escritura: append, no MERGE

La fuente publica archivos mensuales de viajes completados. Los registros son
inmutables: un viaje de enero no se modifica después. No hay updates que
reconciliar.

## Alternativas consideradas

**Cuarentenar `payment_type = 0`.** Descartada: aparta 29% de los datos — más de
un millón de viajes al mes — para proteger una sola de las seis preguntas. Las
otras cinco quedarían sesgadas sin necesidad.

**Descartar los duplicados.** Descartada: asume que son errores sin evidencia.
Tirar datos basándose en una suposición es peor que conservar 47 filas ambiguas
con llaves distintas.

**MERGE por `trip_sk` en Silver.** Descartada: protegería contra el
reprocesamiento accidental, pero cuesta un join contra 14.5M filas en cada
micro-batch, pagado en cada corrida para cubrir un evento raro.

**Reglas específicas por incidente** (por ejemplo, quitar el `$` del monto).
Descartada tras INC-002: resuelve el caso de hoy y no el de mañana. Las reglas
se escriben contra la clase de falla, no contra el accidente.

## Consecuencias

- Los consumidores **deben** filtrar por las banderas. Un `SUM(total_amount)`
  sin `~is_reversal` incluye correcciones contables y subestima el ingreso.
- La pregunta 4 solo puede analizarse dentro de pagos con tarjeta. El efectivo
  no registra propina: sus ceros significan "no capturado". Comparar propinas
  entre métodos de pago produce una conclusión falsa.
- La cuarentena nunca se vacía. Es una tabla que crece y necesita revisión
  periódica, no un buzón de descarte.
- El umbral de 5% hace fallar el job si la calidad se degrada de golpe. Un
  registro malo es normal; el 10% significa que algo se rompió upstream.
- **Riesgo aceptado del append:** si se pierde el checkpoint de Silver, el
  reproceso duplica 14.5M filas. Mitigación: el checkpoint se trata como estado
  crítico junto con la tabla (ver runbook). Ver TD-004.
