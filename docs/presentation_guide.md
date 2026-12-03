# Guía para la defensa del proyecto

## Material

- Presentación: **Places Ratings | Defensa del proyecto**, guardada en tu Space de Codex.
- Portada ilustrada: `assets/presentation/places_ratings_cover.png`.
- Esta guía acompaña al deck con un guion de 10 minutos, demo sugerida y respuestas para preguntas.
- La guía del curso se usa como rúbrica de evaluación; las dos imágenes compartidas se tomaron únicamente como referencia visual.

## Mensaje central

Places Ratings construye una ruta reproducible desde respuestas de Google Places hasta un modelo analítico y un dashboard. El baseline sirve para explorar diferencias entre categorías y zonas. Es una muestra dirigida, no un censo de comercios, y las reseñas observadas no demuestran demanda de una solución NFC.

## Guion de 10 minutos

| Tiempo | Sección | Qué decir o mostrar |
|---|---|---|
| 0:00–1:00 | Problema | Presenta la pregunta: qué segmentos concentran negocios con reseñas reportadas y qué volumen muestran. Aclara el alcance exploratorio y qué datos no existen en el proyecto. |
| 1:00–3:00 | Arquitectura | Recorre fuente → Landing → Bronze → Silver → Gold → Semantic → dashboard. Explica que el JSON original queda en Landing y que cada capa valida antes de continuar. |
| 3:00–7:00 | Pipeline y calidad | Enseña una ejecución ya completada. Verifica 315/315 respuestas; explica 3,272 apariciones frente a 1,314 snapshots consolidados, las 7 respuestas válidas vacías y cómo se tratan los nulos. Muestra la granularidad de la fact y reconoce la brecha SCD2. |
| 7:00–9:00 | Dashboard | Muestra la cobertura por categoría y, si hay dos corridas comparables, abre Business Before & Now para revisar calificación y conteo de reseñas del mismo negocio entre su primera y última captura. Explica el denominador y evita llamarlo cuota de mercado. |
| 9:00–10:00 | Cierre | Resume el hallazgo, las limitaciones y los siguientes pasos: SCD2, otro baseline comparable y medición de rendimiento. |

## Demo preparada en Databricks

Usa resultados ya completados; no hace falta lanzar una extracción nueva para defender el proyecto.

1. Abre el Job y muestra el último run exitoso y sus dependencias. Confirma antes que el Job visible corresponde a la versión actual.
2. En Landing, muestra el `run_id`, el manifest y el control de `315/315` respuestas persistidas.
3. Muestra en Bronze que las respuestas quedaron registradas, incluidas las siete respuestas vacías válidas.
4. Muestra la conciliación de Silver: `3,272` apariciones y `1,314` snapshots de negocio para `baseline_001`.
5. En Gold, explica `fact_business_snapshot`: una fila por negocio y extracción. La clave del negocio identifica el lugar; la clave de extracción identifica el run.
6. Abre el dashboard y muestra la cobertura de reseñas por categoría. Bares y pubs: `76/91 = 83.52%`; restaurantes: `481/598` negocios con conteo positivo. Si ya se cargaron al menos dos corridas, usa Business Before & Now para comparar cada negocio que aparece en ambas o más.

### Antes de presentar

- Confirma que el dashboard del workspace tiene la página Business Before & Now incluida en la exportación actual del repositorio. Con un solo baseline no hay negocios emparejados: esa página queda vacía hasta cargar otra corrida. No presentes un cambio como observado antes de tener snapshots comparables.
- Verifica que el Job tenga las tareas que vas a mencionar y que las dependencias estén visibles. La configuración YAML generada recientemente por la CLI no demuestra por sí sola que sea la configuración desplegada completa del Job.
- Deja abiertas las pestañas del Job, consultas de conciliación, Gold y dashboard. Ten la presentación en pantalla completa y un cronómetro a mano.
- Si la conexión falla, usa las cifras y el diagrama de las diapositivas 3, 4 y 6; no ejecutes una extracción en vivo como plan de respaldo.

## Cifras y definiciones

- Diseño del baseline: `5 núcleos × 7 categorías × 9 puntos = 315 consultas`, con radio de búsqueda de 350 m y 18 campos solicitados.
- `3,272` apariciones son resultados de consultas potencialmente superpuestas; no equivalen a negocios únicos.
- `1,314` snapshots son negocios consolidados por `place_id` dentro de la extracción.
- `1,011` negocios tienen `review_count > 0`; `303` no tienen conteo reportado. Un nulo significa desconocido/no reportado, no cero.
- Siete consultas devolvieron una respuesta vacía válida; no se cuentan como fallos.
- La cobertura por categoría es negocios con `review_count > 0` dividido por todos los negocios de esa categoría en la muestra.
- Restaurantes y cafés representan `694/1,011 = 68.64%` de los negocios observados con conteo positivo. Es composición de esta muestra, no cuota de mercado.
- Los datos provienen de Google Places Nearby Search. El baseline no contiene texto de reseñas, transacciones ni interacciones NFC.

## Respuestas para preguntas

**¿Por qué 315 consultas?**  
El diseño configura cinco núcleos, siete categorías y nueve puntos de consulta por cada combinación: `5 × 7 × 9`. Las búsquedas pueden solaparse; la deduplicación posterior consolida los resultados por `place_id` dentro del run.

**¿Por qué 3,272 resultados y solo 1,314 negocios?**  
Un mismo negocio puede aparecer en varias consultas cercanas o categorías. Las apariciones se conservan para trazabilidad y luego se consolidan en un snapshot por negocio y extracción.

**¿Qué representa una fila de la fact?**  
Un negocio en una extracción. `business_key` identifica al negocio y `extraction_key` la captura/run. Los conteos y ratings quedan asociados a cada captura para comparar runs.

**¿Hay SCD2?**  
No. La dimensión `dim_business` actualiza atributos descriptivos con lógica SCD1. La fact conserva métricas por extracción, pero no versiones SCD2 de los atributos. Para cumplir ese requisito falta una clave sustituta de versión, fechas de vigencia, indicador de versión actual y la referencia de esa versión desde la fact.

**¿Qué significa que bares lideren la cobertura?**  
Que en esta muestra `76` de `91` bares y pubs tienen un conteo positivo de reseñas. No significa que tengan más reseñas en total, ni más actividad comercial o demanda.

**¿Por qué restaurantes aparecen como el grupo más grande?**  
Hay `481` restaurantes con conteo positivo, más que cualquier otra categoría individual del baseline. “Grupo más grande observado” describe el resultado de este muestreo, no el universo completo de la ciudad.

**¿Se puede hablar de una tendencia temporal?**  
El modelo puede conservar snapshots de distintos runs, pero este baseline por sí solo no forma una tendencia. Hace falta una segunda extracción comparable y validar la comparabilidad antes de interpretar cambios.

**¿Qué optimizaciones de Delta se midieron?**  
El pipeline usa tablas Delta y `MERGE` para cargas repetibles. No hay un benchmark que demuestre una mejora de rendimiento, ni evidencia para afirmar que `OPTIMIZE` o `ZORDER` sean necesarios para este volumen. Se medirían antes de aplicarlos.

**¿El resultado demuestra demanda de NFC?**  
No. Las reseñas públicas pueden orientar qué segmentos estudiar, pero el proyecto no registra transacciones, intención de pago, visitas ni uso de NFC. Para validar demanda se necesitaría una investigación o piloto separado.

## Mejoras siguientes

1. Implementar y demostrar SCD2 para atributos de negocio que deban conservar su historia.
2. Capturar un segundo baseline con parámetros comparables y presentar cambios entre runs solo después de validar cobertura y comparabilidad.
3. Revisar la durabilidad de Landing frente a la configuración temporal del almacenamiento y documentar la política de retención.
4. Medir el rendimiento con un volumen representativo antes de añadir optimizaciones físicas.

## Evidencia del repositorio

- `docs/scope.md`: pregunta, alcance y diseño del muestreo.
- `docs/baseline_results.md`: conciliación y resultados del baseline.
- `docs/gold_model.md` y `docs/data_dictionary.md`: granularidad, dimensiones y claves.
- `docs/runbook.md`: orden de ejecución y comprobaciones.
- `Dashboards/Places Ratings.lvdash.json`: exportación del dashboard en el repositorio.
- `config/places_baseline.json`: configuración del baseline.
