# Tarea Flanker – publicación manual

Subir `index.html`, `experiment.js`, `.nojekyll` y la carpeta `img/` a la raíz del repositorio `webexperimentsunam/flanker`. Reemplazar los archivos anteriores. GitHub Pages debe publicar desde la raíz de la rama configurada. No subir el respaldo `data.json` ni los resultados de prueba.

Se conserva el runtime público original de ExpBuilder, las versiones CDN, el ID de experimento y el endpoint de Firebase. El guardado depende de que el backend existente continúe activo y autorizado para este experimento; no se ha efectuado una sesión real contra el servidor. No se cambia la configuración de destino Google Drive.

Cambios: recuperación de las 26 pantallas/ensayos definidos, 12 filas de práctica y 4 bloques de 24; retroalimentación de 500 ms según respuesta real; restitución de la columna de estímulo en bloque 1, claves correctas en todos los bloques, aleatorización del bloque 3, datos explícitos de condición, respuesta, acierto, fase, bloque y fila original. Bloqueo de móviles/tabletas antes del inicio de la sesión. Se mantiene la pantalla completa y el diseño original. La detección de dispositivos es heurística y puede ser eludida por navegadores que falsifican sus características.

Prueba de publicación: abrir desde PC, verificar consentimiento, alternar aciertos y errores en práctica, comprobar los cuatro bloques y guardar una sesión de prueba; verificar que el archivo llegó a Drive. Abrir también desde Android/iOS/iPadOS.

Actualización: la pregunta obligatoria de fecha de nacimiento usa el campo nativo de fecha de SurveyJS (`inputType: "date"`), conservando el identificador `question1`. La interfaz del calendario depende del navegador.
