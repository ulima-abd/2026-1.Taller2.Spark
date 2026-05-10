# Taller Spark

## Setup inicial

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Taller_ABD") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()
sc = spark.sparkContext
```

## Transformaciones Narrow

Ejercicios con las transformaciones narrow de la RDD API (`map`, `filter`, `flatMap`, `union`) y combinarlas para resolver problemas reales. Las transformaciones narrow no requieren movimiento de datos entre particiones (sin shuffle).

### `map`: transformar cada elemento

Dado un RDD de temperaturas en **Celsius**, conviértelas a **Fahrenheit** usando `map`.
La fórmula es: `F = C × 9/5 + 32`

```python
temperaturas_celsius = sc.parallelize([0, 10, 20, 30, 37, 100])

# TODO: usa map para convertir cada temperatura a Fahrenheit
temperaturas_fahrenheit = temperaturas_celsius.map(___)

# Imprime los resultados
print("Celsius → Fahrenheit:")
print(temperaturas_fahrenheit.collect())
```

**Resultado esperado:** `[32.0, 50.0, 68.0, 86.0, 98.6, 212.0]`

**Pregunta:** ¿Cuántas particiones de entrada y salida tiene el RDD resultante?

### `filter`: seleccionar elementos

Dado un RDD de números del 1 al 30, crea dos RDDs usando `filter`:
1. Uno con los múltiplos de 3
2. Otro con los múltiplos de 5

```python
numeros = sc.parallelize(range(1, 31))

# TODO: filtra los múltiplos de 3
multiplos_3 = numeros.filter(___)

# TODO: filtra los múltiplos de 5
multiplos_5 = numeros.filter(___)

print("Múltiplos de 3:", multiplos_3.collect())
print("Múltiplos de 5:", multiplos_5.collect())
print("Múltiplos de 3 pero no de 5:", multiplos_3.filter(___).collect())
```

**Resultado esperado:**
- Múltiplos de 3: `[3, 6, 9, 12, 15, 18, 21, 24, 27, 30]`
- Múltiplos de 5: `[5, 10, 15, 20, 25, 30]`
- Múltiplos de 3 pero no de 5: `[3, 6, 9, 12, 18, 21, 24, 27]`

### `flatMap`: expandir elementos

Dado un RDD de oraciones, usa `flatMap` para obtener todas las palabras individuales. Luego usa `map` para convertirlas a mayúsculas.

```python
oraciones = sc.parallelize([
    "Apache Spark es rapido",
    "Spark usa RDDs para distribuir datos",
    "PySpark permite usar Spark desde Python",
    "Los RDDs son inmutables y distribuidos"
])

# TODO: usa flatMap para dividir cada oración en palabras
palabras = oraciones.flatMap(___)

# TODO: usa map para convertir cada palabra a mayúsculas
palabras_mayusculas = palabras.map(___)

print("Total de palabras:", palabras.count())
print("Primeras 10 palabras en mayúsculas:", palabras_mayusculas.take(10))
```

**Resultado esperado:**
- Total de palabras: 19
- `['APACHE', 'SPARK', 'ES', 'RAPIDO', 'SPARK', ...]`

**Pregunta:** ¿Cuál es la diferencia entre `map` y `flatMap` si aplicaras `linea.split()` con `map` en lugar de `flatMap`?

### `union`: combinar RDDs

Tienes dos listas de ventas de diferentes sucursales. Combínalas en un solo RDD con `union` y calcula el total de ventas.

```python
ventas_lima = sc.parallelize([
    ("laptop", 1200), ("mouse", 25), ("teclado", 80),
    ("monitor", 350), ("auriculares", 120)
])

ventas_arequipa = sc.parallelize([
    ("laptop", 950), ("impresora", 200), ("mouse", 30),
    ("webcam", 75), ("teclado", 65)
])

# TODO: combina ambos RDDs con union
todas_ventas = ventas_lima.___(___)

# Cuenta cuántas ventas hay en total
print("Total de registros de ventas:", todas_ventas.count())

# TODO: calcula el total de dinero sumando todos los montos
#       Pista: usa map para extraer el monto y luego reduce o sum
total_dinero = todas_ventas.map(___).sum()
print("Total de ventas en soles:", total_dinero)
```

**Resultado esperado:**
- Total de registros: 10
- Total de ventas: 3095 soles

### Pipeline completo con transformaciones narrow

Dado el siguiente dataset de transacciones de una tienda, construye un pipeline de transformaciones narrow que:
1. Filtre solo las transacciones con monto > 100
2. Transforme cada transacción al formato `(categoria, monto)`
3. Convierta la categoría a mayúsculas

```python
transacciones = sc.parallelize([
    (1, "laptop",      "tecnologia", 1500),
    (2, "mouse",       "tecnologia",   25),
    (3, "escritorio",  "muebles",     350),
    (4, "monitor",     "tecnologia",  400),
    (5, "silla",       "muebles",     200),
    (6, "teclado",     "tecnologia",   75),
    (7, "lampara",     "hogar",        45),
    (8, "auriculares", "tecnologia",  150),
    (9, "mesa",        "muebles",     280),
    (10, "camara",     "tecnologia",  650),
])
# formato: (id, producto, categoria, monto)

# TODO: construye el pipeline en una sola cadena
resultado = transacciones \
    .filter(___) \           # solo monto > 100
    .map(___) \              # extrae (categoria, monto)
    .map(___)                # categoría en mayúsculas

print("Transacciones mayores a S/100:")
for item in resultado.collect():
    print(" ", item)
```

**Resultado esperado:**
```
('TECNOLOGIA', 1500)
('MUEBLES', 350)
('TECNOLOGIA', 400)
('MUEBLES', 200)
('TECNOLOGIA', 150)
('MUEBLES', 280)
('TECNOLOGIA', 650)
```

---

## Transformaciones Wide

### `reduceByKey`: Word Count

Implementa un Word Count completo usando `reduceByKey`. El texto ya está dado.

```python
texto = """
spark apache hadoop datos distribuidos
spark memoria rapido scala python java
apache hadoop disco batch procesamiento
spark sql streaming machine learning
python pyspark datos grandes escala
spark apache rapido memoria eficiente
"""

lineas = sc.parallelize(texto.strip().split("\n"))

# TODO: implementa el pipeline completo
# 1. flatMap: dividir cada línea en palabras
# 2. map: producir pares (palabra, 1)
# 3. reduceByKey: sumar los 1s por palabra
# 4. sortBy: ordenar por frecuencia descendente

word_count = lineas \
    .flatMap(___) \
    .map(___) \
    .reduceByKey(___) \
    .sortBy(___, ascending=False)

print("Top 8 palabras:")
for palabra, count in word_count.take(8):
    print(f"  {palabra}: {count}")
```

**Resultado esperado:** `spark` debe aparecer primero con frecuencia ≥ 5.

### `groupByKey` vs `reduceByKey`

Compara ambas transformaciones produciendo el mismo resultado.

```python
ventas = sc.parallelize([
    ("tecnologia", 1500), ("muebles", 350), ("tecnologia", 400),
    ("muebles", 200), ("hogar", 45), ("tecnologia", 150),
    ("muebles", 280), ("tecnologia", 650), ("hogar", 120),
    ("tecnologia", 75),
])

# Approach A: groupByKey (agrupa, luego suma)
resultado_group = ventas \
    .groupByKey() \
    .map(lambda x: (x[0], sum(x[1])))

# Approach B: reduceByKey (reduce localmente, luego shuffle)
resultado_reduce = ventas \
    .reduceByKey(lambda a, b: a + b)

print("Con groupByKey:")
print(sorted(resultado_group.collect()))

print("Con reduceByKey:")
print(sorted(resultado_reduce.collect()))

# Verifica que producen el mismo resultado
print("¿Resultados iguales?", sorted(resultado_group.collect()) == sorted(resultado_reduce.collect()))
```

**Pregunta:** ¿Por qué `reduceByKey` es más eficiente que `groupByKey` incluso si producen el mismo resultado? ¿Qué hace `reduceByKey` antes del shuffle que `groupByKey` no hace?

### `sortByKey`: ranking

A partir del Word Count del ejercicio 1, usa `sortByKey` para ordenar el resultado **alfabéticamente** y luego **por frecuencia**.

```python
# Usa el word_count del ejercicio 1
# (puedes volver a calcularlo si es necesario)

# Ordenar alfabéticamente (por clave = palabra)
por_alfabeto = word_count.map(lambda x: (x[0], x[1])).sortByKey(ascending=True)
print("Top 5 palabras en orden alfabético:")
print(por_alfabeto.take(5))

# Ordenar por frecuencia (intercambia clave y valor para usar sortByKey)
por_frecuencia = word_count \
    .map(lambda x: (x[1], x[0])) \   # intercambia: (count, palabra)
    .sortByKey(ascending=False) \
    .map(lambda x: (x[1], x[0]))     # restaura: (palabra, count)

print("\nTop 5 palabras por frecuencia:")
print(por_frecuencia.take(5))
```

### `join`: combinar dos datasets

Une los datos de empleados con su departamento para crear un reporte.

```python
empleados = sc.parallelize([
    (1, "Ana García"),
    (2, "Carlos López"),
    (3, "María Torres"),
    (4, "José Ramírez"),
    (5, "Lucía Flores"),
])
# formato: (id_empleado, nombre)

departamentos = sc.parallelize([
    (1, ("Ingeniería", 8500)),
    (2, ("Marketing",  6200)),
    (3, ("Ingeniería", 7800)),
    (4, ("Finanzas",   9100)),
    (6, ("RRHH",       5500)),   # empleado 6 no existe en empleados
])
# formato: (id_empleado, (departamento, salario))

# TODO: realiza el join para obtener (nombre, departamento, salario)
# Pista: join retorna (clave, (valor1, valor2))
reporte = empleados.join(departamentos) \
    .map(lambda x: ___)  # transforma al formato (nombre, depto, salario)

print("Reporte de empleados:")
for registro in sorted(reporte.collect()):
    print(" ", registro)

# Pregunta: ¿Por qué el empleado 6 ("RRHH") no aparece en el resultado?
# ¿Qué tipo de join usarías para incluirlo?
```

**Resultado esperado:**
```
('Ana García', 'Ingeniería', 8500)
('Carlos López', 'Marketing', 6200)
('José Ramírez', 'Finanzas', 9100)
('María Torres', 'Ingeniería', 7800)
```

### `distinct`: eliminar duplicados

El siguiente log de accesos tiene registros duplicados (misma IP accediendo al mismo recurso). Usa `distinct` para limpiar el dataset y analiza el resultado.

```python
log_accesos = sc.parallelize([
    ("192.168.1.1", "/home"),
    ("192.168.1.2", "/productos"),
    ("192.168.1.1", "/home"),        # duplicado
    ("192.168.1.3", "/contacto"),
    ("192.168.1.2", "/productos"),   # duplicado
    ("192.168.1.4", "/home"),
    ("192.168.1.1", "/productos"),
    ("192.168.1.3", "/contacto"),    # duplicado
    ("192.168.1.5", "/home"),
    ("192.168.1.1", "/home"),        # duplicado
])

print("Registros totales:", log_accesos.count())

# TODO: elimina los duplicados
log_unico = log_accesos.___()

print("Registros únicos:", log_unico.count())

# Bonus: cuenta cuántas IPs únicas hay
ips_unicas = log_accesos.map(___).distinct()
print("IPs únicas:", ips_unicas.count())

# Bonus: cuenta cuántas visitas únicas (IP, recurso) hay por recurso
visitas_por_recurso = log_unico \
    .map(lambda x: (x[1], 1)) \
    .reduceByKey(lambda a, b: a + b) \
    .sortBy(lambda x: x[1], ascending=False)

print("Visitas únicas por recurso:")
print(visitas_por_recurso.collect())
```

---

## Acciones

### `collect()` vs `take(n)` vs `first()`

Explora las diferencias entre estas tres acciones y cuándo es apropiado usar cada una.

```python
# 1a. collect() — trae todos los elementos al Driver
todos = ventas.collect()
print(f"collect() → {len(todos)} elementos")
print("Primero:", todos[0])

# 1b. take(n) — trae los primeros n elementos
primeros_3 = ventas.take(3)
print(f"\ntake(3) → {primeros_3}")

# 1c. first() — trae solo el primer elemento
primero = ventas.first()
print(f"\nfirst() → {primero}")

# 1d. takeOrdered(n) — trae los n elementos más pequeños (ordenados)
# TODO: obtén los 3 productos más baratos usando takeOrdered
mas_baratos = ventas.takeOrdered(3, key=___)
print(f"\n3 más baratos: {mas_baratos}")
```

**Pregunta de reflexión:** Tienes un RDD con 50 millones de registros. ¿Usarías `collect()` o `take(10)` para inspeccionar los datos? ¿Por qué?

### `count()` y `countByKey()`

```python
# 2a. count() — número total de elementos
total = ventas.count()
print("Total de productos:", total)

# 2b. countByValue() — frecuencia de cada valor único
# Para RDDs de pares: usa countByKey()
por_categoria = ventas.map(lambda x: (x[0], 1)).countByKey()
print("\nProductos por categoría:")
for categoria, cantidad in sorted(por_categoria.items()):
    print(f"  {categoria}: {cantidad}")

# 2c. Cuenta cuántos productos tienen precio > 200
# TODO: usa filter + count
caros = ventas.filter(___).count()
print(f"\nProductos con precio > S/200: {caros}")
```

**Resultado esperado:**
```
Total de productos: 10
Productos por categoría:
  hogar: 2
  muebles: 3
  tecnologia: 5
Productos con precio > S/200: 5
```

### `reduce()`: agregaciones personalizadas

```python
precios = ventas.map(lambda x: x[2])  # RDD solo con precios: [1500, 350, ...]

# 3a. Suma total de ventas
total_ventas = precios.reduce(lambda a, b: a + b)
print("Suma total:", total_ventas)

# 3b. Precio máximo
precio_max = precios.reduce(lambda a, b: ___)
print("Precio máximo:", precio_max)

# 3c. Precio mínimo
precio_min = precios.reduce(lambda a, b: ___)
print("Precio mínimo:", precio_min)

# 3d. Producto más caro (usando el RDD completo, no solo precios)
# TODO: usa reduce sobre el RDD ventas para encontrar el registro con mayor precio
producto_mas_caro = ventas.reduce(lambda a, b: ___)
print("Producto más caro:", producto_mas_caro)
```

**Resultado esperado:**
```
Suma total: 3680
Precio máximo: 1500
Precio mínimo: 30
Producto más caro: ('tecnologia', 'laptop', 1500)
```

### `sum()`, `mean()`, `max()`, `min()`

PySpark expone acciones de estadística básica directamente sobre RDDs numéricos.

```python
precios = ventas.map(lambda x: float(x[2]))

# TODO: completa usando las acciones directas del RDD
print("Suma:", precios.___)
print("Media:", precios.___)
print("Máximo:", precios.___)
print("Mínimo:", precios.___)

# stats() retorna todas las estadísticas de una vez
estadisticas = precios.stats()
print("\nEstadísticas completas:")
print(estadisticas)

# Calcula el precio promedio por categoría usando map + reduceByKey
promedio_por_cat = ventas \
    .map(lambda x: (x[0], (x[2], 1))) \
    .reduceByKey(lambda a, b: (a[0]+b[0], a[1]+b[1])) \
    .map(lambda x: (x[0], round(x[1][0] / x[1][1], 2)))

print("\nPrecio promedio por categoría:")
for cat, prom in sorted(promedio_por_cat.collect()):
    print(f"  {cat}: S/{prom}")
```

### `saveAsTextFile()`: guardar resultados

```python
import shutil

# Calcula el resumen por categoría (total de ventas)
resumen = ventas \
    .map(lambda x: (x[0], x[2])) \
    .reduceByKey(lambda a, b: a + b) \
    .map(lambda x: f"{x[0]},{x[1]}")  # formato CSV

# Define la ruta de salida
ruta_salida = "/tmp/resumen_ventas"

# Elimina si ya existe (Spark no sobreescribe directorios)
shutil.rmtree(ruta_salida, ignore_errors=True)

# TODO: guarda el RDD en la ruta especificada
resumen.___(___)

# Verifica el resultado leyendo los archivos generados
print("Archivos generados:")
for archivo in sorted(os.listdir(ruta_salida)):
    print(" ", archivo)

# Lee y muestra el contenido
rdd_leido = sc.textFile(ruta_salida)
print("\nContenido del archivo:")
for linea in rdd_leido.collect():
    print(" ", linea)
```

**Observación:** `saveAsTextFile` genera **un archivo por partición**. Si tienes 4 particiones, obtendrás `part-00000`, `part-00001`, `part-00002`, `part-00003`. Usa `rdd.coalesce(1).saveAsTextFile(...)` para obtener un solo archivo (con precaución en producción).