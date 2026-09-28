# Guía de Configuración: PySpark en Docker + VS Code

Esta guía te explica cómo configurar tu entorno de desarrollo para trabajar con PySpark utilizando Docker Compose y Visual Studio Code.

---

## 1. Configuración de `docker-compose.yml`

Se recomienda ajustar el volumen para mapear al directorio por defecto del usuario `jovyan` en la imagen oficial de Jupyter:

```yaml
services:
  pyspark:
    image: jupyter/pyspark-notebook:latest
    ports:
      - "8888:8888"   # Interfaz de Jupyter Lab / Notebooks
      - "4040:4040"   # Spark UI (Monitoreo)
    volumes:
      - ./work:/home/jovyan/work
    environment:
      - JUPYTER_ENABLE_LAB=yes
```

---

## 2. Requisitos de Extensiones en VS Code

Para conectar Visual Studio Code al contenedor y ejecutar código interactivo, instala las siguientes extensiones:

| Extensión | ID de Extensión | Descripción |
| :--- | :--- | :--- |
| **Dev Containers** | `ms-vscode-remote.remote-containers` | Permite abrir carpetas y proyectos dentro de un contenedor en ejecución. |
| **Python** | `ms-python.python` | Ofrece soporte de sintaxis, autocompletado y depuración para Python. |
| **Jupyter** | `ms-toolsai.jupyter` | Permite abrir y ejecutar celdas de cuadernos (`.ipynb`) directamente en VS Code. |

### Cómo instalarlas:
- **Desde la interfaz:** Ve a la pestaña de Extensiones (`Ctrl + Shift + X` o `Cmd + Shift + X` en macOS), busca cada una por su nombre o ID y haz clic en **Install**.
- **Desde la terminal:**
  ```bash
  code --install-extension ms-vscode-remote.remote-containers
  code --install-extension ms-python.python
  code --install-extension ms-toolsai.jupyter
  ```

---

## 3. Formas de Conectar y Ejecutar Código desde VS Code

### Opción A: Mediante Dev Containers (Recomendada)

1. **Inicia el contenedor:**
   ```bash
   docker compose up -d
   ```
2. **Conéctate desde VS Code:**
   - Abre la **Paleta de Comandos** (`Ctrl + Shift + P` o `Cmd + Shift + P`).
   - Selecciona **Dev Containers: Attach to Running Container...**.
   - Elige el contenedor `pyspark`.
3. **Abre el directorio de trabajo:**
   - En la nueva ventana de VS Code, abre la carpeta `/home/jovyan/work`.
4. **Crea y ejecuta tus archivos:**
   - Crea un archivo `.py` o `.ipynb` y ejecútalo directamente.

---

### Opción B: Conexión Interactiva a Servidor Jupyter Existente

1. **Levanta el contenedor en modo interactivo/logs:**
   ```bash
   docker compose up
   ```
2. **Copia el token de Jupyter:**
   - En la salida de la terminal verás un enlace similar a:
     `http://127.0.0.1:8888/lab?token=abcdef123456...`
3. **Selecciona el kernel en VS Code:**
   - Abre un archivo `.ipynb` en tu VS Code local.
   - En la esquina superior derecha del notebook, haz clic en **Select Kernel** $\rightarrow$ **Existing Jupyter Server...**.
   - Pega la URL completa con el token.

---

## 4. Código de Prueba (PySpark)

Crea un archivo llamado `test_pyspark.py` o un cuaderno `.ipynb` con el siguiente código para verificar que la sesión de Spark funciona correctamente:

```python
from pyspark.sql import SparkSession

# Inicializar la sesión de Spark
spark = SparkSession.builder \
    .appName("VSCode-PySpark-Test") \
    .getOrCreate()

# Crear un DataFrame de prueba
data = [("Alice", 34), ("Bob", 45), ("Cathy", 29)]
df = spark.createDataFrame(data, ["Nombre", "Edad"])

# Mostrar los datos en consola
df.show()
```

Una vez ejecutado este código, puedes monitorear los trabajos de Spark en tu navegador ingresando a:
- **Spark UI:** [http://localhost:4040](http://localhost:4040)
- **Jupyter Lab:** [http://localhost:8888](http://localhost:8888)
