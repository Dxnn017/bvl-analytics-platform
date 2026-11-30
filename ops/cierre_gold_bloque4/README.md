# Bloque 4 — adapter de transporte Gold v2

Las etapas `transferir`, `registro`, `etiquetas`, `reconciliar` y `persistir` (release `f74812e`) usan el bootstrap de `cierre_productivo_002`, que lleva el adapter embebido. Ese adapter tiene dos defectos:

1. **`RecursionError`.** `Cliente.get_job` llama a `esperar()`, que llama a `job.result()`; este hace `reload()` y vuelve a llamar a `Cliente.get_job`. Es el mismo ciclo que hizo fallar las ejecuciones `s25tq` y `recuperacion-01`.
2. **`KeyError: 'status'`.** `verificar()` usa `job.to_api_repr()`, que en `google-cloud-bigquery` 3.47 solo prepara el envío y no trae ni `status` ni `statistics`.

La versión 2 (`adapter.py`) toca solo el transporte:
- `get_job` ya no espera;
- la espera es un sondeo con `reload()` y un plazo de 900 s;
- los jobs exponen la vista remota completa.

`normalizar()` y `aplicar_inventario()` quedan idénticos.

`generar_bootstrap.py` reconstruye `bootstrap.py` a partir de la base entregada por Lizeth (`base_cierre_productivo_002/`, con sus SHA verificados) y cambia **solo** la línea `ADAPTER = ...`.

| Archivo | SHA-256 |
|---|---|
| bootstrap base | `ad1274de72707e4bca7b93525f90ef99cfb182b6b4669be6f5e92d2fd9a7f760` |
| adapter base | `d19e9bebffd6db10c1ac9c7b1f5a632794dfcc999c6ccf564fc188aae636987e` |
| **bootstrap v2** (`bootstrap_sha256`) | `a3130919ac2ac3f1cf6d5f28e9e1d36c6ebf6c00e7b6d0546b55bf3025405f57` |
| **adapter v2** (`adapter_source_sha256`) | `6651769ade73a3c4c9aefd23dcc0ceddc96f90a299da52d6158b307e6e4d3f7a` |

Las entradas firmadas de cada etapa del Bloque 4 (`BVL-T22-JOB-INPUT-v1`) deben citar estos dos hashes.

Pruebas: `tests/test_adapter_gold_v2.py`.
- Reproduce los dos defectos con el adapter base.
- Comprueba que la versión 2 no los tiene y que el bootstrap generado solo cambia el adapter.
