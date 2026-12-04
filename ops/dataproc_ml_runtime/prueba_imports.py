"""Prueba de imports con el intérprete de la imagen (/opt/f8-venv/bin/python) y el código exacto del release ML.

Se ejecuta en la imagen de prueba con PYTHONPATH=<pyspark 3.5>:/assets/bvl_ml.zip:/assets/quality_f8_ml_candidate.zip.
Importa cada módulo del paquete ML, el verificador Quality y lo que pyspark.ml necesita (numpy<2, pandas, pyarrow).
"""
import importlib
import json
import sys
import zipfile

MODULOS_EXTRA = ['numpy', 'pandas', 'pyarrow', 'google.cloud.bigquery', 'google.cloud.storage', 'google.cloud.kms',
                 'cryptography', 'pyspark', 'pyspark.ml', 'pyspark.ml.classification', 'pyspark.ml.feature',
                 'pyspark.ml.functions', 'pyspark.ml.util', 'pyspark.ml.linalg', 'quality_f8_ml']

nombres = [n[:-3].replace('/', '.').removesuffix('.__init__') for n in zipfile.ZipFile('/assets/bvl_ml.zip').namelist()
           if n.endswith('.py')]
res = {}
for m in MODULOS_EXTRA + nombres:
    mod = importlib.import_module(m)
    res[m] = getattr(mod, '__version__', 'ok')
import numpy, pandas, pyarrow, pyspark  # noqa: E401
assert numpy.__version__.startswith('1.') and pyspark.__version__.startswith('3.5.')
from quality_f8_ml import verificar
assert verificar(b'{}', b'', {}) is False  # el verificador carga y rechaza lo no firmado
print(json.dumps({'interprete': sys.executable, 'python': sys.version.split()[0], 'modulos': res}, indent=1))
print('IMPORTS_ML_OK')
