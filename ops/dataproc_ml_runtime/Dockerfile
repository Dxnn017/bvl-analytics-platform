# Runtime ML F8 para Dataproc Serverless 2.2 (Spark 3.5): la imagen previa (gold-ml-runtime@f72afefd…) + numpy/pandas.
# Solo agrega una capa al venv /opt/f8-venv (PYSPARK_PYTHON); no cambia usuario, PATH ni las dependencias existentes.
FROM southamerica-west1-docker.pkg.dev/bvl-analytics-2026/bvl-dataproc-f8/gold-ml-runtime@sha256:f72afefdc2842230b68d569ce31f3499d537993c8bc32035f7ce324e708ad1f2
USER root
COPY requirements-ml.txt /tmp/requirements-ml.txt
RUN /opt/f8-venv/bin/pip install --no-cache-dir --disable-pip-version-check -r /tmp/requirements-ml.txt \
 && /opt/f8-venv/bin/python -m pip check \
 && /opt/f8-venv/bin/python -c "import numpy, pandas, pyarrow; assert numpy.__version__ == '1.26.4' and pandas.__version__ == '2.2.3' and pyarrow.__version__ == '17.0.0'" \
 && chmod -R a+rX /opt/f8-venv && rm -f /tmp/requirements-ml.txt
USER spark
