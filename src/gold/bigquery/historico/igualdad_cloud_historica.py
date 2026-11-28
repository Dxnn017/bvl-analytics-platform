"""Comparacion integral Parquet local frente a BigQuery staging.

No presenta jobs, no escribe tablas ni autoriza publicaciones.
"""

import math

from collections import Counter
from collections.abc import Mapping
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq

from control_ejecucion_historica import (
    PRODUCTS,
    require,
)

from ejecutor_historico_candidato import (
    ROWS,
    KEYS,
    COLS,
    PART,
    CLUSTER,
)

from sesion_cloud_historica import (
    sha,
)

from preparador_carga_historica import (
    cargar_contratos as cargar_contratos_conciliacion,
)

from adaptador_conciliacion_historica import (
    validar_igualdad,
    validar_layout,
)


ALIASES = {
    "INTEGER": "INT64",
    "FLOAT": "FLOAT64",
    "BOOLEAN": "BOOL",
}


def normalizar_tipo(tipo):

    return ALIASES.get(
        tipo.upper(),
        tipo.upper(),
    )


def valor_exacto(valor, tipo):

    tipo = normalizar_tipo(tipo)

    if valor is None:

        return None

    if tipo == "STRING":

        require(
            type(valor) is str,
            "STRING incompatible"
        )

    elif tipo == "DATE":

        require(
            type(valor) is date,
            "DATE incompatible"
        )

    elif tipo == "INT64":

        require(
            type(valor) is int
            and -(2**63) <= valor < 2**63,
            "INT64 incompatible"
        )

    elif tipo == "FLOAT64":

        require(
            type(valor) is float
            and math.isfinite(valor),
            "FLOAT64 incompatible"
        )

    elif tipo == "NUMERIC":

        require(
            isinstance(valor, Decimal)
            and valor.is_finite(),
            "NUMERIC incompatible"
        )

    elif tipo == "BOOL":

        require(
            type(valor) is bool,
            "BOOL incompatible"
        )

    else:

        raise ValueError(
            "Tipo no admitido: " + tipo
        )

    return valor


def normalizar_registro(registro, schema):

    require(
        isinstance(registro, Mapping),
        "Registro incompatible"
    )

    nombres = [
        c["name"]
        for c in schema
    ]

    require(
        set(registro) == set(nombres),
        "Columnas incompatibles"
    )

    valores = []

    for campo in schema:

        valor = valor_exacto(
            registro[campo["name"]],
            campo["type"],
        )

        require(
            valor is not None
            or campo["mode"] == "NULLABLE",
            "Columna requerida nula"
        )

        valores.append(valor)

    return tuple(valores)


def indexar_registros(
    registros,
    schema,
    claves,
    max_filas,
):

    nombres = [
        c["name"]
        for c in schema
    ]

    posiciones = [
        nombres.index(k)
        for k in claves
    ]

    indice = {}
    frecuencias = Counter()

    total = 0
    invalidas = 0

    for registro in registros:

        total += 1

        require(
            total <= max_filas,
            "Cantidad maxima de filas excedida"
        )

        fila = normalizar_registro(
            registro,
            schema,
        )

        clave = tuple(
            fila[i]
            for i in posiciones
        )

        if any(
            v is None
            or (
                isinstance(v, str)
                and not v.strip()
            )
            for v in clave
        ):

            invalidas += 1

            continue

        frecuencias[clave] += 1

        indice.setdefault(
            clave,
            fila,
        )

    duplicadas = sum(
        n - 1
        for n in frecuencias.values()
        if n > 1
    )

    return {
        "index": indice,
        "total": total,
        "invalidas": invalidas,
        "duplicadas": duplicadas,
    }


def comparar_registros(
    producto,
    schema,
    origen,
    destino,
):

    require(
        producto in PRODUCTS,
        "Producto incompatible"
    )

    require(
        len(schema) == COLS[producto],
        "Esquema de comparacion incompatible"
    )

    total = ROWS[producto]

    limite = total + 1000

    a = indexar_registros(
        origen,
        schema,
        KEYS[producto],
        limite,
    )

    b = indexar_registros(
        destino,
        schema,
        KEYS[producto],
        limite,
    )

    claves_a = set(a["index"])
    claves_b = set(b["index"])

    comunes = claves_a & claves_b

    adicionales = len(
        claves_b - claves_a
    )

    faltantes = len(
        claves_a - claves_b
    )

    modificadas = sum(
        a["index"][k] != b["index"][k]
        for k in comunes
    )

    iguales = len(comunes) - modificadas

    aprobado = (
        a["total"] == b["total"] == total
        and iguales == total
        and a["invalidas"] == 0
        and b["invalidas"] == 0
        and a["duplicadas"] == 0
        and b["duplicadas"] == 0
        and adicionales == 0
        and faltantes == 0
        and modificadas == 0
    )

    return {
        "producto": producto,
        "filas_esperadas": total,
        "columnas_comparadas": len(schema),
        "filas_origen": a["total"],
        "filas_destino": b["total"],
        "claves_invalidas_origen": a["invalidas"],
        "claves_invalidas_destino": b["invalidas"],
        "claves_duplicadas_origen": a["duplicadas"],
        "claves_duplicadas_destino": b["duplicadas"],
        "filas_adicionales": adicionales,
        "filas_faltantes": faltantes,
        "filas_modificadas": modificadas,
        "filas_iguales": iguales,
        "igualdad_aprobada": aprobado,
    }


def leer_parquet_local(
    raiz,
    producto,
    propuestos,
    schema,
):

    nombres = [
        c["name"]
        for c in schema
    ]

    refs = [
        r for r in propuestos
        if r["relative_path"].startswith(
            producto + "/"
        )
    ]

    require(
        bool(refs),
        "Producto sin Parquet"
    )

    base = (
        Path(raiz) / "transferencia"
    ).resolve(strict=True)

    for ref in sorted(
        refs,
        key=lambda r: r["relative_path"],
    ):

        ruta = base / ref["relative_path"]

        require(
            ruta.resolve(strict=True) == ruta
            and base in ruta.parents,
            "Ruta Parquet incompatible"
        )

        require(
            ruta.stat().st_size == ref["size_bytes"]
            and sha(ruta.read_bytes()) == ref["sha256"],
            "Parquet local alterado"
        )

        archivo = pq.ParquetFile(ruta)

        require(
            set(archivo.schema_arrow.names)
            == set(nombres),
            "Columnas Parquet incompatibles"
        )

        for lote in archivo.iter_batches(
            batch_size=4096,
            columns=nombres,
        ):

            yield from lote.to_pylist()

        require(
            sha(ruta.read_bytes()) == ref["sha256"],
            "Parquet alterado durante lectura"
        )


def layout_tabla(producto, tabla, plan):

    esperado = [
        (
            c["name"],
            normalizar_tipo(c["type"]),
            c["mode"],
        )
        for c in plan["schema"]
    ]

    observado = [
        (
            c.name,
            normalizar_tipo(c.field_type),
            c.mode,
        )
        for c in tabla.schema
    ]

    require(
        observado == esperado,
        "Esquema BigQuery incompatible"
    )

    particion = tabla.time_partitioning

    require(
        particion is not None
        and particion.type_ == "DAY"
        and particion.field == PART[producto],
        "Particion BigQuery incompatible"
    )

    clustering = list(
        tabla.clustering_fields or []
    )

    require(
        clustering == CLUSTER[producto],
        "Clustering BigQuery incompatible"
    )

    filas = []

    for nombre, _, _ in esperado:

        posicion = (
            clustering.index(nombre) + 1
            if nombre in clustering
            else None
        )

        esperado_particion = (
            "YES"
            if nombre == PART[producto]
            else "NO"
        )

        filas.append({
            "producto": producto,
            "columna": nombre,
            "particion_esperada": esperado_particion,
            "particion_observada": (
                "YES"
                if nombre == particion.field
                else "NO"
            ),
            "clustering_esperado": posicion,
            "clustering_observado": posicion,
            "estado": "OK",
        })

    return filas


class IgualdadHistorica:

    def __init__(self, consultas):

        self.consultas = consultas

        self.sesion = consultas.sesion

        _, self.contratos_conciliacion = (
            cargar_contratos_conciliacion(
                self.sesion.repo
            )
        )

        require(
            set(self.contratos_conciliacion)
            == set(self.sesion.contratos)
            == set(PRODUCTS),
            "Contratos de conciliacion incompletos"
        )

        for producto in PRODUCTS:

            require(
                self.contratos_conciliacion[producto]["gold"]
                == self.sesion.contratos[producto],
                "Contrato Gold de conciliacion distinto"
            )

    def verificar(self, producto):

        self.consultas.verificar()

        plan = self.consultas.staging[
            "plans"
        ][producto]

        # Recuperacion de carga existente.
        # No presenta un nuevo job.
        job = self.consultas.recuperar(
            plan["load_job_id"]
        )

        raw = job.to_api_repr()

        require(
            raw["status"]["state"] == "DONE"
            and not raw["status"].get("errorResult")
            and not raw["status"].get("errors"),
            "Carga no confirmada"
        )

        require(
            int(
                raw["statistics"]["load"]["outputRows"]
            ) == ROWS[producto],
            "Conteo de carga incompatible"
        )

        config = self.consultas.staging[
            "load_configs"
        ][producto]["load"]

        require(
            all(
                raw["configuration"]["load"].get(k) == v
                for k, v in config.items()
            ),
            "Configuracion de carga incompatible"
        )

        self.consultas.verificar()

        tabla = self.sesion.bq.get_table(
            plan["staging"],
            retry=None,
            timeout=60,
        )

        require(
            tabla.reference.path.endswith(
                "/tables/"
                + plan["staging"].split(".")[-1]
            ),
            "Referencia de tabla incompatible"
        )

        require(
            tabla.table_type == "TABLE"
            and tabla.num_rows == ROWS[producto],
            "Tabla staging incompatible"
        )

        require(
            bool(tabla.etag)
            and tabla.modified is not None,
            "Metadatos staging incompletos"
        )

        layout = layout_tabla(
            producto,
            tabla,
            plan,
        )

        self.consultas.verificar()

        def filas_bigquery():

            iterador = self.sesion.bq.list_rows(
                tabla,
                selected_fields=list(tabla.schema),
                page_size=1000,
                max_results=ROWS[producto] + 1001,
                retry=None,
                timeout=60,
            )

            for pagina in iterador.pages:

                self.consultas.verificar()

                require(
                    iterador.total_rows == ROWS[producto],
                    "Conteo remoto incompatible"
                )

                for fila in pagina:

                    yield dict(fila.items())

            require(
                iterador.total_rows == ROWS[producto],
                "Conteo remoto final incompatible"
            )

        igualdad = comparar_registros(
            producto,
            plan["schema"],
            leer_parquet_local(
                self.sesion.raiz,
                producto,
                self.sesion.propuestos,
                plan["schema"],
            ),
            filas_bigquery(),
        )

        self.consultas.verificar()

        posterior = self.sesion.bq.get_table(
            plan["staging"],
            retry=None,
            timeout=60,
        )

        require(
            posterior.etag == tabla.etag
            and posterior.modified == tabla.modified
            and posterior.num_rows == tabla.num_rows,
            "Tabla staging modificada durante lectura"
        )

        self.consultas.verificar()

        contrato = self.contratos_conciliacion[producto]

        validar_igualdad(
            producto,
            igualdad,
            contrato,
            ROWS[producto],
        )

        validar_layout(
            producto,
            layout,
            contrato,
        )

        return {
            "igualdad": igualdad,
            "layout": layout,
        }

    def verificar_lote(self):

        return {
            p: self.verificar(p)
            for p in PRODUCTS
        }
