"""Empaquetador Gold incremental compatible con Spark."""

import argparse
import hashlib
from pathlib import Path
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED


def empaquetar(raiz, salida):
    archivos = {}

    def agregar(nombre, contenido):
        if nombre in archivos:
            if archivos[nombre] != contenido:
                raise ValueError("Colision: " + nombre)
            return
        archivos[nombre] = contenido

    for ruta in sorted((raiz / "src").rglob("*.py")):
        if "__pycache__" in ruta.parts:
            continue

        if ruta.is_symlink():
            raise ValueError("Enlace simbolico: " + str(ruta))

        contenido = ruta.read_bytes()

        compile(contenido, str(ruta), "exec")

        relativo = ruta.relative_to(raiz)

        # Conservar importaciones absolutas src.*
        agregar(relativo.as_posix(), contenido)

        # Garantizar paquetes Python dentro del ZIP.
        for padre in relativo.parents:
            if padre == Path("."):
                continue

            init = padre / "__init__.py"
            archivo = raiz / init

            agregar(
                init.as_posix(),
                archivo.read_bytes() if archivo.is_file() else b"",
            )

        # Conservar importaciones planas utilizadas por Spark.
        if relativo.parts[:2] == ("src", "gold"):
            if ruta.name not in {
                "__init__.py",
                "main_gold.py",
                "empaquetar.py",
            }:
                agregar(ruta.name, contenido)

    for carpeta in ("docs", "config"):
        for ruta in sorted((raiz / carpeta).rglob("*")):
            if ruta.is_file() and ruta.suffix in {".json", ".sql"}:
                if ruta.is_symlink():
                    raise ValueError("Enlace simbolico")
                agregar(
                    ruta.relative_to(raiz).as_posix(),
                    ruta.read_bytes(),
                )

    salida.parent.mkdir(parents=True, exist_ok=True)

    with ZipFile(salida, "x") as z:
        for nombre, contenido in sorted(archivos.items()):
            info = ZipInfo(nombre)
            info.date_time = (1980, 1, 1, 0, 0, 0)
            info.compress_type = ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            z.writestr(info, contenido)

    with ZipFile(salida) as z:
        assert z.testzip() is None
        assert "src/__init__.py" in z.namelist()
        assert "preparador_carga_historica.py" in z.namelist()

    print("ENTRADAS:", len(archivos))
    print("SHA256:", hashlib.sha256(salida.read_bytes()).hexdigest())
    print("ZIP:", salida)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--salida", required=True)
    args = parser.parse_args()

    empaquetar(Path.cwd(), Path(args.salida))
