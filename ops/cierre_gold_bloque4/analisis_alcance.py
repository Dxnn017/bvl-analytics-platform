"""Analisis estatico de alcance de variables (UnboundLocalError / nombres no definidos) por funcion.

    python ops/cierre_gold_bloque4/analisis_alcance.py <script.py> [<script_original.py>]

Para cada funcion: nombres locales (asignados en la funcion) que se leen antes de su primera
asignacion en orden de codigo, y nombres leidos que no son locales, globales del modulo ni builtins.
Si se da el original, solo informa hallazgos NUEVOS respecto de el.
"""
import ast
import builtins
import sys


def _locales(fn):
    loc, glob = set(), set()
    for n in ast.walk(fn):
        if isinstance(n, (ast.Global, ast.Nonlocal)):
            glob |= set(n.names)
    for a in fn.args.posonlyargs + fn.args.args + fn.args.kwonlyargs:
        loc.add(a.arg)
    for a in (fn.args.vararg, fn.args.kwarg):
        if a:
            loc.add(a.arg)
    for n in ast.walk(fn):
        if n is not fn and isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            loc.add(n.name)
        if isinstance(n, ast.Name) and isinstance(n.ctx, (ast.Store, ast.Del)):
            loc.add(n.id)
        if isinstance(n, (ast.Import, ast.ImportFrom)):
            for al in n.names:
                loc.add((al.asname or al.name).split('.')[0])
        if isinstance(n, ast.ExceptHandler) and n.name:
            loc.add(n.name)
    return loc - glob


def _nodos_propios(fn):
    """Nodos de la funcion sin entrar en funciones/lambdas/comprehensions anidadas (otro alcance)."""
    pila = list(ast.iter_child_nodes(fn))
    while pila:
        n = pila.pop()
        yield n
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef,
                          ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            continue
        pila.extend(ast.iter_child_nodes(n))


def analizar(texto):
    arbol = ast.parse(texto)
    modulo = set()
    for n in ast.walk(arbol):
        if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store):
            modulo.add(n.id)
        if isinstance(n, (ast.FunctionDef, ast.ClassDef)):
            modulo.add(n.name)
        if isinstance(n, (ast.Import, ast.ImportFrom)):
            for al in n.names:
                modulo.add((al.asname or al.name).split('.')[0])
        if isinstance(n, ast.Global):
            modulo |= set(n.names)
    hallazgos = set()
    for fn in ast.walk(arbol):
        if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        loc = _locales(fn)
        args = {a.arg for a in fn.args.posonlyargs + fn.args.args + fn.args.kwonlyargs}
        primera_store, primera_load = {}, {}
        for n in _nodos_propios(fn):
            if isinstance(n, ast.Name):
                pos = (n.lineno, n.col_offset)
                d = primera_store if isinstance(n.ctx, ast.Store) else primera_load
                if n.id not in d or pos < d[n.id]:
                    d[n.id] = pos
            if isinstance(n, (ast.Import, ast.ImportFrom)):
                for al in n.names:
                    nm = (al.asname or al.name).split('.')[0]
                    pos = (n.lineno, n.col_offset)
                    if nm not in primera_store or pos < primera_store[nm]:
                        primera_store[nm] = pos
        for nm, pos in primera_load.items():
            if nm in loc and nm not in args and nm in primera_store and pos < primera_store[nm]:
                # lectura en la misma linea de un aumento (x+=1) o en el valor de su propia asignacion
                hallazgos.add(('LECTURA_ANTES_DE_ASIGNAR', fn.name, nm))
            if nm not in loc and nm not in modulo and not hasattr(builtins, nm):
                hallazgos.add(('NOMBRE_NO_DEFINIDO', fn.name, nm))
    return hallazgos


def main():
    nuevo = analizar(open(sys.argv[1], encoding='utf-8').read())
    if len(sys.argv) > 2:
        nuevo -= analizar(open(sys.argv[2], encoding='utf-8').read())
    for h in sorted(nuevo):
        print(*h)
    print('HALLAZGOS_NUEVOS', len(nuevo))
    sys.exit(1 if nuevo else 0)


if __name__ == '__main__':
    main()
