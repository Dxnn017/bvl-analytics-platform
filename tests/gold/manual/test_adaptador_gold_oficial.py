"""Pruebas focalizadas sobre expediente real, sin red ni Spark."""
import sys
import os
import unittest
import json
import hashlib
from pathlib import Path
from zipfile import ZipFile
from copy import deepcopy

ROOT=Path(os.environ.get("BVL_REPO",Path.cwd()))
sys.path[:0]=[str(ROOT/"src/gold/bigquery/historico"),str(ROOT/"src/gold/incremental")]
import adaptador_gold_oficial as a

ZIP_SHA="9fa1ed5dd22bca105b8bad6ca6f833b5ee81f07abd8067ee126fca38a7f5381d"
KEY_SHA="b19da9a7bc0c801463003ad009223e5f5421204d5f83396f998d1fc89505439f"
PIN={"generation":"1795889917581317","sha256":"20c1e576b66e4dd57992083451340c65d498b56e2e988554a18b2b01c6e91c91","size_bytes":3502,"uri":a.CURRENT}
ZIP=Path(os.environ.get("BVL_OFFICIAL_ZIP",Path.home()/"ENTREGA_PIERO_FASE7_GOLD_OFICIAL.zip"))

class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with ZipFile(ZIP) as z:
            cls.d={n:z.read(n) for n in z.namelist()}
        cls.key=cls.d["quality/quality_public_kms.pem"]
        cls.co={p:(ROOT/f"docs/bigquery/{p}.json").read_bytes() for p in a.PRODUCTOS}

    def validate(self,d=None,co=None,pin=None,key=None):
        return a.validar_documentos(self.d if d is None else d,self.co if co is None else co,PIN if pin is None else pin,self.key if key is None else key,KEY_SHA)

    def test_real(self):
        r=a.cargar_paquete(ZIP,ZIP_SHA,self.co,PIN,self.key,KEY_SHA)
        self.assertEqual(sum(x["rows"] for x in r["products"].values()),110199)
        self.assertEqual(sum(len(x["files"]) for x in r["products"].values()),192)
        self.assertEqual(sum(x["columns"] for x in r["products"].values()),140)
        self.assertFalse(r["execution_authorized"])
        self.assertFalse(r["physical_files_verified"])
        for p,o in r["origenes_candidatos"].items():
            self.assertEqual(set(o),{"version_id","manifest","manifest_signature","current_registry"})
            self.assertEqual(o["current_registry"],PIN)
            self.assertTrue(all("/versions/" in f["uri"] and "/staging/" not in f["uri"] for f in r["products"][p]["files"]))

    def test_zip_hash(self):
        with self.assertRaises(ValueError):
            a.cargar_paquete(ZIP,"0"*64,self.co,PIN,self.key,KEY_SHA)

    def test_wrong_key(self):
        with self.assertRaises(ValueError):
            self.validate(key=b"wrong")

    def test_wrong_current_generation(self):
        with self.assertRaises(ValueError):
            self.validate(pin=dict(PIN,generation="1"))

    def test_signed_bytes_changed(self):
        names=["control/release.json","quality/approval.json"]+[f"manifests/{p}/manifest.json" for p in a.PRODUCTOS]
        for n in names:
            with self.subTest(n=n):
                d=dict(self.d); d[n]+=b" "
                with self.assertRaises(ValueError):
                    self.validate(d=d)

    def test_signature_invalid(self):
        # Direct test of shared cryptographic verifier, not merely hash mismatch.
        with self.assertRaises(ValueError):
            a.verificar_firma_ecdsa(self.d["control/release.json"],self.d["quality/approval.sig"],self.key)

    def test_registry_changed(self):
        d=dict(self.d); c=a.leer(d["control/current.json"]); c["bigquery_authorized"]=True
        d["control/current.json"]=json.dumps(c).encode()
        with self.assertRaises(ValueError):
            self.validate(d=d)

    def test_contract_changed(self):
        co=dict(self.co); co["empresa_trimestre"]+=b" "
        with self.assertRaises(ValueError):
            self.validate(co=co)

    def test_inventory_changed(self):
        for field,value in [("uri","gs://bvl26-gold-7f3a9c/staging/a.parquet"),("generation","1"),("records_count",999)]:
            with self.subTest(field=field):
                d=dict(self.d); i=a.leer(d["inventario_oficial_192.json"]); i["files"][0][field]=value
                d["inventario_oficial_192.json"]=json.dumps(i).encode()
                with self.assertRaises(ValueError):
                    self.validate(d=d)

    def test_duplicate_json(self):
        with self.assertRaises(ValueError):
            a.leer(b'{"x":1,"x":2}')

    def test_bad_pin(self):
        for r in [dict(PIN,generation="0"),dict(PIN,size_bytes=True),dict(PIN,uri=a.CONTROL+"../x")]:
            with self.subTest(r=r):
                with self.assertRaises(ValueError):
                    a.referencia(r,a.CONTROL)

    def test_operational_block(self):
        with self.assertRaises(PermissionError):
            a.exigir_autorizacion_operativa()

if __name__=="__main__":
    unittest.main(verbosity=2)
