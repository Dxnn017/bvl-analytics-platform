"""Pruebas focalizadas del correctivo BVL F8. 100 % offline."""
import copy
import hashlib
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.ingestion import prevalidar_cotizaciones_lote as pre
from scripts.ingestion import corregir_candidato_bvl_f8 as correction
from scripts.ingestion import recibir_cotizaciones_landing as landing
from scripts.processing import cotizaciones_gcs_f8_io as io
from scripts.processing import f8_cotizaciones_workflows_contrato as wf
from scripts.processing import f8_cotizaciones_resultado_gcs as res

RUN = 'bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z'
SOURCE = pre.BVL_SOURCE_URL


def row(ticker='TESTA1', currency='S/', **kw):
    r = {'FechaCotizacion': '27/11/2026', 'Valor': ticker,
         'Descripcion': f'Valor BVL {ticker}', 'FechaAnterior': '26/11/2026',
         'Cierre_Anterior': '10', 'Cierre_Actual': '10',
         'Apertura_Actual': '10', 'Maxima_Actual': '11', 'Minima_Actual': '9',
         'Promedio_Actual': '10', 'Monto_Negociado': 1000,
         'FechaRegistro': '29/11/2026 01:52:57 a.m.', 'Moneda': currency}
    r.update(kw)
    return r


def meta():
    return {'origen_real': 'BVL', 'fuente': SOURCE,
            'fecha_boletin': '2026-11-27', 'sha256_html_original': 'a' * 64,
            'run_id_candidato': RUN}


def document(rows=None):
    return {'Resultado': rows if rows is not None else [row()], 'MetadatosFuente': meta()}


def raw(document):
    return json.dumps(document, ensure_ascii=False).encode()


def ctx(dataset):
    attempt = 'attempt-bvl-f8-01'
    version = 'v01-bvl-bronze-inicial-20261125-001-cotizaciones-4cd3944afbbf413e'
    return {'schema_version': wf.SCHEMA,
            'run_id': RUN, 'attempt_id': attempt, 'dataset': dataset,
            'ingestion_date': '2026-11-29',
            'bronze': {'input_uris': [f'gs://{wf.BRONZE}/{dataset}/run_id={RUN}/data.json'],
                       'manifest_uri': f'gs://{wf.CONTROL}/manifests/bronze/{dataset}/run_id={RUN}/manifest.json',
                       'manifest_generation': '10', 'manifest_sha256': 'b'*64},
            'silver': {'registry_uri': wf.REGISTRY, 'registry_generation': '5', 'registry_sha256': 'c'*64,
                       'version': version, 'version_uri': f'gs://{wf.SILVER}/versions/{wf.PRODUCT}/version={version}/',
                       'manifest_uri': f'gs://{wf.SILVER}/versions/{wf.PRODUCT}/version={version}/manifest.json',
                       'manifest_generation': '8', 'manifest_sha256': 'd'*64},
            'stage_uri': f'gs://{wf.SILVER}/staging/{wf.PRODUCT}/run_id={RUN}/attempt_id={attempt}/',
            'audit_prefix': f'gs://{wf.CONTROL}/audit/silver/cotizaciones/run_id={RUN}/attempt_id={attempt}/'}


class FakeBlob:
    def __init__(self, data, generation):
        self._raw, self.generation = data, str(generation)
    def reload(self, retry=None):
        pass
    def download_as_bytes(self, *, if_generation_match, retry=None):
        if str(if_generation_match) != self.generation:
            raise ValueError('generation changed')
        return self._raw


class FakeBucket:
    def __init__(self, blobs):
        self.blobs = blobs
    def blob(self, key, generation=None):
        return self.blobs[key]


class FakeClient:
    def __init__(self, objects):
        self.blobs = {}
        for uri, (data, gen) in objects.items():
            bucket, path = io.split_uri(uri)
            self.blobs[(bucket, path)] = FakeBlob(data, gen)
    def bucket(self, name):
        return FakeBucket({k:v for (b,k),v in self.blobs.items() if b==name})


class FocusedBVL(unittest.TestCase):
    def test_bvl_procedencia_y_moneda(self):
        r = pre.validate_bytes(raw(document([row(),row('TESTB1','US$')])))
        self.assertEqual(r['fuente'], 'bvl/cotizaciones')
        self.assertEqual(r['monedas_bvl'], {'PEN':1,'USD':1})
        self.assertEqual(r['campos_derivados'], ['Descripcion','FechaRegistro'])

    def test_cuatro_casos_fuera_de_rango_rechazados(self):
        for ticker in correction.QUARANTINE:
            with self.subTest(ticker=ticker):
                r = row(ticker, Promedio_Actual='12')
                with self.assertRaisesRegex(pre.InvalidBatch,'fuera de rango'):
                    pre.validate_bytes(raw(document([r])))

    def test_no_permitir_suplantacion_smv(self):
        sample = document()
        sample['MetadatosFuente']['origen_real']='SMV'
        with self.assertRaises(pre.InvalidBatch):
            pre.validate_bytes(raw(sample))
        del sample['MetadatosFuente']
        with self.assertRaisesRegex(pre.InvalidBatch,'sin MetadatosFuente'):
            pre.validate_bytes(raw(sample))

    def test_url_origen_no_validada_falla(self):
        d=document();d['MetadatosFuente']['fuente']='https://example.com/otro'
        with self.assertRaises(pre.InvalidBatch):pre.validate_bytes(raw(d))

    def test_moneda_invalida_falla(self):
        with self.assertRaisesRegex(pre.InvalidBatch,'Moneda'):
            pre.validate_bytes(raw(document([row(currency='EUR')])))

    def test_derivacion_incorrecta_falla(self):
        with self.assertRaisesRegex(pre.InvalidBatch,'Descripcion'):
            pre.validate_bytes(raw(document([row(Descripcion='Empresa SMV')])))

    def test_fecha_boletin_no_coincide_falla(self):
        with self.assertRaisesRegex(pre.InvalidBatch,'fecha cotizacion'):
            pre.validate_bytes(raw(document([row(FechaCotizacion='26/11/2026')])))

    def test_legacy_smv_no_cambia(self):
        r = row();r.pop('Moneda')
        z=pre.validate_bytes(raw({'Resultado':[r]}))
        self.assertEqual(z['fuente'],'smv/cotizaciones')
        self.assertIsNone(z['monedas_bvl'])

    def test_workflows_admite_ambas_fuentes_sin_mezclarlas(self):
        for dataset in ('smv/cotizaciones', 'bvl/cotizaciones'):
            c=ctx(dataset)
            self.assertEqual(wf.validate(c)['dataset'],dataset)
            self.assertEqual(wf.plan(c)['dataset'],dataset)
        c=ctx('bvl/cotizaciones')
        c['bronze']['input_uris']=[x.replace('/bvl/','/smv/') for x in c['bronze']['input_uris']]
        with self.assertRaises(wf.InvalidContext):wf.validate(c)

    def test_receipt_dataset_bvl(self):
        c=ctx('bvl/cotizaciones')
        report={'run':RUN,'estado':'SIN_CAMBIOS','current':c['silver']['version_uri'],
                'dataset':'bvl/cotizaciones'}
        payload, rawdata = res.serialize_result(RUN,c['attempt_id'],c['audit_prefix'],c['stage_uri'],report)
        self.assertEqual(payload['dataset'],'bvl/cotizaciones')
        self.assertEqual(json.loads(rawdata)['dataset'],'bvl/cotizaciones')

    def test_io_valida_BVL_pinned(self):
        c=ctx('bvl/cotizaciones')
        br=c['bronze']['input_uris'][0];mu=c['bronze']['manifest_uri']
        data=raw(document()); manifest={'run_id':RUN,'dataset':'bvl/cotizaciones',
               'status':'BRONZE_COMPLETADO','quality_approved':True,'silver_consumption_allowed':True,
               'files':[{'uri':br,'generation':'19','size_bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}]}
        mr=raw(manifest)
        client=FakeClient({br:(data,'19'),mu:(mr,'20')})
        kw={'run_id':RUN,'bronze_inputs':[br],'bronze_manifest_uri':mu,
            'bronze_manifest_generation':'20','bronze_manifest_sha256':hashlib.sha256(mr).hexdigest(),
            'silver_current':c['silver']['version_uri'],'stage_root':c['stage_uri']}
        result=io.verify_context(client, **kw)
        self.assertEqual(result['dataset'],'bvl/cotizaciones')
        manifest['dataset']='smv/cotizaciones'
        mr=raw(manifest);client=FakeClient({br:(data,'19'),mu:(mr,'20')})
        kw['bronze_manifest_sha256']=hashlib.sha256(mr).hexdigest()
        with self.assertRaises(io.EntradaF8Invalida):io.verify_context(client,**kw)

    def test_io_rechaza_BVL_sin_metadata(self):
        c=ctx('bvl/cotizaciones');br=c['bronze']['input_uris'][0];mu=c['bronze']['manifest_uri']
        data=raw({'Resultado':[row()]});manifest={'run_id':RUN,'dataset':'bvl/cotizaciones',
          'status':'BRONZE_COMPLETADO','quality_approved':True,'silver_consumption_allowed':True,
          'files':[{'uri':br,'generation':'19','size_bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}]}
        mr=raw(manifest)
        client=FakeClient({br:(data,'19'),mu:(mr,'20')})
        kw={'run_id':RUN,'bronze_inputs':[br],'bronze_manifest_uri':mu,
            'bronze_manifest_generation':'20','bronze_manifest_sha256':hashlib.sha256(mr).hexdigest(),
            'silver_current':c['silver']['version_uri'],'stage_root':c['stage_uri']}
        with self.assertRaises(pre.InvalidBatch):io.verify_context(client,**kw)

    def test_correction_preserva_4_sin_reejecutar_html(self):
        rows=[row(f'VALID{i:03d}', currency='S/' if i<40 else 'US$') for i in range(56)]
        for t in sorted(correction.QUARANTINE):
            rows.append(row(t, currency='US$' if t=='ETFPERUD' else 'S/', Promedio_Actual='12'))
        doc={'Resultado':rows,'MetadatosFuente':meta()}
        orig=correction.dump(doc)
        man={'source':'bvl','dataset':'bvl/cotizaciones','status':'CANDIDATO',
             'validation_approved':False,'quality_ratified':False,'published_gcs_uri':None,
             'run_id':RUN,'file_count':1,'files':[{'sha256':correction.sha(orig),'size_bytes':len(orig)}],
             'transformacion':{},'total_size_bytes':len(orig)}
        result=correction.correct(orig,correction.dump(man),'f'*64)
        revised=json.loads(result[correction.JSON_FILENAME])
        self.assertEqual(len(revised['Resultado']),56)
        self.assertEqual(len(json.loads(result['cuarentena_4_valores.json'])['registros']),4)
        self.assertEqual(pre.validate_bytes(result[correction.JSON_FILENAME])['fuente'],'bvl/cotizaciones')
        self.assertEqual(json.loads(result['manifest_bronze_candidato.json'])['validation_approved'],False)


if __name__=='__main__':
    unittest.main()
