import os
import io
import pandas as pd
from sqlalchemy import create_engine
from google.cloud import storage
import functions_framework
from datetime import datetime
import pytz
from flask import jsonify

def get_db_engine():
    """Establece la conexión con Cloud SQL usando Unix Sockets."""
    user = os.environ['DB_USER']
    password = os.environ['DB_PASS']
    db_name = os.environ['DB_NAME']
    instance = "brainsoflending:us-central1:upperwritinganalyticsdb"
    url = f"postgresql+psycopg2://{user}:{password}@/{db_name}?host=/cloudsql/{instance}"
    return create_engine(url)

def verify_api_key(request):
    """Verifica que la API Key sea válida."""
    expected_key = os.environ.get('API_KEY')
    if not expected_key:
        return False
    provided_key = request.headers.get('X-API-Key')
    if not provided_key:
        auth_header = request.headers.get('Authorization', '')
        if auth_header.startswith('Bearer '):
            provided_key = auth_header[7:]
    return provided_key == expected_key

@functions_framework.http
def process_daily_parquet(req):
    """Procesa archivos Parquet desde GCS y los carga en PostgreSQL."""
    if not verify_api_key(req):
        return jsonify({"error": "Unauthorized", "message": "API Key inválida o faltante"}), 401
    
    tz = pytz.timezone('America/Bogota')
    args = req.get_json(silent=True) or req.args
    dt = args.get("dt") or datetime.now(tz).strftime('%Y-%m-%d')
    preview_mode = str(args.get("preview", "false")).lower() == "true"
    bucket_name = os.environ.get("BUCKET_NAME", "landing_brainsoflending")
    blob_path = f"exports/FIBrainsOfLendingAnalytics/dt={dt}/000000000000.parquet"

    client = storage.Client()
    blob = client.bucket(bucket_name).blob(blob_path)

    if not blob.exists():
        return jsonify({"error": "File not found", "message": f"No se encontró el archivo para la fecha {dt}"}), 404

    try:
        buffer = io.BytesIO()
        blob.download_to_file(buffer)
        buffer.seek(0)
        df = pd.read_parquet(buffer)

        if not df.empty:
            first_val = str(df.iloc[0, 0]).strip().lower()
            col_name = str(df.columns[0]).strip().lower()
            if first_val == col_name:
                df = df.iloc[1:].reset_index(drop=True)

        df.columns = [c.replace(':', '').replace(' ', '_').lower().replace('__', '_') for c in df.columns]
        df['load_ts'] = datetime.now(tz)

        target_columns = [
            'tenant_id', 'tenant_name', 'opportunity_id', 'opportunity_name',
            'salesforce_opportunity_id', 'created_at', 'created_by_email',
            'timeline_continue_with_broker', 'timeline_verify_account',
            'timeline_add_opp', 'timeline_classify_docs_continue',
            'timeline_create_opp', 'timeline_docs_sent_platform',
            'timeline_sync_completed', 'timeline_sync_to_crm',
            'timeline_finish_document_processing', 'load_ts'
        ]

        df_final = df[[c for c in target_columns if c in df.columns]]

        if preview_mode:
            return jsonify({
                "status": "PREVIEW_MODE",
                "processed_date": dt,
                "rows_found": len(df_final),
                "sample": df_final.head(5).to_dict(orient="records")
            })

        engine = get_db_engine()
        registros = df_final.to_dict(orient='records')

        if len(registros) > 0:
            from sqlalchemy import text
            cols_str = ", ".join(df_final.columns)
            placeholders = ", ".join([f":{c}" for c in df_final.columns])
            insert_query = text(f"INSERT INTO fibrainsoflending ({cols_str}) VALUES ({placeholders})")
            with engine.connect() as conn:
                conn.execute(insert_query, registros)
                conn.commit()

        return jsonify({
            "status": "success", 
            "message": f"Carga completada para {dt}",
            "rows_inserted": len(registros)
        })

    except Exception as e:
        print(f"CRITICAL ERROR: {str(e)}")
        return jsonify({"error": str(e)}), 500
