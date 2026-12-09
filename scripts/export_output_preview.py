"""Export bounded viewing copies of verified workflow Parquet, without changing it."""

import argparse
import csv
import json
from datetime import date, datetime
from pathlib import Path
from urllib.parse import urlsplit


OUTPUT_NAMES = {
    'cleaned_path': 'cleaned.csv',
    'features_path': 'features.csv',
    'aggregates_path': 'aggregates.csv',
    'quarantine_path': 'quarantine.csv',
    'rejected_path': 'rejected.csv',
}


def ensure_bucket():
    """Prepare an empty MinIO bucket without seeding any synthetic objects."""
    import boto3
    from botocore.exceptions import ClientError
    from processing.config import ProcessingConfig

    config = ProcessingConfig.from_env()
    config.validate()
    client = boto3.client('s3', endpoint_url=config.minio_endpoint,
                          aws_access_key_id=config.minio_access_key,
                          aws_secret_access_key=config.minio_secret_key,
                          region_name=config.minio_region)
    status = 'exists'
    try:
        client.head_bucket(Bucket=config.minio_bucket)
    except ClientError as error:
        if error.response['Error']['Code'] not in {'404', 'NoSuchBucket'}:
            raise
        client.create_bucket(Bucket=config.minio_bucket)
        status = 'created'
    print(json.dumps({'bucket': config.minio_bucket, 'status': status}))


def validate_report(report):
    if report.get('run_status') != 'VERIFIED':
        raise ValueError('Only a successfully written and verified run can be exported')
    counts = [report.get(key) for key in ('input_records', 'valid_records', 'quarantined_records', 'rejected_records')]
    if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts):
        raise ValueError('Invalid record counts')
    if counts[0] != sum(counts[1:]):
        raise ValueError('Input/status counts do not reconcile')
    expected = dict(zip(('cleaned_path', 'features_path', 'quarantine_path', 'rejected_path'),
                        (counts[1], counts[1], counts[2], counts[3])))
    for name in OUTPUT_NAMES:
        item = report['outputs'][name]
        if item.get('read_back_status') != 'PASS':
            raise ValueError('Output was not verified: ' + name)
        count = item.get('records')
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError('Invalid output record count: ' + name)
        if name in expected and count != expected[name]:
            raise ValueError('Output/status count mismatch: ' + name)
        uri = urlsplit(item['path'])
        if uri.scheme != 's3a' or not uri.netloc or uri.username or uri.password or uri.query or uri.fragment:
            raise ValueError('Expected a plain S3A output URI')
        if '..' in uri.path.split('/') or 'raw' in uri.path.split('/'):
            raise ValueError('Refusing raw/traversal output URI')
        if not uri.path.endswith('/' + report['batch_id']):
            raise ValueError('Output belongs to another batch')


def csv_cell(value):
    if value is None:
        return ''
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False, default=str)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def write_csv(path, columns, records):
    with path.open('x', encoding='utf-8-sig', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerows([csv_cell(record[column]) for column in columns] for record in records)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--kind', choices=('Demo', 'Real'), required=True)
    parser.add_argument('--max-rows', type=int, default=1000)
    args = parser.parse_args()
    if not 1 <= args.max_rows <= 10000:
        parser.error('--max-rows must be between 1 and 10000')
    report = json.loads(args.report.read_text(encoding='utf-8-sig'))
    validate_report(report)
    if args.kind == 'Demo' and (report.get('dataset_kind') != 'synthetic-test-fixture' or report['input_records'] != 12):
        raise ValueError('Demo export requires the 12-record synthetic smoke report')
    args.output_dir.mkdir(parents=True, exist_ok=False)

    from dataclasses import replace
    from processing.config import ProcessingConfig, create_spark_session

    config = replace(ProcessingConfig.from_env(), spark_app_name='preview-' + report['batch_id'][:8])
    spark = create_spark_session(config)
    spark.sparkContext.setLogLevel('WARN')
    manifest = {'kind': args.kind, 'batch_id': report['batch_id'], 'max_rows_per_dataset': args.max_rows,
                'purpose': 'Viewing copies only. Preview rows are not representative statistical samples.',
                'null_display': 'Full CSV: empty cell; friendly CSV: NULL. Original Parquet is unchanged.', 'datasets': []}
    try:
        for name, filename in OUTPUT_NAMES.items():
            item = report['outputs'][name]
            frame = spark.read.parquet(item['path'])
            # LIMIT precedes COLLECT: never bring a full real-data output to the driver.
            collected = frame.limit(args.max_rows + 1).collect()
            records = collected[:args.max_rows]
            if len(records) != min(item['records'], args.max_rows):
                raise ValueError('Preview count differs from the verified report: ' + name)
            write_csv(args.output_dir / filename, frame.columns, records)
            manifest['datasets'].append({'file': filename, 'source': item['path'], 'total_records': item['records'],
                                         'preview_records': len(records), 'truncated': len(collected) > args.max_rows})
            if name == 'cleaned_path':
                friendly = []
                for record in records:
                    friendly.append({
                        'Tốc độ byte/s': record['flow_bytes_s'] if record['flow_bytes_s'] is not None else 'NULL',
                        'Cờ lỗi tốc độ': 'Có' if record['flow_bytes_s_invalid'] else 'Không',
                        'Cửa sổ TCP': record['init_win_bytes_forward'] if record['init_win_bytes_forward'] is not None else 'NULL',
                        'Cờ thiếu cửa sổ': 'Có' if record['init_win_fwd_missing'] else 'Không',
                        'Trạng thái': record['quality_status'],
                    })
                columns = ['Tốc độ byte/s', 'Cờ lỗi tốc độ', 'Cửa sổ TCP', 'Cờ thiếu cửa sổ', 'Trạng thái']
                write_csv(args.output_dir / 'xem-ket-qua.csv', columns, friendly)
        (args.output_dir / 'preview-info.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf-8')
        print(json.dumps({'preview_directory': str(args.output_dir), 'kind': args.kind, 'datasets': manifest['datasets']}))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
