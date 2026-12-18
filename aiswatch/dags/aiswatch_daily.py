"""Pipeline batch hằng ngày: mỗi task là một pod chạy image aiswatch."""
from datetime import timedelta
import pendulum
from airflow.sdk import DAG, Param
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

IMAGE = '10.10.0.10:30500/aiswatch:0.2.0'
# Ngày dữ liệu D cần xử lý: lấy từ tham số "day" khi trigger tay; bỏ trống thì lấy ngày trước logical date
# (file ngày D có trên kho vào hôm sau). Airflow 3 cho trigger không có logical date: khi đó dùng run_after.
DAY = '{{ params.day or macros.ds_add((logical_date or dag_run.run_after) | ds, -1) }}'
START = pendulum.datetime(2026, 2, 26, tz='UTC')
# Chỉ chạy khi trigger tay (chọn ngày trong form). Muốn chạy tự động mỗi sáng thì đổi thành '0 6 * * *'.
SCHEDULE = None
ENV = [k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name='aiswatch-config')),
       k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name='aiswatch-secrets'))]
# ConfigMap đã trỏ sang bộ live; ghi rõ ở đây để DAG không bao giờ ghi nhầm vào bucket/db demo cũ (giữ lại để quay lui).
LIVE = {'S3_BUCKET': 'aiswatch-live', 'MONGO_DB': 'aiswatch_live', 'AISWATCH_MODE': 'live'}
VOL = k8s.V1Volume(name='scratch', empty_dir=k8s.V1EmptyDirVolumeSource(size_limit='12Gi'))
MOUNT = k8s.V1VolumeMount(name='scratch', mount_path='/data')


def res(cpu, mem):
    return k8s.V1ResourceRequirements(requests={'cpu': cpu, 'memory': mem}, limits={'memory': mem})


def pod(task_id, module, name, cpu='1', mem='2Gi', **kw):
    return KubernetesPodOperator(task_id=task_id, name=f'aiswatch-{task_id}'.replace('_', '-'), namespace='aiswatch', image=IMAGE,
                                 cmds=['python', '-m', f'aiswatch.{module}'], arguments=[name, '--day', DAY], env_from=ENV, env_vars=LIVE,
                                 volumes=[VOL], volume_mounts=[MOUNT], container_resources=res(cpu, mem), get_logs=True,
                                 on_finish_action='delete_pod', node_selector={'aiswatch/role': 'compute'}, startup_timeout_seconds=600, skip_on_exit_code=99, **kw)


with DAG('aiswatch_daily', schedule=SCHEDULE, start_date=START, catchup=False, max_active_runs=1,
         params={'day': Param(None, type=['null', 'string'], format='date', title='Ngày dữ liệu cần xử lý',
                              description='Ngày AIS (UTC) cần tải và chấm điểm. Bỏ trống = ngày trước logical date. '
                                          'Cần đủ 30 ngày trước đó đã xử lý thì mới chấm điểm được.')},
         default_args=dict(retries=1, retry_delay=timedelta(minutes=5)), tags=['aiswatch', 'batch']) as dag:
    labels = pod('refresh_labels', 'step', 'labels', mem='1Gi')
    download = pod('download', 'step', 'download', mem='1Gi', retries=3, retry_delay=timedelta(minutes=30))
    bronze = pod('bronze', 'step', 'bronze', cpu='2', mem='5Gi')
    gx_bronze = pod('gx_bronze', 'quality', 'bronze')
    silver = pod('silver', 'step', 'silver', cpu='2', mem='5Gi')
    gx_silver = pod('gx_silver', 'quality', 'silver')
    features_day = pod('features_day', 'step', 'features_day', cpu='2', mem='5Gi')
    gx_features_day = pod('gx_features_day', 'quality', 'features_day')
    tracks = pod('tracks', 'step', 'tracks', cpu='2', mem='5Gi')
    rolling = pod('rolling', 'step', 'rolling', mem='4Gi')
    gx_features = pod('gx_features', 'quality', 'features')
    predict = pod('predict', 'step', 'predict', cpu='2', mem='4Gi', depends_on_past=True)
    gx_predict = pod('gx_predict', 'quality', 'predict')
    publish = pod('publish', 'step', 'publish', mem='4Gi')
    cleanup = pod('cleanup', 'step', 'cleanup', mem='512Mi', trigger_rule='none_failed')

    labels >> download >> bronze >> gx_bronze >> silver >> gx_silver >> features_day >> gx_features_day
    gx_features_day >> [tracks, rolling]
    rolling >> gx_features >> predict >> gx_predict
    [tracks, gx_predict] >> publish >> cleanup
    tracks >> cleanup
