# IOMETE SDK

This is the IOMETE SDK for Python.
It provides convenient access to the IOMETE API from applications written in the Python language.

## Installation

Install the package with:

```bash
pip install iomete-sdk
```

## Usage - Spark Job API

### Import and initialize the client
```python
from iomete_sdk.spark import SparkJobApiClient
from iomete_sdk.spark.spark_job import Flow, Priority

HOST = "<DATAPLANE_HOST>" # https://dataplane-endpoint.example.com
API_KEY = "<IOMETE_API_KEY>"
DOMAIN = "<IOMETE_DOMAIN>"

job_client = SparkJobApiClient(
    host=HOST,
    api_key=API_KEY,
    domain=DOMAIN
)
```

### Enums

The SDK provides strict enum validation for `flow` and `priority` fields:

- **Flow**: `Flow.LEGACY` (`"LEGACY"`), `Flow.PRIORITY` (`"PRIORITY"`)
- **Priority**: `Priority.NORMAL` (`"NORMAL"`), `Priority.HIGH` (`"HIGH"`)

### Create a new job
```python
response = job_client.create_job(payload={
        "name": "job-name",
        "bundleId": "bundle-id",
        "flow": Flow.LEGACY.value,
        "priority": Priority.NORMAL.value,
        "namespace": "k8s-namespace",
        "jobUser": "job-user",
        "jobType": "MANUAL/SCHEDULED/STREAMING",
        "template": {
            "applicationType": "python",
            "image": f"iomete/spark-py:3.5.3-v1",
            "mainApplicationFile": "path/to/job.py",
            "configMaps": [{
                "key": "application.conf",
                "content": "[SELECT 1]",
                "mountPath": "/etc/configs"
            }],
            "deps": {
                "pyFiles": ["path/to/dependencies.zip"]
            },
            "instanceConfig": {
                "singleNodeDeployment": False, "driverType": "driver-x-small",
                "executorType": "exec-x-small", "executorCount": 1
            },
            "restartPolicy": {"type": "Never"},
            "maxExecutionDurationSeconds": "max-execution-duration",
            "volumeId": "volume-id",
        }
    })

job_id = response["id"]
```

**Note:** `bundleId` is required. `flow` and `priority` are optional but validated against enum values if provided.

### Get jobs
```python
response = job_client.get_jobs()
```

### Get job by ID
```python
response = job_client.get_job_by_id(job_id=job_id)
```

### Get job by name
```python
response = job_client.get_job_by_name(job_name="job-name")
```

### Update job
```python
response = job_client.update_job(job_id=job_id, payload=updated_payload)
```

### Delete job
```python
response = job_client.delete_job_by_id(job_id=job_id)
```


### Submit job run
```python
response = job_client.submit_job_run(job_id=job_id, payload={})
```

### Cancel job run
```python
response = job_client.cancel_job_run(job_id=job_id, run_id=run_id)
```

### Get Job Runs
```python
response = job_client.get_job_runs(job_id=job_id)
```

### Get Job Run
```python
response = job_client.get_job_run_by_id(job_id=job_id, run_id=run_id)
```

### Get Job Run Logs
```python
response = job_client.get_job_run_logs(job_id=job_id, run_id=run_id, time_range="5m")
```
**Supported Time Range:** 5m, 15m, 30m, 1h, 3h, 6h, 12h, 24h, 2d, 7d, 14d, 30d

### Get Job Run Metrics
```python
response = job_client.get_job_run_metrics(job_id=job_id, run_id=run_id)
```

## Usage - Data Security API

### Import and initialize the client
```python
from iomete_sdk.security import DataSecurityApiClient

security_client = DataSecurityApiClient(
    host=HOST,
    api_key=API_KEY
)

access_policies = security_client.get_access_policies()
masking_policies = security_client.get_masking_policies()
filter_policies = security_client.get_filter_policies()
```

The client manages global policies through the admin data security API at `{host}/api/v1/admin/data-security`, which needs IOMETE 3.1.0 or later. From IOMETE 4.0.3, policies owned by a domain are not visible here. `domain` is accepted for backward compatibility and ignored.

The token owner must be a super admin or hold the Data Security and Audit Manager admin role (on 3.1.0, any admin user works). From IOMETE 4.0.0, Read-Only Admins can also call the get methods.

Enum values this SDK version doesn't know are returned as plain strings and sent back unchanged.
