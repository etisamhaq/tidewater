# Runbook: storage (S3-compatible)

## Every file is corrupt / "Negative size passed to PyBytes"
Symptom: PyIceberg fails reading a manifest; objects start with bytes like `261\r`.
Cause: the AWS SDK sent an `aws-chunked` upload with a trailing checksum (the
default since early 2025) and the store saved the chunk framing as data.
Fix: `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` and
`AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` for every client. The app sets
them in `config.get_settings()`; Trino gets them as JVM properties and env vars.
Files already written this way must be deleted; they cannot be repaired.
