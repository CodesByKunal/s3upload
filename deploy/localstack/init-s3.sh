#!/bin/bash
# Creates our bucket in LocalStack with the same safety settings we'd use on AWS.
set -euo pipefail
B=consultation-recordings-local
awslocal s3api create-bucket --bucket $B --create-bucket-configuration LocationConstraint=ap-south-1 >/dev/null

# Patient data: nothing in this bucket can ever be public.
awslocal s3api put-public-access-block --bucket $B --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

# Encrypt everything at rest by default.
awslocal s3api put-bucket-encryption --bucket $B --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"aws:kms"}}]}'

# Clean up parts of uploads that never finished (e.g. the server was killed mid-upload).
awslocal s3api put-bucket-lifecycle-configuration --bucket $B --lifecycle-configuration \
  '{"Rules":[{"ID":"abort-unfinished-uploads","Status":"Enabled","Filter":{"Prefix":""},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}}]}'

touch /tmp/s3-ready
echo "bucket $B ready"
