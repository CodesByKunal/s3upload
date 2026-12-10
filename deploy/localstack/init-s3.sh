#!/bin/bash
# Runs inside LocalStack once it is ready. Mirrors the production bucket
# settings described in docs/DESIGN.md.
set -euo pipefail
BUCKET="${S3_BUCKET:-consultation-recordings-local}"

awslocal s3api create-bucket --bucket "$BUCKET" \
  --create-bucket-configuration LocationConstraint=ap-south-1 >/dev/null

# Nothing in this bucket is ever public.
awslocal s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

# Objects are owned by the bucket owner; ACLs are disabled.
awslocal s3api put-bucket-ownership-controls --bucket "$BUCKET" \
  --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'

# Encrypt at rest by default (the service also asks for SSE on every upload).
awslocal s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"aws:kms"},"BucketKeyEnabled":true}]}'

# Keep every version (protects against accidental overwrite/delete) and clean
# up parts left behind by multipart uploads that never completed.
awslocal s3api put-bucket-versioning --bucket "$BUCKET" --versioning-configuration Status=Enabled
awslocal s3api put-bucket-lifecycle-configuration --bucket "$BUCKET" --lifecycle-configuration '{
  "Rules": [{"ID": "abort-incomplete-mpu", "Status": "Enabled", "Filter": {"Prefix": ""},
             "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}]}'

# Refuse plain-HTTP access.
awslocal s3api put-bucket-policy --bucket "$BUCKET" --policy "{
  \"Version\": \"2012-10-17\",
  \"Statement\": [{\"Sid\": \"DenyInsecureTransport\", \"Effect\": \"Deny\", \"Principal\": \"*\",
    \"Action\": \"s3:*\", \"Resource\": [\"arn:aws:s3:::$BUCKET\", \"arn:aws:s3:::$BUCKET/*\"],
    \"Condition\": {\"Bool\": {\"aws:SecureTransport\": \"false\"}}}]}"

touch /tmp/s3-ready
echo "bucket $BUCKET ready"
