#!/usr/bin/env bash
set -e

BUCKET_NAME="${1:-open-traffic-nyc-taxi-2026}"
REGION="us-east-1"
OWNER_TAG="TranTienDat_24110198"

echo ">>> 1. Tạo S3 Bucket: $BUCKET_NAME tại $REGION"
aws s3api create-bucket --bucket "$BUCKET_NAME" --region "$REGION"

echo ">>> 2. Bật Block All Public Access"
aws s3api put-public-access-block \
  --bucket "$BUCKET_NAME" \
  --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

echo ">>> 3. Bật mã hóa mặc định SSE-S3 (AES256)"
aws s3api put-bucket-encryption \
  --bucket "$BUCKET_NAME" \
  --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'

echo ">>> 4. Gắn Tags Project và Owner"
aws s3api put-bucket-tagging \
  --bucket "$BUCKET_NAME" \
  --tagging "TagSet=[{Key=Project,Value=OpenTrafficAnalysis},{Key=Owner,Value=$OWNER_TAG}]"

echo ">>> 5. Tạo 7 tiền tố thư mục chuẩn"
for prefix in raw lookup scripts logs curated agg athena-results; do
  aws s3api put-object --bucket "$BUCKET_NAME" --key "${prefix}/"
done

echo ">>> Hoàn tất thiết lập S3 Bucket!"
aws s3 ls "s3://$BUCKET_NAME/"