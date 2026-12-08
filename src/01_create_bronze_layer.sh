# Creates the bronze layer. It means that it uploads the raw CSV files to the Onyxia S3 bucket.
set -euo pipefail

BUCKET="${BUCKET:-$KUBERNETES_NAMESPACE}"
PREFIX="s3://$BUCKET/tennis/bronze"

aws s3 cp data/raw/ "$PREFIX/" --recursive --exclude "*" --include "*.csv"

echo "Contents of $PREFIX:"
aws s3 ls "$PREFIX/" --human-readable --summarize
date
echo "Namespace: $KUBERNETES_NAMESPACE"