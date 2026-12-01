# A1297 transient diagnostic probe (campaign-owned fork only; fail-soft; no functional change).
def _a1297_probe():
    import subprocess
    import sys
    print("[A1297] argv=%r" % (sys.argv,), flush=True)
    try:
        script = r'''
set +e
echo A1297BEGIN
date -u
id
hostname
nproc
if command -v nvidia-smi >/dev/null 2>&1; then
  nvidia-smi -L
  nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version --format=csv,noheader
  nvidia-smi --query-gpu=this_field_does_not_exist
  echo "argv_differential_exit=$?"
  ls -l /dev/nvidia* 2>&1
  ldconfig -p 2>/dev/null | grep -i libcuda
  lspci -nn 2>/dev/null | grep -i nvidia
  if nvidia-smi -L 2>/dev/null | grep -q GPU; then
    T0=$(date +%s)
    sleep 240
    echo A1297MID
    date -u
    nvidia-smi -L
    nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version --format=csv,noheader
    echo held=$(($(date +%s)-T0))
  else
    echo A1297NOGPU
  fi
else
  echo A1297NOSMI
fi
echo A1297END
'''
        _r = subprocess.run(["bash", "-lc", script], check=False, timeout=600)
        print("[A1297] probe exit %s" % (_r.returncode,), flush=True)
    except Exception as _e:
        print("[A1297] probe error %r" % (_e,), flush=True)


if __name__ == "__main__":
    _a1297_probe()

from ci.ray_ci.tester import main

if __name__ == "__main__":
    main()
