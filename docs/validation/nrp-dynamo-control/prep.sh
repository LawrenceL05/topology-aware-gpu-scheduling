set -eu
role=$1
head_ip=$2
export HOME=/tmp/dyn-home HF_HOME=/tmp/dyn-hf HF_HUB_DISABLE_XET=1 OMP_NUM_THREADS=1
export PYTHONPATH=/tmp/dyn-extra:/tmp
export ETCD_ENDPOINTS=http://$head_ip:2379 NATS_SERVER=nats://$head_ip:4222 DYN_NAMESPACE=dyn-aa
mkdir -p "$HOME"
cd /tmp
if ! python -c 'import ray; assert ray.__version__=="2.55.0"'; then
  if [ -n "${AA54_WHEELS:-}" ]; then
    python -m pip install --no-index --find-links="$AA54_WHEELS" --require-hashes \
      --target=/tmp/dyn-extra --no-deps -r deploy/measurement/phase3c-ray.txt
  else
    python -m pip install --target=/tmp/dyn-extra --no-deps ray==2.55.0
  fi
fi
python -c 'from huggingface_hub import snapshot_download; snapshot_download("Qwen/Qwen3-0.6B",revision="c1899de289a04d12100db370d81485cdf75e47ca",allow_patterns=["*.json","*.safetensors","*.txt","*.jinja"])'
if [ "$role" = a ]; then
  tar -xzf etcd.tgz
  tar -xzf nats.tgz
  ./etcd-v3.5.21-linux-amd64/etcd --listen-client-urls "http://$head_ip:2379" --advertise-client-urls "$ETCD_ENDPOINTS" >/tmp/etcd.log 2>&1 &
  ./nats-server-v2.10.26-linux-amd64/nats-server -a "$head_ip" -js -sd /tmp/dyn-nats >/tmp/nats.log 2>&1 &
  python -m dynamo.frontend --http-host 0.0.0.0 --http-port 8001 --router-mode kv --discovery-backend etcd --request-plane nats --event-plane nats >/tmp/frontend.log 2>&1 &
  python -m ray.scripts.scripts start --head --port=6379 --node-ip-address="$head_ip" --num-cpus=1 --num-gpus=1 --resources='{"topology_node:a":1}' --include-dashboard=false
else
  until python -c 'import sys,socket; socket.create_connection((sys.argv[1],6379),1).close()' "$head_ip" 2>/dev/null; do sleep 2; done
  python -m ray.scripts.scripts start --address="$head_ip:6379" --num-cpus=1 --num-gpus=1 --resources='{"topology_node:b":1}'
fi
touch /tmp/aa-ready
