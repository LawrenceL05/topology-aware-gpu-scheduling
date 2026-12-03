"""Exercise real startup rollback after a successful frontend readiness completion."""

import json
import time
from pathlib import Path

import ray
from ray.util.placement_group import placement_group_table

from topology_scheduler import (
    DynamoConfig,
    DynamoService,
    Workload,
    choose_placement,
    discover_planner_nodes,
)
from topology_scheduler.dynamo_backend import DynamoLifecycleError, _frontend_probe


def main():
    config = DynamoConfig.from_contract(namespace="nrp-qwen", system_port_base=18401)
    ray.init(
        namespace="topology-scheduler-dynamo",
        num_cpus=1,
        num_gpus=1,
        resources={"topology_node:local": 1},
        include_dashboard=False,
    )
    try:
        nodes = discover_planner_nodes()
        if len(nodes) != 1 or nodes[0].available_gpus != 1:
            raise RuntimeError("Expected one physical GPU on one Ray node")
        plan = choose_placement(nodes, Workload(1, 2, {nodes[0].gpu_model: 1}), {})
        group = None

        def reject_ready(config, **kwargs):
            nonlocal group
            ready = _frontend_probe(config, **kwargs)
            if kwargs.get("completion") and ready:
                group = service.group
                raise RuntimeError("injected failure after readiness completion")
            return ready

        service = DynamoService(plan, config, _probe=reject_ready)
        try:
            service.start()
        except DynamoLifecycleError as exc:
            if (
                group is None
                or "injected failure after readiness completion" not in str(exc)
            ):
                raise
        else:
            service.close()
            raise AssertionError("Expected startup failure")
        (record,) = service.records
        receipt = json.loads(Path(record["receipt"]).read_text())
        assert receipt["token"] == record["token"] and receipt["stopped"] is True
        assert service.state == "closed"
        service.close()
        deadline = time.monotonic() + 15
        while placement_group_table(group).get("state") != "REMOVED":
            if time.monotonic() > deadline:
                raise TimeoutError(
                    "Ray did not remove the failed service's reservation"
                )
            time.sleep(0.1)

        @ray.remote(num_gpus=1)
        def reacquire():
            return ray.get_gpu_ids()

        gpu_ids = ray.get(reacquire.remote(), timeout=30)
        assert len(gpu_ids) == 1
        result = {
            "gpu_model": nodes[0].gpu_model,
            "failure": "injected after readiness completion",
            "shutdown": service.state,
            "guardian_confirmed_stop": True,
            "placement_group": "REMOVED",
            "gpu_ids_after_reacquisition": gpu_ids,
        }
        Path("/tmp/qwen-rollback.json").write_text(json.dumps(result, indent=2))
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
