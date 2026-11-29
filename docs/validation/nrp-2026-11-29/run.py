import ctypes as c
import json
import os
import socket
import time
from dataclasses import asdict
from pathlib import Path
import ray
from topology_scheduler import Workload, choose_placement, discover_ray_gpu_inventory
from topology_scheduler.links import ProbeParameters, measure_ray_links, resolve_link_costs
from topology_scheduler.ray_backend import run

def gpu_work(rank):
    import ctypes as c, socket, time, ray
    lib = c.CDLL("libcuda.so.1")
    def check(rc):
        if rc: raise RuntimeError(f"CUDA error {rc}")
    check(lib.cuInit(0))
    dev=c.c_int(); check(lib.cuDeviceGet(c.byref(dev),0))
    ctx=c.c_void_p(); check(lib.cuDevicePrimaryCtxRetain(c.byref(ctx),dev))
    check(lib.cuCtxSetCurrent(ctx))
    ptr=c.c_uint64(); size=16*1024*1024
    check(lib.cuMemAlloc_v2(c.byref(ptr),c.c_size_t(size)))
    try:
        check(lib.cuMemsetD32_v2(ptr,37,c.c_size_t(size//4)))
        check(lib.cuCtxSynchronize())
        start=time.perf_counter()
        for i in range(32):
            check(lib.cuMemsetD32_v2(ptr,i,c.c_size_t(size//4)))
        check(lib.cuCtxSynchronize())
        elapsed=time.perf_counter()-start
        value=c.c_uint32()
        check(lib.cuMemcpyDtoH_v2(c.byref(value),ptr,c.c_size_t(4)))
        assert value.value==31
        return {"rank":rank,"host":socket.gethostname(),"node":ray.get_runtime_context().get_node_id(),"gpu":ray.get_gpu_ids(),"seconds":elapsed}
    finally:
        lib.cuMemFree_v2(ptr)
        lib.cuCtxSetCurrent(None)
        lib.cuDevicePrimaryCtxRelease_v2(dev)

ray.init(address="auto",runtime_env={"working_dir":os.getcwd()})
try:
    inventories=discover_ray_gpu_inventory(timeout=90)
    assert len(inventories)==2
    nodes=[x.as_planner_node() for x in inventories]
    result={"inventory":[asdict(x) for x in inventories],"profiles":{},"placements":[]}
    for node in nodes:
        profile=run(choose_placement([node],Workload(1,0.1,{node.gpu_model:1}),{}),gpu_work)[0]
        result["profiles"][node.name]=profile
    report=measure_ray_links(parameters=ProbeParameters(duration_seconds=1,warmup_seconds=0.25,timeout_seconds=25),allow_network_load=True)
    result["links"]=report.as_dict()
    links=resolve_link_costs(report,[n.name for n in nodes],max_age_seconds=300).bandwidth_gbps
    print("LINKS",links,flush=True)
    estimates={n.gpu_model:result["profiles"][n.name]["seconds"] for n in nodes}
    for count in (1,2):
        for policy in ("gpu_count","combined"):
            plan=choose_placement(nodes,Workload(count,0.1,estimates),links,policy=policy)
            t=time.perf_counter()
            actual=run(plan,gpu_work)
            assert len({row["node"] for row in actual})==count
            record={"workers":count,"policy":policy,"targets":[x.name for x in plan.workers],"wall_seconds":time.perf_counter()-t,"actual":actual}
            result["placements"].append(record)
            print(record,flush=True)
    Path("/tmp/nrp-cross-result.json").write_text(json.dumps(result,indent=2))
finally:
    ray.shutdown()
