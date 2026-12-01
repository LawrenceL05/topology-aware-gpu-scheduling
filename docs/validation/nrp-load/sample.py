import time
import pynvml as nv

nv.nvmlInit()
device = nv.nvmlDeviceGetHandleByIndex(0)
while True:
    print(f"{time.time()},{nv.nvmlDeviceGetUtilizationRates(device).gpu}", flush=True)
    time.sleep(1)
