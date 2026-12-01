# Live KAI validation

On December 1, 2026 the configured Nautilus cluster reported Kubernetes v1.34.11. API discovery for scheduling.run.ai/v2alpha2 returned HTTP 404. The namespace cannot admit the adapter's PodGroup on this cluster. No KAI workload was submitted and no execution or cleanup claim follows from this preflight.

Run the validation on a KAI 0.17.0 installation with an accessible queue, kubectl and the Python Kubernetes client pointed at the same cluster. Choose a node whose hostname label matches its Kubernetes node name and which provides a free nvidia.com/gpu.

    python -m examples.kai_live_validation --namespace NAMESPACE --queue QUEUE --node HOSTNAME

Capture stdout and stderr, installed scheduler image/version, queue configuration and GPU operator version with the run. The driver exercises the adapter twice. The second pod deliberately exits with code 17 after emitting the GPU UUID. Both runs check the actual GPU and host and wait for deletion of both Kubernetes objects.
