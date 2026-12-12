# Vendored kata-agent wire contract

This directory holds the protobuf messages the Cloud Hypervisor sandbox
backend (`ray/experimental/sandbox/backend/vm/kata_agent.py`) exchanges with
kata-agent over ttRPC, so the backend needs no Kata source or Go/Rust stubs.

- `kata_agent.proto`: a hand-authored subset of Kata Containers 4.4.0's
  `src/libs/protocols/protos/{agent,oci,types,health}.proto`, with only the
  messages and fields the backend sends or reads. The agent frames fields by
  number, so the field numbers reproduce upstream's. **Do not renumber
  fields.** When the backend needs another field, copy its number from the
  upstream proto of Kata Containers 4.4, the release the backend requires.
  Moving to another release means checking these messages against its
  protos, and updating the required release in the docs.
- `ttrpc.proto`: the ttRPC envelope (`Request`, `Response`) from
  `github.com/containerd/ttrpc`, and the part of `google.rpc.Status` a
  response carries.
- The proto packages carry a `ray_sandbox_kata.` prefix. Protobuf registers
  every message by its full name in one process-wide descriptor pool, so
  without the prefix these stubs could collide with another copy of the Kata
  protos in the same process. The prefix never reaches the wire: fields are
  framed by number, and ttRPC routes on the service and method names in the
  envelope (`grpc.AgentService`, `grpc.Health`), which the client sets as
  strings.
- `*_pb2.py`: generated protobuf message stubs, checked in, so only the
  `protobuf` runtime is needed at build and test time. The top-level
  `.gitignore` ignores `*_pb2.py`; use `git add -f` when adding a new stub.

## Regenerating

Compile from the repo's `python/` directory so the generated imports are
package-qualified. The pinned `grpcio-tools` emits protobuf 4.25-era gencode,
which runs on every protobuf runtime Ray supports.

```bash
pip install "grpcio-tools==1.62.3"
cd python
python -m grpc_tools.protoc -I . --python_out=. \
  ray/experimental/sandbox/backend/vm/_proto/ttrpc.proto \
  ray/experimental/sandbox/backend/vm/_proto/kata_agent.proto
```
