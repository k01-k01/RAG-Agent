"""
从 ../../proto 生成 python gRPC stub 到 generated/。

使用方法：
    cd python
    python scripts/generate_proto.py

前置依赖（requirements.txt）：
    grpcio==1.66.2
    grpcio-tools==1.66.2
    protobuf==5.28.2
"""
import pathlib
import subprocess
import sys
import re

ROOT = pathlib.Path(__file__).resolve().parents[2]
PROTO = ROOT / "proto"
OUT = pathlib.Path(__file__).resolve().parents[1] / "generated"

# 找出项目根（同时校验 proto 目录存在）
if not PROTO.is_dir():
    print(f"ERROR: proto 目录不存在: {PROTO}", file=sys.stderr)
    sys.exit(1)

OUT.mkdir(parents=True, exist_ok=True)

# 已知 5 个子包，按字母序处理，让 generated/ 下的包能被 import
PKAGES = ["common", "chat", "cache", "conversation", "embedding"]
for pkg in PKAGES:
    (OUT / pkg / "v1").mkdir(parents=True, exist_ok=True)
    # 中间层 __init__.py（让 generated/<pkg> 是 package）
    middle_init = OUT / pkg / "__init__.py"
    if not middle_init.exists():
        middle_init.write_text('"""Auto-generated package for gRPC stubs."""\n', encoding="utf-8")

# generated/__init__.py
init_root = OUT / "__init__.py"
if not init_root.exists():
    init_root.write_text('"""Auto-generated gRPC stubs from ../../proto."""\n', encoding="utf-8")

# 编译参数：-I 包含目录、--python_out 消息代码、--grpc_python_out 服务代码
protoc_args = [
    "-I", str(PROTO),
    f"--python_out={OUT}",
    f"--grpc_python_out={OUT}",
]

protos = sorted(PROTO.rglob("*.proto"))
if not protos:
    print(f"ERROR: 没在 {PROTO} 找到任何 .proto 文件", file=sys.stderr)
    sys.exit(1)

print(f"Generating gRPC stubs to: {OUT}")
for proto in protos:
    print(f"  - {proto.relative_to(ROOT)}")
    subprocess.check_call([sys.executable, "-m", "grpc_tools.protoc", *protoc_args, str(proto)])


# post-process: protoc 4.x 输出的是绝对 import（from <pkg>.v1 import <pkg>_pb2），
# 它依赖 sys.path 里能找到顶层 <pkg>/，对 generated/<pkg>/v1/ 这种布局不友好。
# 1) 把所有 *_pb2.py / *_pb2_grpc.py 里的绝对 import 改成包内相对 import。
# 2) 扫描每个 _pb2.py 引用了哪些兄弟 package 的 _pb2，把它们注入到对应的 v1/__init__.py。
ABS_IMPORT_RE = re.compile(r"^from (\w+)\.v1 import (\w+_pb2) as (\w+)", re.MULTILINE)

for py in OUT.rglob("*_pb2.py"):
    if py.name == "__init__.py":
        continue
    text = py.read_text(encoding="utf-8")
    new = ABS_IMPORT_RE.sub(r"from . import \2 as \3", text)
    if new != text:
        py.write_text(new, encoding="utf-8")

for py in OUT.rglob("*_pb2_grpc.py"):
    text = py.read_text(encoding="utf-8")
    new = ABS_IMPORT_RE.sub(r"from . import \2 as \3", text)
    if new != text:
        py.write_text(new, encoding="utf-8")

# 扫描每个包依赖哪些兄弟 package 的 _pb2
deps: dict[str, set[str]] = {}
for py in OUT.rglob("*_pb2.py"):
    if py.name == "__init__.py":
        continue
    rel = py.relative_to(OUT)
    pkg = rel.parts[0]
    text = py.read_text(encoding="utf-8")
    for m in re.finditer(r"^from \. import (\w+_pb2) as", text, re.MULTILINE):
        dep = m.group(1).removesuffix("_pb2")
        if dep != pkg:
            deps.setdefault(pkg, set()).add(dep)

# 重新生成 v1/__init__.py：先注入兄弟依赖，再 import 自己
for pkg in PKAGES:
    v1_init = OUT / pkg / "v1" / "__init__.py"
    has_pb2 = (OUT / pkg / "v1" / f"{pkg}_pb2.py").exists()
    has_grpc = (OUT / pkg / "v1" / f"{pkg}_pb2_grpc.py").exists()
    lines = ['"""Auto-generated package for gRPC stubs."""']
    for dep in sorted(deps.get(pkg, set())):
        lines.append(f"from generated.{dep}.v1 import {dep}_pb2 as {dep}_pb2")
    if has_pb2:
        lines.append(f"from . import {pkg}_pb2")
    if has_grpc:
        lines.append(f"from . import {pkg}_pb2_grpc")
    v1_init.write_text("\n".join(lines) + "\n", encoding="utf-8")

print("Done.")
