# gpu-pip spike

Throwaway code. It measures point-in-polygon on a GPU (wgpu) against the CPU.
It is a separate crate and has no link to Beacon.

## Run

```
cargo run --release -- [points] [vertices] [vulkan|dx12|any] [f32|f64] [file]
```

- `f32` sends 32-bit offsets from the polygon origin. This is the main path.
- `f64` runs the kernel in 64-bit. It needs `SHADER_F64` (Vulkan only).
- `file` adds the raw-file path. The file bytes go directly into the upload buffer.
  The shader converts 64-bit values to 32-bit offsets. It needs `SHADER_F64`.
- On macOS use `any`. Metal has no 64-bit shader floats, so `f64` and `file` stop with an error.

## Results on an AMD Radeon integrated GPU (Vulkan, 24 CPU threads)

| Run | CPU, 1 thread | CPU, 24 threads | GPU |
|---|---|---|---|
| 10 M points, 64 vertices | 418 ms | 41 ms | 68 ms |
| 50 M points, 64 vertices | 2086 ms | 167 ms | 281 ms |
| 10 M points, 1024 vertices | 4488 ms | 420 ms | 691 ms |

Raw-file path, file in the page cache:

| Run | File to CPU | File to CPU to GPU | File to GPU, direct |
|---|---|---|---|
| 10 M points, 64 vertices | 71 ms | 99 ms | 103 ms |
| 50 M points, 64 vertices | 335 ms | 485 ms | 498 ms |
| 10 M points, 1024 vertices | 443 ms | 727 ms | 593 ms |

- The GPU result differs from the 64-bit CPU result on 3 of 10 million points.
- Absolute 32-bit coordinates differ on 68 points.
- The 64-bit kernel is about 15 times slower than the 32-bit kernel.

## Open points

- No run on a discrete GPU or on Apple Silicon yet.
- The 64-bit kernel with 1024 vertices stopped with a destroyed buffer. The probable cause is a lost device.
- The raw shader is 18% faster with 1024 vertices. The cause is unknown.
- The raw-file path has no Metal version. Integer math in the shader is a possible fix.

## Design direction

An engine option per query (`SET beacon.engine = 'gpu'` or a JSON field).
A physical rule replaces supported nodes with one fused GPU node, from the scan upwards.
Unsupported nodes stay on the CPU. The backend choice (wgpu or cuDF) is open.
