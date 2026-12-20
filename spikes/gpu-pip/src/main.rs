//! Throwaway spike: point-in-polygon on the GPU (wgpu) against the CPU.
//!
//! Usage: gpu-pip [points] [vertices] [vulkan|dx12|any] [f32|f64]

use std::time::{Duration, Instant};

const CHUNK: usize = 4 << 20;
const WORKGROUP: u32 = 64;
const SHADER: &str = include_str!("shader.wgsl");
const SHADER_RAW: &str = include_str!("shader_raw.wgsl");

struct Rng(u64);

impl Rng {
    fn next_f64(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn star_polygon(cx: f64, cy: f64, n: usize) -> Vec<[f64; 2]> {
    let mut poly = Vec::with_capacity(n);
    for k in 0..n {
        let angle = std::f64::consts::TAU * k as f64 / n as f64;
        let radius = if k % 2 == 0 { 0.5 } else { 0.3 };
        poly.push([cx + radius * angle.cos(), cy + radius * angle.sin()]);
    }
    poly
}

fn random_points(n: usize, cx: f64, cy: f64, half: f64) -> Vec<[f64; 2]> {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut points = Vec::with_capacity(n);
    for _ in 0..n {
        let x = cx + (rng.next_f64() * 2.0 - 1.0) * half;
        let y = cy + (rng.next_f64() * 2.0 - 1.0) * half;
        points.push([x, y]);
    }
    points
}

fn pip_f64(p: [f64; 2], poly: &[[f64; 2]]) -> u8 {
    let mut inside = 0u8;
    let mut j = poly.len() - 1;
    for k in 0..poly.len() {
        let a = poly[k];
        let b = poly[j];
        if (a[1] > p[1]) != (b[1] > p[1]) {
            let x = (b[0] - a[0]) * (p[1] - a[1]) / (b[1] - a[1]) + a[0];
            if p[0] < x {
                inside ^= 1;
            }
        }
        j = k;
    }
    inside
}

fn pip_f32(p: [f32; 2], poly: &[[f32; 2]]) -> u8 {
    let mut inside = 0u8;
    let mut j = poly.len() - 1;
    for k in 0..poly.len() {
        let a = poly[k];
        let b = poly[j];
        if (a[1] > p[1]) != (b[1] > p[1]) {
            let x = (b[0] - a[0]) * (p[1] - a[1]) / (b[1] - a[1]) + a[0];
            if p[0] < x {
                inside ^= 1;
            }
        }
        j = k;
    }
    inside
}

fn cpu_f64(points: &[[f64; 2]], poly: &[[f64; 2]], out: &mut [u8]) {
    for (i, p) in points.iter().enumerate() {
        out[i] = pip_f64(*p, poly);
    }
}

fn cpu_f64_threads(points: &[[f64; 2]], poly: &[[f64; 2]], out: &mut [u8], threads: usize) {
    let per_thread = points.len().div_ceil(threads).max(1);
    std::thread::scope(|scope| {
        for (part, out_part) in points.chunks(per_thread).zip(out.chunks_mut(per_thread)) {
            scope.spawn(move || cpu_f64(part, poly, out_part));
        }
    });
}

fn to_f32(points: &[[f64; 2]], origin: [f64; 2]) -> Vec<[f32; 2]> {
    let mut out = Vec::with_capacity(points.len());
    for p in points {
        out.push([(p[0] - origin[0]) as f32, (p[1] - origin[1]) as f32]);
    }
    out
}

fn cpu_f32(points: &[[f64; 2]], poly: &[[f64; 2]], origin: [f64; 2]) -> Vec<u8> {
    let poly32 = to_f32(poly, origin);
    let mut out = Vec::with_capacity(points.len());
    for p in points {
        let p32 = [(p[0] - origin[0]) as f32, (p[1] - origin[1]) as f32];
        out.push(pip_f32(p32, &poly32));
    }
    out
}

fn count_diff_u8(a: &[u8], b: &[u8]) -> usize {
    let mut n = 0;
    for i in 0..a.len() {
        if a[i] != b[i] {
            n += 1;
        }
    }
    n
}

fn count_diff_u32(a: &[u8], b: &[u32]) -> usize {
    let mut n = 0;
    for i in 0..a.len() {
        if a[i] as u32 != (b[i / 32] >> (i % 32)) & 1 {
            n += 1;
        }
    }
    n
}

fn ignore_map_result(_: Result<(), wgpu::BufferAsyncError>) {}

struct Gpu {
    device: wgpu::Device,
    queue: wgpu::Queue,
    pipeline: wgpu::ComputePipeline,
    bind_group: wgpu::BindGroup,
    points_buf: wgpu::Buffer,
    result_buf: wgpu::Buffer,
    read_buf: wgpu::Buffer,
    params_buf: wgpu::Buffer,
    n_verts: u32,
    wide: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    F32,
    F64,
    Raw,
}

#[derive(Default)]
struct GpuTimes {
    fill: Duration,
    gpu: Duration,
}

fn storage_buffer(device: &wgpu::Device, size: u64, usage: wgpu::BufferUsages) -> wgpu::Buffer {
    device.create_buffer(&wgpu::BufferDescriptor {
        label: None,
        size,
        usage,
        mapped_at_creation: false,
    })
}

fn wait(device: &wgpu::Device) {
    device.poll(wgpu::PollType::Wait).expect("device poll");
}

fn make_gpu(backends: wgpu::Backends, mode: Mode, poly: &[[f64; 2]], origin: [f64; 2]) -> Gpu {
    let wide = mode == Mode::F64;
    let raw = mode == Mode::Raw;
    let instance = wgpu::Instance::new(&wgpu::InstanceDescriptor {
        backends,
        ..Default::default()
    });
    let adapter = pollster::block_on(instance.request_adapter(&wgpu::RequestAdapterOptions {
        power_preference: wgpu::PowerPreference::HighPerformance,
        ..Default::default()
    }))
    .expect("no GPU adapter");
    let info = adapter.get_info();
    let has_f64 = adapter.features().contains(wgpu::Features::SHADER_F64);
    println!("adapter : {} ({:?}, {:?})", info.name, info.backend, info.device_type);
    println!("driver  : {} {}", info.driver, info.driver_info);
    println!("f64     : SHADER_F64 {}", if has_f64 { "available" } else { "not available" });
    if (wide || raw) && !has_f64 {
        panic!("f64 run requested, but the adapter has no SHADER_F64");
    }
    let features = if wide || raw { wgpu::Features::SHADER_F64 } else { wgpu::Features::empty() };
    let (device, queue) = pollster::block_on(adapter.request_device(&wgpu::DeviceDescriptor {
        required_features: features,
        required_limits: adapter.limits(),
        ..Default::default()
    }))
    .expect("no device");

    let float = if wide { "f64" } else { "f32" };
    let source = if raw { SHADER_RAW.to_string() } else { SHADER.replace("FLOAT", float) };
    let module = device.create_shader_module(wgpu::ShaderModuleDescriptor {
        label: None,
        source: wgpu::ShaderSource::Wgsl(source.into()),
    });
    let pipeline = device.create_compute_pipeline(&wgpu::ComputePipelineDescriptor {
        label: None,
        layout: None,
        module: &module,
        entry_point: Some("main"),
        compilation_options: Default::default(),
        cache: None,
    });

    let elem: u64 = if wide || raw { 16 } else { 8 };
    let poly_elem: u64 = if wide { 16 } else { 8 };
    let storage_in = wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_DST;
    let points_buf = storage_buffer(&device, CHUNK as u64 * elem, storage_in);
    let poly_buf = storage_buffer(&device, poly.len() as u64 * poly_elem, storage_in);
    let result_buf = storage_buffer(
        &device,
        CHUNK as u64 / 8,
        wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
    );
    let read_buf = storage_buffer(
        &device,
        CHUNK as u64 / 8,
        wgpu::BufferUsages::MAP_READ | wgpu::BufferUsages::COPY_DST,
    );
    let params_buf = storage_buffer(
        &device,
        if raw { 32 } else { 8 },
        wgpu::BufferUsages::UNIFORM | wgpu::BufferUsages::COPY_DST,
    );
    if raw {
        queue.write_buffer(&params_buf, 16, bytemuck::cast_slice(&origin));
    }
    if wide {
        queue.write_buffer(&poly_buf, 0, bytemuck::cast_slice(poly));
    } else {
        queue.write_buffer(&poly_buf, 0, bytemuck::cast_slice(&to_f32(poly, origin)));
    }

    let bind_group = device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: None,
        layout: &pipeline.get_bind_group_layout(0),
        entries: &[
            wgpu::BindGroupEntry { binding: 0, resource: points_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 1, resource: poly_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 2, resource: result_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 3, resource: params_buf.as_entire_binding() },
        ],
    });

    Gpu {
        device,
        queue,
        pipeline,
        bind_group,
        points_buf,
        result_buf,
        read_buf,
        params_buf,
        n_verts: poly.len() as u32,
        wide,
    }
}

fn run_gpu(gpu: &Gpu, points: &[[f64; 2]], origin: [f64; 2], out: &mut Vec<u32>) -> GpuTimes {
    let mut times = GpuTimes::default();
    let elem: u64 = if gpu.wide { 16 } else { 8 };
    for chunk in points.chunks(CHUNK) {
        let n = chunk.len();

        // Offsets from the origin keep f32 precision.
        let t = Instant::now();
        {
            let size = std::num::NonZeroU64::new(n as u64 * elem).expect("empty chunk");
            let mut view = gpu.queue.write_buffer_with(&gpu.points_buf, 0, size).expect("upload view");
            if gpu.wide {
                view.copy_from_slice(bytemuck::cast_slice(chunk));
            } else {
                let rel: &mut [[f32; 2]] = bytemuck::cast_slice_mut(&mut view);
                for i in 0..n {
                    rel[i] = [(chunk[i][0] - origin[0]) as f32, (chunk[i][1] - origin[1]) as f32];
                }
            }
        }
        times.fill += t.elapsed();
        times.gpu += submit_chunk(gpu, n, out);
    }
    times
}

fn read_points(path: &std::path::Path, n_points: usize) -> Vec<[f64; 2]> {
    use std::io::Read;
    let mut points = vec![[0f64; 2]; n_points];
    let mut file = std::fs::File::open(path).expect("open points file");
    file.read_exact(bytemuck::cast_slice_mut(&mut points)).expect("read points file");
    points
}

fn run_gpu_file(gpu: &Gpu, path: &std::path::Path, n_points: usize, out: &mut Vec<u32>) -> GpuTimes {
    use std::io::Read;
    let mut times = GpuTimes::default();
    let mut file = std::fs::File::open(path).expect("open points file");
    let mut done = 0;
    while done < n_points {
        let n = (n_points - done).min(CHUNK);

        // The file bytes go into the upload buffer with no CPU-side copy.
        let t = Instant::now();
        {
            let size = std::num::NonZeroU64::new(n as u64 * 16).expect("empty chunk");
            let mut view = gpu.queue.write_buffer_with(&gpu.points_buf, 0, size).expect("upload view");
            file.read_exact(&mut view).expect("read points file");
        }
        times.fill += t.elapsed();
        times.gpu += submit_chunk(gpu, n, out);
        done += n;
    }
    times
}

fn submit_chunk(gpu: &Gpu, n: usize, out: &mut Vec<u32>) -> Duration {
    {
        let words = n.div_ceil(32);
        gpu.queue.write_buffer(&gpu.params_buf, 0, bytemuck::cast_slice(&[n as u32, gpu.n_verts]));

        let t = Instant::now();
        let size = words as u64 * 4;
        let mut encoder = gpu.device.create_command_encoder(&Default::default());
        {
            let mut pass = encoder.begin_compute_pass(&Default::default());
            pass.set_pipeline(&gpu.pipeline);
            pass.set_bind_group(0, &gpu.bind_group, &[]);
            pass.dispatch_workgroups((words as u32).div_ceil(WORKGROUP), 1, 1);
        }
        encoder.copy_buffer_to_buffer(&gpu.result_buf, 0, &gpu.read_buf, 0, size);
        gpu.queue.submit([encoder.finish()]);
        let slice = gpu.read_buf.slice(..size);
        slice.map_async(wgpu::MapMode::Read, ignore_map_result);
        wait(&gpu.device);
        {
            let view = slice.get_mapped_range();
            out.extend_from_slice(bytemuck::cast_slice(&view));
        }
        gpu.read_buf.unmap();
        t.elapsed()
    }
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let n_points: usize = args.get(1).map_or(10_000_000, |s| s.parse().expect("points"));
    let n_verts: usize = args.get(2).map_or(64, |s| s.parse().expect("vertices"));
    let backends = match args.get(3).map(String::as_str) {
        Some("vulkan") => wgpu::Backends::VULKAN,
        Some("dx12") => wgpu::Backends::DX12,
        _ => wgpu::Backends::all(),
    };
    let wide = args.get(4).map(String::as_str) == Some("f64");

    let (cx, cy) = (4.0, 52.0);
    let poly = star_polygon(cx, cy, n_verts);
    let points = random_points(n_points, cx, cy, 0.6);
    let origin = [cx - 0.5, cy - 0.5];
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    println!("points  : {n_points}, vertices: {n_verts}, cpu threads: {threads}");

    let mut truth = vec![0u8; n_points];
    let t = Instant::now();
    cpu_f64(&points, &poly, &mut truth);
    let cpu_one = t.elapsed();

    let mut truth_mt = vec![0u8; n_points];
    let t = Instant::now();
    cpu_f64_threads(&points, &poly, &mut truth_mt, threads);
    let cpu_all = t.elapsed();
    assert_eq!(count_diff_u8(&truth, &truth_mt), 0);

    let absolute = cpu_f32(&points, &poly, [0.0, 0.0]);
    let relative = cpu_f32(&points, &poly, origin);

    let mode = if wide { Mode::F64 } else { Mode::F32 };
    let gpu = make_gpu(backends, mode, &poly, origin);
    let mut warm = Vec::new();
    run_gpu(&gpu, &points[..n_points.min(CHUNK)], origin, &mut warm);

    let mut result: Vec<u32> = Vec::with_capacity(n_points / 32 + 1);
    let t = Instant::now();
    let times = run_gpu(&gpu, &points, origin, &mut result);
    let gpu_total = t.elapsed();

    let inside: usize = truth.iter().map(|v| *v as usize).sum();
    println!("inside  : {inside} of {n_points}");
    println!();
    println!("cpu f64, 1 thread      : {:9.1} ms", ms(cpu_one));
    println!("cpu f64, {threads:2} threads    : {:9.1} ms", ms(cpu_all));
    println!("gpu {}, total         : {:9.1} ms", if wide { "f64" } else { "f32" }, ms(gpu_total));
    println!("  fill upload buffer   : {:9.1} ms", ms(times.fill));
    println!("  submit to mapped     : {:9.1} ms", ms(times.gpu));
    println!();
    println!("speedup against 1 thread   : {:.2}x", cpu_one.as_secs_f64() / gpu_total.as_secs_f64());
    println!("speedup against all threads: {:.2}x", cpu_all.as_secs_f64() / gpu_total.as_secs_f64());
    println!();
    println!("differences from cpu f64:");
    println!("  cpu f32 absolute : {}", count_diff_u8(&truth, &absolute));
    println!("  cpu f32 relative : {}", count_diff_u8(&truth, &relative));
    println!("  gpu              : {}", count_diff_u32(&truth, &result));

    if args.get(5).map(String::as_str) == Some("file") {
        file_runs(backends, &gpu, &points, &poly, origin, threads, &truth);
    }
}

fn file_runs(
    backends: wgpu::Backends,
    gpu: &Gpu,
    points: &[[f64; 2]],
    poly: &[[f64; 2]],
    origin: [f64; 2],
    threads: usize,
    truth: &[u8],
) {
    let n_points = points.len();
    let path = std::env::temp_dir().join("gpu-pip-points.bin");
    std::fs::write(&path, bytemuck::cast_slice::<[f64; 2], u8>(points)).expect("write points file");
    println!();
    println!("raw file: {} MiB of f64 pairs, warm page cache", n_points * 16 >> 20);
    let raw_gpu = make_gpu(backends, Mode::Raw, poly, origin);
    let mut warm = Vec::new();
    run_gpu_file(&raw_gpu, &path, n_points.min(CHUNK), &mut warm);

    for round in 0..3 {
        let t = Instant::now();
        let loaded = read_points(&path, n_points);
        let read = t.elapsed();
        let mut out = vec![0u8; n_points];
        cpu_f64_threads(&loaded, poly, &mut out, threads);
        let cpu_total = t.elapsed();
        drop(loaded);

        let t = Instant::now();
        let loaded = read_points(&path, n_points);
        let mut via_cpu: Vec<u32> = Vec::with_capacity(n_points / 32 + 1);
        run_gpu(gpu, &loaded, origin, &mut via_cpu);
        let via_cpu_total = t.elapsed();
        drop(loaded);

        let mut direct: Vec<u32> = Vec::with_capacity(n_points / 32 + 1);
        let t = Instant::now();
        let times = run_gpu_file(&raw_gpu, &path, n_points, &mut direct);
        let direct_total = t.elapsed();

        println!();
        println!("round {round}");
        println!("file to cpu, {threads:2} threads   : {:9.1} ms (read {:.1} ms)", ms(cpu_total), ms(read));
        println!("file to cpu to gpu        : {:9.1} ms", ms(via_cpu_total));
        println!("file to gpu, direct       : {:9.1} ms", ms(direct_total));
        println!("  read into upload buffer : {:9.1} ms", ms(times.fill));
        println!("  submit to mapped        : {:9.1} ms", ms(times.gpu));
        println!("  differences from cpu f64: {}", count_diff_u32(truth, &direct));
    }
    std::fs::remove_file(&path).ok();
}
