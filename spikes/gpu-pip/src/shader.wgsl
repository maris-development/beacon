struct Params {
    n_points: u32,
    n_verts: u32,
}

@group(0) @binding(0) var<storage, read> points: array<vec2<FLOAT>>;
@group(0) @binding(1) var<storage, read> poly: array<vec2<FLOAT>>;
@group(0) @binding(2) var<storage, read_write> result: array<u32>;
@group(0) @binding(3) var<uniform> params: Params;

// One invocation tests 32 points and writes one result word.
@compute @workgroup_size(64)
fn main(@builtin(global_invocation_id) gid: vec3<u32>) {
    let word = gid.x;
    let base = word * 32u;
    if (base >= params.n_points) {
        return;
    }
    var bits = 0u;
    for (var s = 0u; s < 32u; s++) {
        let i = base + s;
        if (i >= params.n_points) {
            break;
        }
        let p = points[i];
        var inside = 0u;
        var j = params.n_verts - 1u;
        for (var k = 0u; k < params.n_verts; k++) {
            let a = poly[k];
            let b = poly[j];
            if ((a.y > p.y) != (b.y > p.y)) {
                let x = (b.x - a.x) * (p.y - a.y) / (b.y - a.y) + a.x;
                if (p.x < x) {
                    inside = inside ^ 1u;
                }
            }
            j = k;
        }
        bits = bits | (inside << s);
    }
    result[word] = bits;
}
