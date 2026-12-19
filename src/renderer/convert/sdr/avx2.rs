//! Process eight SDR pixels at a time. The caller handles CPU detection
//! and the remaining pixels at the right edge of the row.
// Rust 1.85 requires unsafe calls even for register-only intrinsics.
// Newer compilers make those intrinsics safe inside target_feature functions.
#![allow(unused_unsafe)]

use std::arch::x86_64::*;

use super::Matrix;

#[target_feature(enable = "avx2")]
unsafe fn load8(bytes: &[u8]) -> __m128i {
    // SAFETY: the caller checked AVX2 before dispatching this row.
    unsafe { _mm_cvtsi64_si128(i64::from_ne_bytes(bytes[..8].try_into().unwrap())) }
}

#[target_feature(enable = "avx2")]
unsafe fn average(a: __m128i, b: __m128i) -> __m128i {
    // SAFETY: the caller checked AVX2 before dispatching this row.
    unsafe {
        // Average of unsigned bytes rounds up. Complementing both inputs
        // before averaging and inverting the result reproduces floor((a+b)/2).
        let ones = _mm_set1_epi8(-1);
        _mm_xor_si128(
            _mm_avg_epu8(_mm_xor_si128(a, ones), _mm_xor_si128(b, ones)),
            ones,
        )
    }
}

#[target_feature(enable = "avx2")]
unsafe fn expand(row: &[u8]) -> __m128i {
    // SAFETY: the caller checked AVX2 before dispatching this row.
    unsafe {
        let a = load8(row);
        let b = _mm_srli_si128::<1>(a);
        _mm_unpacklo_epi8(a, average(a, b))
    }
}

#[target_feature(enable = "avx2")]
unsafe fn chroma(top: &[u8], bottom: &[u8], odd: bool) -> __m128i {
    // SAFETY: the caller checked AVX2 before dispatching this row.
    unsafe {
        let samples = expand(top);
        if odd {
            average(samples, expand(bottom))
        } else {
            samples
        }
    }
}

#[target_feature(enable = "avx2")]
unsafe fn rgba(matrix: &Matrix, y: __m128i, u: __m128i, v: __m128i, dst: &mut [u8]) {
    // SAFETY: the caller checked AVX2 before dispatching this row.
    unsafe {
        let center = _mm256_set1_epi32(128);
        let u = _mm256_sub_epi32(_mm256_cvtepu8_epi32(u), center);
        let v = _mm256_sub_epi32(_mm256_cvtepu8_epi32(v), center);
        let scale = |value, factor| _mm256_mullo_epi32(value, _mm256_set1_epi32(factor));
        let luma = _mm256_add_epi32(
            scale(_mm256_cvtepu8_epi32(y), matrix.gain),
            _mm256_set1_epi32(32_768 - matrix.bias * matrix.gain),
        );
        let byte = |value| {
            let shifted = _mm256_srai_epi32::<16>(value);
            _mm256_min_epi32(
                _mm256_max_epi32(shifted, _mm256_setzero_si256()),
                _mm256_set1_epi32(255),
            )
        };
        let r = byte(_mm256_add_epi32(luma, scale(v, matrix.rv)));
        let g = byte(_mm256_sub_epi32(
            luma,
            _mm256_add_epi32(scale(u, matrix.gu), scale(v, matrix.gv)),
        ));
        let b = byte(_mm256_add_epi32(luma, scale(u, matrix.bu)));
        let rg = _mm256_or_si256(r, _mm256_slli_epi32::<8>(g));
        let ba = _mm256_or_si256(_mm256_slli_epi32::<16>(b), _mm256_set1_epi32(-0x1000000));
        let pixels = _mm256_or_si256(rg, ba);
        let out = &mut dst[..32];
        // SAFETY: storeu accepts any alignment and writes exactly 32 bytes.
        _mm256_storeu_si256(out.as_mut_ptr().cast(), pixels);
    }
}

#[target_feature(enable = "avx2")]
pub(super) unsafe fn native(
    matrix: &Matrix,
    dst: &mut [u8],
    y: &[u8],
    top: (&[u8], &[u8]),
    bottom: (&[u8], &[u8]),
    odd: bool,
) -> usize {
    // SAFETY: the caller checked AVX2 before dispatching this row.
    unsafe {
        // Each vector reads eight chroma bytes and consumes four. Leave
        // the final samples for the scalar path, which clamps at the edge.
        let blocks = top.0.len().saturating_sub(4) / 4;
        for i in 0..blocks {
            let x = i * 4;
            let u = chroma(&top.0[x..], &bottom.0[x..], odd);
            let v = chroma(&top.1[x..], &bottom.1[x..], odd);
            rgba(matrix, load8(&y[i * 8..]), u, v, &mut dst[i * 32..]);
        }
        blocks * 4
    }
}

#[target_feature(enable = "avx2")]
pub(super) unsafe fn half_size(
    matrix: &Matrix,
    dst: &mut [u8],
    y: &[u8],
    u: &[u8],
    v: &[u8],
) -> usize {
    // SAFETY: the caller checked AVX2 before dispatching this row.
    unsafe {
        let blocks = u.len() / 8;
        for i in 0..blocks {
            // The 2:1 sampling grid uses only the even luma bytes.
            let input = &y[i * 16..][..16];
            let even = _mm_and_si128(
                _mm_set1_epi16(255),
                _mm_set_epi64x(
                    i64::from_ne_bytes(input[8..].try_into().unwrap()),
                    i64::from_ne_bytes(input[..8].try_into().unwrap()),
                ),
            );
            let y = _mm_packus_epi16(even, even);
            rgba(
                matrix,
                y,
                load8(&u[i * 8..]),
                load8(&v[i * 8..]),
                &mut dst[i * 32..],
            );
        }
        blocks * 8
    }
}
