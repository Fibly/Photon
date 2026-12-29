#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VideoPixelFormat {
    Yuv420p,
    Nv12,
}

/// YUV to RGB color matrix family carried through decode and render.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColorSpace {
    /// ITU-R BT.601 (SD content, most MPEG-4/H.264 at SD resolutions).
    Bt601,
    /// ITU-R BT.709 (HD content, default when unspecified).
    Bt709,
    /// ITU-R BT.2020 (UHD/HDR content).
    Bt2020,
}

/// Luma/chroma quantization range of the decoded video.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColorRange {
    /// Studio swing: Y in [16, 235], chroma in [16, 240] (most files).
    Limited,
    /// Full swing: Y and chroma in [0, 255] (JPEG/MPEG-4 part 2 sources).
    Full,
}

/// Electro-optical transfer characteristic of the decoded video.
///
/// `Hdr10`/`Hlg` frames are tone-mapped to SDR by the built-in CPU converter
/// (BT.2390, see `renderer::ToneMappingMode`); consumers can also apply their
/// own mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColorTransfer {
    /// Standard dynamic range (BT.709/BT.601 gamma, unspecified).
    Sdr,
    /// SMPTE ST 2084 (PQ) — HDR10.
    Hdr10,
    /// ARIB STD-B67 — hybrid log-gamma.
    Hlg,
}

/// Peak luminance assumed for HDR sources that carry no mastering metadata,
/// in cd/m2. Matches the HLG reference display peak and the most common
/// HDR10 mastering peak.
pub const DEFAULT_HDR_SOURCE_PEAK_NITS: f64 = 1000.0;

/// HDR mastering metadata decoded from frame side data, in cd/m2.
///
/// Populated from the SMPTE ST 2086 (mastering display) and CTA-861.3
/// (content light level) side data when the source carries it; all fields
/// are `None` otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct HdrMetadata {
    /// Max content light level (MaxCLL): the brightest single pixel of the
    /// stream (CTA-861.3 side data).
    pub max_cll: Option<f64>,
    /// Max frame-average light level (MaxFALL): the brightest per-frame
    /// average (CTA-861.3 side data).
    pub max_fall: Option<f64>,
    /// Max luminance of the mastering display (SMPTE ST 2086 side data).
    pub mastering_max_luminance: Option<f64>,
}

impl HdrMetadata {
    /// Tone-mapping source peak: the content MaxCLL when available, otherwise
    /// the mastering display peak, otherwise `fallback`.
    ///
    /// MaxCLL is preferred because the BT.2390 EETF is parameterized by the
    /// brightest signal actually present, which the mastering display peak
    /// only bounds.
    pub fn source_peak_or(&self, fallback: f64) -> f64 {
        self.max_cll
            .or(self.mastering_max_luminance)
            .unwrap_or(fallback)
    }

    /// `true` when any metadata field is present.
    pub fn is_present(&self) -> bool {
        self.max_cll.is_some() || self.max_fall.is_some() || self.mastering_max_luminance.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_HDR_SOURCE_PEAK_NITS, HdrMetadata};

    #[test]
    fn source_peak_prefers_max_cll_over_mastering_peak() {
        let metadata = HdrMetadata {
            max_cll: Some(1000.0),
            max_fall: Some(400.0),
            mastering_max_luminance: Some(4000.0),
        };
        assert_eq!(metadata.source_peak_or(DEFAULT_HDR_SOURCE_PEAK_NITS), 1000.0);
        assert!(metadata.is_present());
    }

    #[test]
    fn source_peak_falls_back_to_mastering_peak_then_default() {
        let mastering_only = HdrMetadata {
            max_cll: None,
            max_fall: None,
            mastering_max_luminance: Some(4000.0),
        };
        assert_eq!(
            mastering_only.source_peak_or(DEFAULT_HDR_SOURCE_PEAK_NITS),
            4000.0
        );

        let empty = HdrMetadata::default();
        assert_eq!(
            empty.source_peak_or(DEFAULT_HDR_SOURCE_PEAK_NITS),
            DEFAULT_HDR_SOURCE_PEAK_NITS
        );
        assert!(!empty.is_present());
    }

    #[test]
    fn source_peak_honors_custom_fallback() {
        let empty = HdrMetadata::default();
        assert_eq!(empty.source_peak_or(600.0), 600.0);
    }
}
