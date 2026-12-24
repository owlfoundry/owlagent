use std::io::{Cursor, Write};

use bytes::Bytes;
use image::{
    AnimationDecoder, DynamicImage, Frames, GenericImageView, ImageDecoder, ImageFormat,
    ImageReader, Limits,
    codecs::{gif::GifDecoder, jpeg::JpegEncoder, png::PngDecoder, webp::WebPDecoder},
    imageops::FilterType,
    metadata::Orientation,
};
use owlagent_core::SafeFailure;

use crate::capability::media::{ImageFilter, media_error};

const PIXELS: u64 = 80_000_000;
const SLICE: u32 = 4096;
const OVERLAP: u32 = 50;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Geometry {
    Ordinary,
    Browser,
    Pixel,
}

pub(super) fn encoded_size(len: usize) -> usize {
    len.div_ceil(3).saturating_mul(4)
}

pub(super) fn prepare(
    bytes: &Bytes,
    mime: &str,
    geometry: Geometry,
    limits: &ImageFilter,
    output: (bool, bool),
) -> Result<Option<Vec<(&'static str, Bytes)>>, SafeFailure> {
    let corrupt = |_| media_error("image_decode_failed");
    let limit = || {
        media_error(if geometry == Geometry::Ordinary {
            "image_limit"
        } else {
            "screenshot_recapture_required"
        })
    };
    let mut reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .map_err(corrupt)?;
    let format = reader
        .format()
        .ok_or_else(|| media_error("image_decode_failed"))?;
    if format.to_mime_type() != mime {
        return Err(media_error("image_type_mismatch"));
    }
    let mut decode_limits = Limits::default();
    decode_limits.max_alloc = Some(PIXELS * 8);
    reader.limits(decode_limits.clone());
    let mut decoder = reader.into_decoder().map_err(invalid_image)?;
    let (width, height) = decoder.dimensions();
    if u64::from(width) * u64::from(height) > PIXELS {
        return Err(limit());
    }
    let dimension = limits.max_dimension.min(8000);
    let max_bytes = limits.max_encoded_bytes.min(5 * 1024 * 1024);
    if dimension == 0 || max_bytes == 0 {
        return Err(limit());
    }
    let fits = width <= dimension && height <= dimension && encoded_size(bytes.len()) <= max_bytes;
    if let Some(frames) = animation_frames(format, bytes, decode_limits)? {
        if !fits {
            return Err(limit());
        }
        validate_frames(frames, limit)?;
        return Ok(None);
    }
    if geometry == Geometry::Pixel && !fits {
        return Err(limit());
    }
    let orientation = if geometry == Geometry::Ordinary {
        decoder
            .orientation()
            .map_err(|_| media_error("image_decode_failed"))?
    } else {
        Orientation::NoTransforms
    };
    let mut image = DynamicImage::from_decoder(decoder).map_err(invalid_image)?;
    if fits
        && (geometry != Geometry::Ordinary
            || height <= SLICE && orientation == Orientation::NoTransforms)
    {
        // The provider can reuse the original bytes, but only after the decoder
        // has checked the pixels; a valid header alone is not sufficient.
        return Ok(None);
    }
    image.apply_orientation(orientation);
    if geometry == Geometry::Browser || image.width() > dimension {
        let height = if geometry == Geometry::Browser {
            dimension
        } else {
            u32::try_from(
                u64::from(dimension) * u64::from(image.height()) / u64::from(image.width()),
            )
            .unwrap_or(u32::MAX)
            .max(1)
        };
        image = image.resize(dimension, height, FilterType::Triangle);
    }
    let mut result = Vec::new();
    let mut top = 0;
    let slice = SLICE.min(dimension);
    loop {
        let height = (image.height() - top).min(if geometry == Geometry::Browser {
            dimension
        } else {
            slice
        });
        if top == 0 && height == image.height() {
            result.push(encode_fit(image, output, max_bytes)?);
            break;
        }
        result.push(encode_fit(
            image.crop_imm(0, top, image.width(), height),
            output,
            max_bytes,
        )?);
        if top + height == image.height() {
            break;
        }
        top += height - OVERLAP.min(height.saturating_sub(1));
    }
    Ok(Some(result))
}

fn validate_frames(
    frames: Frames<'_>,
    limit: impl FnOnce() -> SafeFailure,
) -> Result<(), SafeFailure> {
    let mut pixels = 0;
    for frame in frames {
        let frame = frame.map_err(invalid_image)?;
        let (width, height) = frame.buffer().dimensions();
        pixels += u64::from(width) * u64::from(height);
        if pixels > PIXELS {
            return Err(limit());
        }
    }
    if pixels == 0 {
        Err(media_error("image_decode_failed"))
    } else {
        Ok(())
    }
}

fn invalid_image(_: image::ImageError) -> SafeFailure {
    media_error("image_decode_failed")
}

fn animation_frames(
    format: ImageFormat,
    bytes: &Bytes,
    limits: Limits,
) -> Result<Option<Frames<'_>>, SafeFailure> {
    let cursor = Cursor::new(bytes);
    match format {
        ImageFormat::Gif => {
            let mut decoder = GifDecoder::new(cursor).map_err(invalid_image)?;
            decoder.set_limits(limits).map_err(invalid_image)?;
            Ok(Some(decoder.into_frames()))
        }
        ImageFormat::Png => {
            // The PNG image decoder reads the pixels but need not consume the IEND chunk.
            if !bytes.ends_with(b"\0\0\0\0IEND\xaeB`\x82") {
                return Err(media_error("image_decode_failed"));
            }
            let mut decoder = PngDecoder::new(cursor).map_err(invalid_image)?;
            if decoder.is_apng().map_err(invalid_image)? {
                decoder.set_limits(limits).map_err(invalid_image)?;
                return Ok(Some(decoder.apng().map_err(invalid_image)?.into_frames()));
            }
            Ok(None)
        }
        ImageFormat::WebP => {
            let mut decoder = WebPDecoder::new(cursor).map_err(invalid_image)?;
            if decoder.has_animation() {
                decoder.set_limits(limits).map_err(invalid_image)?;
                return Ok(Some(decoder.into_frames()));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn encode_fit(
    mut image: DynamicImage,
    output: (bool, bool),
    maximum: usize,
) -> Result<(&'static str, Bytes), SafeFailure> {
    let (png, jpeg) = output;
    if !png && !jpeg {
        return Err(media_error("image_encoding_limit"));
    }
    loop {
        if png && (image.color().has_alpha() || !jpeg) {
            let mut out = Bounded::new(maximum);
            if image.write_to(&mut out, ImageFormat::Png).is_ok() {
                return Ok(("image/png", Bytes::from(out.inner.into_inner())));
            }
        } else if jpeg {
            let mut out = Bounded::new(maximum);
            if JpegEncoder::new_with_quality(&mut out, 85)
                .encode_image(&image)
                .is_ok()
            {
                return Ok(("image/jpeg", Bytes::from(out.inner.into_inner())));
            }
        }
        if image.width() == 1 && image.height() == 1 {
            break;
        }
        let (width, height) = image.dimensions();
        image = image.resize(
            (width * 3 / 4).max(1),
            (height * 3 / 4).max(1),
            FilterType::Triangle,
        );
    }
    Err(media_error("image_encoding_limit"))
}

struct Bounded {
    inner: Cursor<Vec<u8>>,
    limit: usize,
}

impl Bounded {
    fn new(encoded_limit: usize) -> Self {
        Self {
            inner: Cursor::new(Vec::new()),
            limit: encoded_limit / 4 * 3,
        }
    }
}

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.inner.position().saturating_add(bytes.len() as u64) > self.limit as u64 {
            return Err(std::io::Error::other("encoded image exceeds limit"));
        }
        self.inner.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl std::io::Seek for Bounded {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(position)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices_keep_fifty_pixel_overlap_and_protected_geometry() {
        let source = DynamicImage::new_rgb8(2, 5_000);
        let mut png = Cursor::new(Vec::new());
        source.write_to(&mut png, ImageFormat::Png).unwrap();
        let png = Bytes::from(png.into_inner());
        let limits = ImageFilter::default();
        let slices = prepare(
            &png,
            "image/png",
            Geometry::Ordinary,
            &limits,
            (true, false),
        )
        .unwrap()
        .unwrap();
        let dimensions: Vec<_> = slices
            .iter()
            .map(|(_, png)| image::load_from_memory(png).unwrap().dimensions())
            .collect();
        assert_eq!(dimensions, [(2, 4096), (2, 954)]);
        assert!(
            prepare(&png, "image/png", Geometry::Pixel, &limits, (true, false))
                .unwrap()
                .is_none()
        );
        assert!(
            prepare(&png, "image/png", Geometry::Browser, &limits, (true, false))
                .unwrap()
                .is_none()
        );
    }
}
