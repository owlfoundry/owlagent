//! Only explicitly local input may reach terminal processes or the clipboard.
use anyhow::{Context, Result, ensure};
use std::{
    fs,
    io::{self, Read, Write},
    path::Path,
    process::Command,
};

pub const MAX_ATTACHMENT: usize = 10 * 1024 * 1024;

pub fn editor(base: &str) -> Result<String> {
    let mut file = tempfile::Builder::new()
        .prefix("owlagent-editor-")
        .suffix(".txt")
        .tempfile()?;
    file.write_all(base.as_bytes())?;
    file.flush()?;
    let choice = std::env::var("VISUAL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("EDITOR")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    #[cfg(unix)]
    let status = Command::new("sh")
        .arg("-c")
        .arg(format!("{} \"$1\"", choice.as_deref().unwrap_or("vi")))
        .arg("owlagent-editor")
        .arg(file.path())
        .status()?;
    #[cfg(windows)]
    let status = Command::new(choice.as_deref().unwrap_or("notepad"))
        .arg(file.path())
        .status()?;
    ensure!(status.success(), "Editor exited with {status}");
    let mut edited = String::new();
    fs::File::open(file.path())?
        .take(4 * u64::from(u32::try_from(owlagent_protocol::draft::MAX_CHARS)?) + 1)
        .read_to_string(&mut edited)?;
    ensure!(
        edited.chars().count() <= owlagent_protocol::draft::MAX_CHARS,
        "Editor contents too large"
    );
    Ok(edited)
}

pub fn shell(command: &str) -> Result<String> {
    #[cfg(unix)]
    let status = Command::new("sh").args(["-c", command]).status()?;
    #[cfg(windows)]
    let status = Command::new("cmd").args(["/C", command]).status()?;
    write!(
        io::stdout(),
        "\nExited with {status}. Press Enter to return. "
    )?;
    io::stdout().flush()?;
    io::stdin().read_line(&mut String::new())?;
    Ok(format!("Local command: {status}"))
}

pub fn read_attachment(path: &Path) -> Result<Vec<u8>> {
    ensure!(
        fs::metadata(path)?.is_file(),
        "Attachment must be a regular file"
    );
    let mut data = Vec::new();
    fs::File::open(path)?
        .take((MAX_ATTACHMENT + 1) as u64)
        .read_to_end(&mut data)?;
    ensure!(
        !data.is_empty() && data.len() <= MAX_ATTACHMENT,
        "Attachment must be between 1 byte and 10 MiB"
    );
    Ok(data)
}

pub fn clipboard_image() -> Result<Vec<u8>> {
    use image::ImageEncoder as _;
    let image = arboard::Clipboard::new()?
        .get_image()
        .context("Clipboard has no image")?;
    ensure!(
        image.width.saturating_mul(image.height) <= 16_000_000,
        "Clipboard image too large"
    );
    let mut bytes = Vec::new();
    image::codecs::png::PngEncoder::new(&mut bytes).write_image(
        &image.bytes,
        image.width.try_into()?,
        image.height.try_into()?,
        image::ExtendedColorType::Rgba8,
    )?;
    ensure!(
        bytes.len() <= MAX_ATTACHMENT,
        "Clipboard PNG exceeds 10 MiB"
    );
    Ok(bytes)
}
